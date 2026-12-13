package transfer

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"
)

// digestMD5IntegrityConn returns a net.Conn wrapper that performs md5-digest
// integrity checks on data passing over it.
type digestMD5IntegrityConn struct {
	conn             net.Conn
	readDeadlineUnix atomic.Int64

	readBuf  bytes.Buffer
	writeBuf bytes.Buffer

	sendSeqNum uint32
	readSeqNum uint32

	encodeMAC hash.Hash
	decodeMAC hash.Hash
}

func newDigestMD5IntegrityConn(conn net.Conn, kic, kis []byte) digestMD5Conn {
	return &digestMD5IntegrityConn{
		conn:      conn,
		encodeMAC: hmac.New(md5.New, kic),
		decodeMAC: hmac.New(md5.New, kis),
	}
}

func (d *digestMD5IntegrityConn) Close() error {
	return d.conn.Close()
}

func (d *digestMD5IntegrityConn) LocalAddr() net.Addr {
	return d.conn.LocalAddr()
}

func (d *digestMD5IntegrityConn) RemoteAddr() net.Addr {
	return d.conn.RemoteAddr()
}

func (d *digestMD5IntegrityConn) setReadDeadlineValue(t time.Time) {
	if t.IsZero() {
		d.readDeadlineUnix.Store(0)
	} else {
		d.readDeadlineUnix.Store(t.UnixNano())
	}
}

func (d *digestMD5IntegrityConn) readDeadlineExpired() bool {
	ns := d.readDeadlineUnix.Load()
	return ns != 0 && time.Now().UnixNano() > ns
}

func (d *digestMD5IntegrityConn) SetDeadline(t time.Time) error {
	d.setReadDeadlineValue(t)
	return d.conn.SetDeadline(t)
}

func (d *digestMD5IntegrityConn) SetReadDeadline(t time.Time) error {
	d.setReadDeadlineValue(t)
	return d.conn.SetReadDeadline(t)
}

func (d *digestMD5IntegrityConn) SetWriteDeadline(t time.Time) error {
	return d.conn.SetWriteDeadline(t)
}

func (d *digestMD5IntegrityConn) Write(b []byte) (int, error) {
	inputLen := len(b)
	seqBuf := seqNumEncodeBytes(d.sendSeqNum)
	frameLen := inputLen + macHMACLen + macMsgTypeLen + macSeqNumLen
	outputLen := macDataLen + frameLen

	d.writeBuf.Reset()
	d.writeBuf.Grow(outputLen)

	var lenBytes [4]byte
	binary.BigEndian.PutUint32(lenBytes[:], uint32(frameLen))
	d.writeBuf.Write(lenBytes[:])
	d.writeBuf.Write(b)

	var sum [md5.Size]byte
	d.writeBuf.Write(msgHMACBuf(d.encodeMAC, seqBuf, b, &sum))
	d.writeBuf.Write(macMsgType[:])
	d.writeBuf.Write(seqBuf[:])

	d.sendSeqNum++
	wr, err := d.writeBuf.WriteTo(d.conn)
	if err != nil {
		return 0, err
	}
	if wr != int64(outputLen) {
		return 0, io.ErrShortWrite
	}
	return inputLen, nil
}

// Read will decode the underlying bytes and then copy them from our
// buffer into the provided byte slice
func (d *digestMD5IntegrityConn) Read(b []byte) (int, error) {
	if d.readDeadlineExpired() {
		return 0, os.ErrDeadlineExceeded
	}

	if len(b) == 0 {
		return 0, nil
	}

	// Serve anything left over from a previous message first. Returning it
	// immediately keeps the byte count consistent with the buffer contents.
	n, err := d.readBuf.Read(b)
	if n > 0 {
		return n, nil
	} else if err != nil && err != io.EOF {
		return 0, err
	}

	var lenBytes [4]byte
	if _, err = io.ReadFull(d.conn, lenBytes[:]); err != nil {
		return 0, err
	}
	sz := int32(binary.BigEndian.Uint32(lenBytes[:]))
	if sz < minSaslFrameLen || sz > maxSaslFrameLen {
		return 0, fmt.Errorf("invalid digest-md5 integrity frame length: %d", sz)
	}

	d.readBuf.Reset()
	d.readBuf.Grow(int(sz))
	if _, err = io.CopyN(&d.readBuf, d.conn, int64(sz)); err != nil {
		d.readBuf.Reset()
		if err == io.EOF {
			return 0, io.ErrUnexpectedEOF
		}
		return 0, err
	}

	decoded, err := d.decode(d.readBuf.Bytes())
	if err != nil {
		d.readBuf.Reset()
		return 0, err
	}

	d.readBuf.Truncate(len(decoded))
	return d.readBuf.Read(b)
}

// decode will decode a message from the server and perform the integrity
// protection check, removing the verification and mac data in what is returned
// the slice returned is an alias to the buffer and must be either used or
// copied to a new slice before calling decode again
func (d *digestMD5IntegrityConn) decode(input []byte) ([]byte, error) {
	inputLen := len(input)
	if inputLen < minSaslFrameLen {
		return nil, fmt.Errorf("input length %d smaller than minimum integrity frame size", inputLen)
	}

	seqBuf := seqNumEncodeBytes(d.readSeqNum)

	dataLen := inputLen - macHMACLen - macMsgTypeLen - macSeqNumLen
	var sum [md5.Size]byte
	expectedMAC := msgHMACBuf(d.decodeMAC, seqBuf, input[:dataLen], &sum)

	seqNumStart := inputLen - macSeqNumLen
	msgTypeStart := seqNumStart - macMsgTypeLen
	origHashStart := msgTypeStart - macHMACLen

	if !hmac.Equal(expectedMAC, input[origHashStart:origHashStart+macHMACLen]) ||
		!bytes.Equal(macMsgType[:], input[msgTypeStart:msgTypeStart+macMsgTypeLen]) ||
		!bytes.Equal(seqBuf[:], input[seqNumStart:seqNumStart+macSeqNumLen]) {
		return nil, errors.New("HMAC Integrity Check failed")
	}

	d.readSeqNum++
	return input[:dataLen], nil
}

func seqNumEncodeBytes(seqnum uint32) (out [4]byte) {
	binary.BigEndian.PutUint32(out[:], seqnum)
	return
}

// msgHMAC implements the HMAC wrapper per the RFC:
//
//	HMAC(ki, {seqnum, msg})[0..9].
func msgHMAC(mac hash.Hash, seq [4]byte, msg []byte) []byte {
	var sum [md5.Size]byte
	out := make([]byte, macHMACLen)
	copy(out, msgHMACBuf(mac, seq, msg, &sum))
	return out
}

func msgHMACBuf(mac hash.Hash, seq [4]byte, msg []byte, sum *[md5.Size]byte) []byte {
	mac.Reset()
	mac.Write(seq[:])
	mac.Write(msg)
	return mac.Sum(sum[:0])[:macHMACLen]
}
