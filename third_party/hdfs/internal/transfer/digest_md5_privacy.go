package transfer

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rc4"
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

type digestMD5PrivacyConn struct {
	conn             net.Conn
	readDeadlineUnix atomic.Int64

	sendSeqNum uint32
	readSeqNum uint32

	decodeMAC hash.Hash
	encodeMAC hash.Hash

	decryptor *rc4.Cipher
	encryptor *rc4.Cipher

	readBuf  bytes.Buffer
	writeBuf bytes.Buffer
}

// digestMD5PrivacyConn returns a net.Conn wrapper that performs md5-digest
// encryption on data passing over it.
func newDigestMD5PrivacyConn(conn net.Conn, kic, kis, kcc, kcs []byte) digestMD5Conn {
	encryptor, _ := rc4.NewCipher(kcc)
	decryptor, _ := rc4.NewCipher(kcs)

	return &digestMD5PrivacyConn{
		conn:      conn,
		encryptor: encryptor,
		decryptor: decryptor,
		decodeMAC: hmac.New(md5.New, kis),
		encodeMAC: hmac.New(md5.New, kic),
	}
}

func (d *digestMD5PrivacyConn) Close() error {
	return d.conn.Close()
}

func (d *digestMD5PrivacyConn) LocalAddr() net.Addr {
	return d.conn.LocalAddr()
}

func (d *digestMD5PrivacyConn) RemoteAddr() net.Addr {
	return d.conn.RemoteAddr()
}

func (d *digestMD5PrivacyConn) setReadDeadlineValue(t time.Time) {
	if t.IsZero() {
		d.readDeadlineUnix.Store(0)
	} else {
		d.readDeadlineUnix.Store(t.UnixNano())
	}
}

func (d *digestMD5PrivacyConn) readDeadlineExpired() bool {
	ns := d.readDeadlineUnix.Load()
	return ns != 0 && time.Now().UnixNano() > ns
}

func (d *digestMD5PrivacyConn) SetDeadline(t time.Time) error {
	d.setReadDeadlineValue(t)
	return d.conn.SetDeadline(t)
}

func (d *digestMD5PrivacyConn) SetReadDeadline(t time.Time) error {
	d.setReadDeadlineValue(t)
	return d.conn.SetReadDeadline(t)
}

func (d *digestMD5PrivacyConn) SetWriteDeadline(t time.Time) error {
	return d.conn.SetWriteDeadline(t)
}

func (d *digestMD5PrivacyConn) Read(b []byte) (int, error) {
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
		return 0, fmt.Errorf("invalid digest-md5 privacy frame length: %d", sz)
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

func (d *digestMD5PrivacyConn) decode(input []byte) (out []byte, err error) {
	inputLen := len(input)
	if inputLen < minSaslFrameLen {
		return nil, errors.New("invalid response from datanode: bad response length")
	}

	seqNumStart := inputLen - macSeqNumLen
	msgTypeStart := seqNumStart - macMsgTypeLen

	seqBuf := seqNumEncodeBytes(d.readSeqNum)
	msgType := input[msgTypeStart : msgTypeStart+macMsgTypeLen]
	seqNum := input[seqNumStart : seqNumStart+macSeqNumLen]

	// Validate framing fields before mutating RC4 stream state.
	if !bytes.Equal(macMsgType[:], msgType) || !bytes.Equal(seqNum, seqBuf[:]) {
		return nil, errors.New("invalid response from datanode: invalid frame header")
	}

	encryptedLen := inputLen - macMsgTypeLen - macSeqNumLen
	d.decryptor.XORKeyStream(input[:encryptedLen], input[:encryptedLen])

	origHash := input[encryptedLen-macHMACLen : encryptedLen]
	encryptedLen -= macHMACLen

	var sum [md5.Size]byte
	expectedMAC := msgHMACBuf(d.decodeMAC, seqBuf, input[:encryptedLen], &sum)

	if !hmac.Equal(expectedMAC, origHash) {
		return nil, errors.New("invalid response from datanode: HMAC check failed")
	}

	d.readSeqNum++
	return input[:encryptedLen], nil
}

func (d *digestMD5PrivacyConn) Write(b []byte) (int, error) {
	inputLen := len(b)
	seqBuf := seqNumEncodeBytes(d.sendSeqNum)

	encryptedLen := inputLen + macHMACLen
	finalLength := encryptedLen + macMsgTypeLen + macSeqNumLen
	outputLen := macDataLen + finalLength
	d.writeBuf.Reset()
	d.writeBuf.Grow(outputLen)

	var lenBytes [4]byte
	binary.BigEndian.PutUint32(lenBytes[:], uint32(finalLength))
	d.writeBuf.Write(lenBytes[:])
	d.writeBuf.Write(b)

	var sum [md5.Size]byte
	d.writeBuf.Write(msgHMACBuf(d.encodeMAC, seqBuf, b, &sum))

	toEncrypt := d.writeBuf.Bytes()[macDataLen:]
	d.encryptor.XORKeyStream(toEncrypt, toEncrypt)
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
