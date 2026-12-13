package transfer

import (
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"io"
	"net"
	"time"
)

type aesConn struct {
	conn net.Conn

	encStream cipher.Stream
	decStream cipher.StreamReader
	encBuf    []byte
}

func newAesConn(conn net.Conn, inKey, outKey, inIv, outIv []byte) (net.Conn, error) {
	if len(inIv) != aes.BlockSize {
		return nil, fmt.Errorf("invalid AES input IV length: %d", len(inIv))
	}
	if len(outIv) != aes.BlockSize {
		return nil, fmt.Errorf("invalid AES output IV length: %d", len(outIv))
	}

	encBlock, err := aes.NewCipher(inKey)
	if err != nil {
		return nil, err
	}

	decBlock, err := aes.NewCipher(outKey)
	if err != nil {
		return nil, err
	}

	return &aesConn{
		conn:      conn,
		encStream: cipher.NewCTR(encBlock, inIv),
		decStream: cipher.StreamReader{S: cipher.NewCTR(decBlock, outIv), R: conn},
	}, nil
}

func (d *aesConn) Close() error {
	return d.conn.Close()
}

func (d *aesConn) LocalAddr() net.Addr {
	return d.conn.LocalAddr()
}

func (d *aesConn) RemoteAddr() net.Addr {
	return d.conn.RemoteAddr()
}

func (d *aesConn) SetDeadline(t time.Time) error {
	return d.conn.SetDeadline(t)
}

func (d *aesConn) SetReadDeadline(t time.Time) error {
	return d.conn.SetReadDeadline(t)
}

func (d *aesConn) SetWriteDeadline(t time.Time) error {
	return d.conn.SetWriteDeadline(t)
}

func (d *aesConn) Write(b []byte) (n int, err error) {
	if len(b) == 0 {
		return 0, nil
	}

	if cap(d.encBuf) < len(b) {
		d.encBuf = make([]byte, len(b))
	}
	dst := d.encBuf[:len(b)]
	d.encStream.XORKeyStream(dst, b)
	n, err = d.conn.Write(dst)
	if n != len(b) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func (d *aesConn) Read(b []byte) (n int, err error) {
	return d.decStream.Read(b)
}
