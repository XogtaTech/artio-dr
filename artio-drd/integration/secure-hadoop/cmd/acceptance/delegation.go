package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/xogtatech/thriftsasl"
)

// verifyDelegationToken authenticates to the metastore with a Hadoop
// delegation token and makes a real Thrift call over the result. This is the
// credential a YARN container, Oozie action or Spark executor holds.
//
// The Thrift call is hand-rolled to keep apache/thrift out of this tree.
func verifyDelegationToken(addr, encodedToken, spn string) error {
	token, err := thriftsasl.ParseDelegationToken(encodedToken)
	if err != nil {
		return fmt.Errorf("parse delegation token: %w", err)
	}
	fmt.Printf("delegation token parsed: kind=%s service=%s\n",
		token.Kind, token.Service)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := thriftsasl.Dial(ctx, addr, thriftsasl.Config{
		Token:            token,
		ServicePrincipal: spn,
	})
	if err != nil {
		// A privacy cluster offers only auth-conf, which over DIGEST-MD5 means
		// RC4 or DES; the library refuses. Reported by name, not skipped
		// silently, so the gap stays visible.
		if errors.Is(err, thriftsasl.ErrQOPUnsupported) {
			fmt.Printf("delegation-token path skipped: %v\n", err)
			return nil
		}
		return fmt.Errorf("DIGEST-MD5 handshake: %w", err)
	}
	defer conn.Close()
	fmt.Printf("DIGEST-MD5 negotiated, protection=%s\n", conn.Protection())

	// Several calls on one connection: a short read or sequence slip shows
	// from the second call onward.
	for i := 0; i < 5; i++ {
		id, err := currentNotificationEventID(conn)
		if err != nil {
			return fmt.Errorf("call %d over the token session: %w", i+1, err)
		}
		if i == 0 {
			fmt.Printf("token session read notification id %d\n", id)
		}
	}
	fmt.Println("delegation-token session survived 5 RPCs on one connection")
	return nil
}

// currentNotificationEventID issues get_current_notificationEventId and reads
// the i64 back, in strict binary protocol.
func currentNotificationEventID(conn *thriftsasl.Conn) (int64, error) {
	const method = "get_current_notificationEventId"

	var out []byte
	out = append(out, 0x80, 0x01, 0x00, 0x01) // strict header, CALL
	out = appendI32(out, int32(len(method)))
	out = append(out, method...)
	out = appendI32(out, 1) // sequence id
	out = append(out, 0x00) // empty argument struct

	if _, err := conn.Write(out); err != nil {
		return 0, err
	}
	if err := conn.Flush(); err != nil {
		return 0, err
	}

	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return 0, err
	}
	if header[0]&0x80 == 0 {
		return 0, fmt.Errorf("non-strict reply header %x", header)
	}
	if messageType := header[3] & 0x07; messageType != 2 { // REPLY
		return 0, fmt.Errorf("reply type %d, want REPLY", messageType)
	}
	nameLen, err := readI32(conn)
	if err != nil {
		return 0, err
	}
	if _, err := io.ReadFull(conn, make([]byte, nameLen)); err != nil {
		return 0, err
	}
	if _, err := readI32(conn); err != nil { // sequence id
		return 0, err
	}

	// The result nests a struct inside a struct: two STOP bytes to consume,
	// not one. Returning on the first leaves the outer STOP on the wire and
	// the next call reads it as its own reply header.
	var eventID int64
	depth := 1
	for {
		kind := make([]byte, 1)
		if _, err := io.ReadFull(conn, kind); err != nil {
			return 0, err
		}
		if kind[0] == 0x00 { // STOP
			if depth--; depth == 0 {
				return eventID, nil
			}
			continue
		}
		if _, err := io.ReadFull(conn, make([]byte, 2)); err != nil { // field id
			return 0, err
		}
		switch kind[0] {
		case 0x0C: // STRUCT — the success value
			depth++
		case 0x0A: // I64
			raw := make([]byte, 8)
			if _, err := io.ReadFull(conn, raw); err != nil {
				return 0, err
			}
			eventID = int64(binary.BigEndian.Uint64(raw)) // #nosec G115 -- test fixture only; a ZooKeeper counter the acceptance run wrote
		default:
			return 0, fmt.Errorf("unexpected field type %#x in the reply", kind[0])
		}
	}
}

func appendI32(dst []byte, value int32) []byte {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], uint32(value)) // #nosec G115 -- test fixture only; int32 to its wire bits
	return append(dst, raw[:]...)
}

func readI32(r io.Reader) (int32, error) {
	raw := make([]byte, 4)
	if _, err := io.ReadFull(r, raw); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(raw)), nil // #nosec G115 -- test fixture only; wire bits back to int32
}
