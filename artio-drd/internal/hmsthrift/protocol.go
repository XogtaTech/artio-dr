// Package hmsthrift speaks just enough of the Hive Metastore's Thrift API to
// tail its notification log, replay it, and read back what recovery-readiness
// reconciliation compares (get_tables, get_table, get_partition_names).
//
// The metastore's full IDL is thousands of generated lines and would drag in
// the Apache Thrift runtime. These calls need a handful of structs, decoded
// field by field with the rest skipped, so the binary protocol is written out
// directly here. Nothing else in the metastore API is modelled, and adding a
// call means adding it deliberately.
//
// Wire format is TBinaryProtocol over a plain socket. The standalone metastore
// server uses a buffered — not framed — transport, matching what this writes.
package hmsthrift

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Thrift field types. Only the ones the notification structs use are declared;
// an unexpected type on the wire is skipped rather than guessed at.
const (
	typeStop   = 0
	typeBool   = 2
	typeByte   = 3
	typeDouble = 4
	typeI16    = 6
	typeI32    = 8
	typeI64    = 10
	typeString = 11
	typeStruct = 12
	typeMap    = 13
	typeSet    = 14
	typeList   = 15
)

// Message types.
const (
	messageCall      = 1
	messageReply     = 2
	messageException = 3
)

// strictVersion marks the modern message header, which carries the message type
// in the leading word instead of relying on field order. Unsigned because the
// high bit is set — as a signed constant it would not fit an int32.
const strictVersion uint32 = 0x80010000
const versionMask uint32 = 0xffff0000

var errProtocol = errors.New("hmsthrift: malformed response")

type writer struct{ buf []byte }

func (w *writer) writeByte(v byte) { w.buf = append(w.buf, v) }
func (w *writer) writeI16(v int16) { w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(v)) } // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing
func (w *writer) writeI32(v int32) { w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v)) } // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing
func (w *writer) writeI64(v int64) { w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v)) } // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing

func (w *writer) writeString(v string) {
	w.writeI32(int32(len(v))) // #nosec G115 -- a Thrift length: the slice is built in memory by the daemon and is far below 2^31
	w.buf = append(w.buf, v...)
}

func (w *writer) writeFieldBegin(fieldType byte, id int16) {
	w.writeByte(fieldType)
	w.writeI16(id)
}

func (w *writer) writeFieldStop() { w.writeByte(typeStop) }

func (w *writer) writeMessageBegin(name string, messageType byte, seq int32) {
	w.buf = binary.BigEndian.AppendUint32(w.buf, strictVersion|uint32(messageType))
	w.writeString(name)
	w.writeI32(seq)
}

type reader struct {
	src io.Reader
	tmp [8]byte
}

func (r *reader) readFull(n int) ([]byte, error) {
	// Callers pass lengths straight off the wire, so refuse absurd ones rather
	// than letting a corrupt frame allocate unbounded memory.
	if n < 0 || n > 64<<20 {
		return nil, fmt.Errorf("%w: implausible length %d", errProtocol, n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r.src, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (r *reader) readByte() (byte, error) {
	if _, err := io.ReadFull(r.src, r.tmp[:1]); err != nil {
		return 0, err
	}
	return r.tmp[0], nil
}

func (r *reader) readI16() (int16, error) {
	if _, err := io.ReadFull(r.src, r.tmp[:2]); err != nil {
		return 0, err
	}
	return int16(binary.BigEndian.Uint16(r.tmp[:2])), nil // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing
}

func (r *reader) readI32() (int32, error) {
	if _, err := io.ReadFull(r.src, r.tmp[:4]); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(r.tmp[:4])), nil // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing
}

func (r *reader) readI64() (int64, error) {
	if _, err := io.ReadFull(r.src, r.tmp[:8]); err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(r.tmp[:8])), nil // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing
}

func (r *reader) readString() (string, error) {
	n, err := r.readI32()
	if err != nil {
		return "", err
	}
	buf, err := r.readFull(int(n))
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

func (r *reader) readFieldBegin() (fieldType byte, id int16, err error) {
	fieldType, err = r.readByte()
	if err != nil || fieldType == typeStop {
		return fieldType, 0, err
	}
	id, err = r.readI16()
	return fieldType, id, err
}

// readMessageBegin returns the method name and message type. Only the strict
// header is accepted: every metastore in the supported range writes it, and
// silently accepting the legacy layout would mask a framing mismatch.
func (r *reader) readMessageBegin() (name string, messageType byte, err error) {
	size, err := r.readI32()
	if err != nil {
		return "", 0, err
	}
	if size >= 0 {
		return "", 0, fmt.Errorf("%w: non-strict message header (got size %d) — "+
			"the server may be using a framed transport", errProtocol, size)
	}
	header := uint32(size) // #nosec G115 -- Thrift wire encoding: the same 32/16/64 bits reinterpreted between signed and unsigned, not a narrowing
	if header&versionMask != strictVersion {
		return "", 0, fmt.Errorf("%w: bad protocol version", errProtocol)
	}
	messageType = byte(header & 0xff)
	if name, err = r.readString(); err != nil {
		return "", 0, err
	}
	if _, err = r.readI32(); err != nil { // sequence id
		return "", 0, err
	}
	return name, messageType, nil
}

// skipValue consumes a value of the given type without interpreting it, so an
// unknown or newer field cannot desynchronise the stream.
func (r *reader) skipValue(fieldType byte) error {
	switch fieldType {
	case typeBool, typeByte:
		_, err := r.readByte()
		return err
	case typeI16:
		_, err := r.readI16()
		return err
	case typeI32:
		_, err := r.readI32()
		return err
	case typeI64, typeDouble:
		_, err := r.readI64()
		return err
	case typeString:
		_, err := r.readString()
		return err
	case typeStruct:
		for {
			ft, _, err := r.readFieldBegin()
			if err != nil {
				return err
			}
			if ft == typeStop {
				return nil
			}
			if err := r.skipValue(ft); err != nil {
				return err
			}
		}
	case typeList, typeSet:
		elemType, err := r.readByte()
		if err != nil {
			return err
		}
		size, err := r.readI32()
		if err != nil {
			return err
		}
		for i := int32(0); i < size; i++ {
			if err := r.skipValue(elemType); err != nil {
				return err
			}
		}
		return nil
	case typeMap:
		keyType, err := r.readByte()
		if err != nil {
			return err
		}
		valType, err := r.readByte()
		if err != nil {
			return err
		}
		size, err := r.readI32()
		if err != nil {
			return err
		}
		for i := int32(0); i < size; i++ {
			if err := r.skipValue(keyType); err != nil {
				return err
			}
			if err := r.skipValue(valType); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown field type %d", errProtocol, fieldType)
	}
}

// readApplicationException decodes the TApplicationException the server returns
// for unknown methods or internal errors, so the failure names itself.
func (r *reader) readApplicationException() error {
	var message string
	var code int32
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil {
			return err
		}
		if fieldType == typeStop {
			break
		}
		switch {
		case id == 1 && fieldType == typeString:
			if message, err = r.readString(); err != nil {
				return err
			}
		case id == 2 && fieldType == typeI32:
			if code, err = r.readI32(); err != nil {
				return err
			}
		default:
			if err := r.skipValue(fieldType); err != nil {
				return err
			}
		}
	}
	if message == "" {
		message = "unspecified"
	}
	return &AppError{Code: int(code), Message: message}
}
