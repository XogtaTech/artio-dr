package iceberg

import (
	"errors"
	"io"
	"testing"
)

// A footer whose binary field claims a length near the integer limit must be
// rejected as truncated, not overflow the bounds check and panic.
func TestThriftBinaryRejectsHugeLength(t *testing.T) {
	// varint 0x7fffffffffffffff, then two bytes of payload.
	raw := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f, 'a', 'b'}
	reader := &thrift{b: raw}
	if _, err := reader.binary(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err %v, want io.ErrUnexpectedEOF", err)
	}
	taker := &thrift{b: raw, i: 3}
	if _, err := taker.take(int(^uint(0) >> 1)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("take: err %v, want io.ErrUnexpectedEOF", err)
	}
}
