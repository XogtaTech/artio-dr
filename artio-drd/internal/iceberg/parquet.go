package iceberg

// Giving a Parquet file the Iceberg field ids of the table it is being
// replicated into, as it streams past.
//
// A reader names a data file's columns one of two ways: by the Iceberg field
// ids written into the Parquet schema, or — for a file that has none —
// through the table's schema.name-mapping.default. Files written against a
// Glue table carry no ids, because the mapping does the naming there, and a
// catalog that refuses the mapping (Unity Catalog refuses that property
// outright, on creation and on commit alike) leaves the ids as the only way
// the columns can be named. Such a commit is still accepted, and then every
// query of the table fails with "Spark read schema expects field Ids, but
// Parquet file schema doesn't contain any field Ids".
//
// The ids live in the file's footer — the Thrift-encoded FileMetaData, whose
// schema is a flat pre-order list of SchemaElement, each with an optional
// field 9, field_id. Nothing in the data pages says anything about them. So
// the file is copied byte for byte and a corrected footer is appended after
// the one it arrived with: a Parquet reader finds the footer by seeking to
// the end, reading the four-byte length before the trailing PAR1 and stepping
// back that far, so the footer that counts is the last one and the bytes
// before it are never looked at. That keeps every page, every row-group
// offset and every statistic exactly as the source wrote them — which is what
// makes the manifest the replicator copies alongside still true, since its
// column sizes, value counts, bounds and split offsets all describe the
// original bytes. The one thing it does change is the file's length, so the
// caller must carry the returned size into the manifest's file_size_in_bytes.
//
// Re-encoding the file instead — reading it into Arrow and writing it out
// again — would move every one of those offsets and invalidate every one of
// those statistics, and would cost the memory of a row group per worker. The
// footer is a few kilobytes.

import (
	"encoding/binary"
	"fmt"
	"io"
	"sort"
	"strings"
)

// parquetMagic ends (and begins) every Parquet file.
const parquetMagic = "PAR1"

// maxFooterBytes bounds what is held back from a streaming copy to find the
// footer in. Footers are kilobytes; a megabyte is a very wide table with very
// many row groups, and eight is a refusal rather than a heap.
const maxFooterBytes = 8 << 20

// thrift compact protocol types, as Parquet writes them.
const (
	tBoolTrue  = 1
	tBoolFalse = 2
	tByte      = 3
	tI16       = 4
	tI32       = 5
	tI64       = 6
	tDouble    = 7
	tBinary    = 8
	tList      = 9
	tSet       = 10
	tMap       = 11
	tStruct    = 12
)

// Fields of Parquet's FileMetaData and SchemaElement this reads by number.
const (
	fileMetaDataSchema     = 2 // list<SchemaElement>
	schemaElementName      = 4 // required string
	schemaElementChildren  = 5 // optional i32
	schemaElementFieldID   = 9 // optional i32 — what is missing, and stamped
	schemaElementFieldIDZZ = 18
)

// StampFieldIDs copies the Parquet file in src to dst, giving every column
// the field id that ids gives its name, and answers the size of what it
// wrote.
//
// size is the file's length when the caller knows it (a manifest does), and
// only bounds the memory held back to find the footer; zero is "unknown".
// A file whose columns all carry ids already is copied through untouched and
// reported as unchanged, which is what makes this safe to put in front of
// every copy: it rewrites only a file that would otherwise be unreadable.
//
// Flat schemas only, deliberately. A nested column's leaves have ids of their
// own and no name in the file that says which is which without walking both
// schemas in step, and a wrong id is worse than no id: it names a different
// column, silently. The case is refused by name rather than guessed at.
func StampFieldIDs(dst io.Writer, src io.Reader, size int64, ids map[string]int) (int64, bool, error) {
	keep := maxFooterBytes
	if size > 0 && size < int64(keep) {
		keep = int(size)
	}
	tail := newTailRing(keep)
	n, err := io.Copy(dst, io.TeeReader(src, tail))
	if err != nil {
		return n, false, err
	}
	held := tail.bytes()
	footer, err := footerOf(held, n)
	if err != nil {
		return n, false, err
	}
	stamped, changed, err := stampFooter(footer, ids)
	if err != nil {
		return n, false, err
	}
	if !changed {
		return n, false, nil
	}
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(len(stamped))) // #nosec G115 -- a Parquet footer, re-encoded from one the daemon read; the format caps it at 2^32
	copy(trailer[4:], parquetMagic)
	if _, err := dst.Write(stamped); err != nil {
		return n, false, err
	}
	if _, err := dst.Write(trailer[:]); err != nil {
		return n, false, err
	}
	return n + int64(len(stamped)) + 8, true, nil
}

// footerOf finds the Thrift FileMetaData in the tail of a file of length n.
func footerOf(tail []byte, n int64) ([]byte, error) {
	if n < 12 || len(tail) < 8 {
		return nil, fmt.Errorf("iceberg: parquet: %d bytes is too short to be a Parquet file", n)
	}
	if string(tail[len(tail)-4:]) != parquetMagic {
		return nil, fmt.Errorf("iceberg: parquet: the file does not end with %s", parquetMagic)
	}
	length := int64(binary.LittleEndian.Uint32(tail[len(tail)-8 : len(tail)-4]))
	start := n - 8 - length
	if start < 4 {
		return nil, fmt.Errorf("iceberg: parquet: the footer says it is %d bytes, which does not fit in %d", length, n)
	}
	held := n - int64(len(tail))
	if start < held {
		return nil, fmt.Errorf(
			"iceberg: parquet: the footer is %d bytes and only the last %d were kept; "+
				"a file whose field ids must be stamped has to have a footer smaller than %d bytes",
			length, len(tail), maxFooterBytes)
	}
	off := int(start - held)
	return tail[off : off+int(length)], nil
}

// stampFooter returns the footer with a field_id on every column that lacks
// one, and whether anything was added. Every other byte is the byte it was.
func stampFooter(footer []byte, ids map[string]int) ([]byte, bool, error) {
	elements, err := schemaElements(footer)
	if err != nil {
		return nil, false, err
	}
	if len(elements) == 0 {
		return nil, false, fmt.Errorf("iceberg: parquet: the footer names no schema")
	}
	root, columns := elements[0], elements[1:]
	if root.numChildren != len(columns) {
		return nil, false, fmt.Errorf(
			"iceberg: parquet: this table's files must carry Iceberg field ids, and this file has a "+
				"nested schema (%d columns at the top level, %d schema elements); stamping ids into "+
				"nested columns is not implemented, so the file cannot be made readable here",
			root.numChildren, len(columns))
	}
	byName := make(map[string]int, len(ids))
	for name, id := range ids {
		byName[strings.ToLower(name)] = id
	}
	type insert struct {
		at int
		id int
	}
	var inserts []insert
	var nested, unknown []string
	for _, col := range columns {
		if col.numChildren > 0 {
			nested = append(nested, col.name)
			continue
		}
		if col.hasFieldID {
			continue
		}
		id, known := byName[strings.ToLower(col.name)]
		if !known {
			unknown = append(unknown, col.name)
			continue
		}
		inserts = append(inserts, insert{at: col.stopAt, id: id})
	}
	if len(nested) > 0 {
		sort.Strings(nested)
		return nil, false, fmt.Errorf(
			"iceberg: parquet: this table's files must carry Iceberg field ids, and %s %s nested; "+
				"stamping ids into nested columns is not implemented, so the file cannot be made "+
				"readable here", strings.Join(nested, ", "), plural(len(nested), "is", "are"))
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, false, fmt.Errorf(
			"iceberg: parquet: this table's files must carry Iceberg field ids, and the replica has no "+
				"column named %s, so there is no id to give %s",
			strings.Join(unknown, ", "), plural(len(unknown), "it", "them"))
	}
	if len(inserts) == 0 {
		return nil, false, nil
	}
	sort.Slice(inserts, func(i, j int) bool { return inserts[i].at < inserts[j].at })
	out := make([]byte, 0, len(footer)+len(inserts)*8)
	prev := 0
	for _, ins := range inserts {
		out = append(out, footer[prev:ins.at]...)
		// A field header with a zero delta is the long form: the type, then
		// the field number as a zigzag varint. It is legal wherever a field
		// is legal, which is what lets the id be appended to a struct whose
		// other fields are already written rather than spliced among them.
		out = append(out, tI32, schemaElementFieldIDZZ)
		out = appendVarint(out, zigzag(int64(ins.id)))
		prev = ins.at
	}
	out = append(out, footer[prev:]...)
	return out, true, nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// element is one entry of the footer's flat, pre-order schema list.
type element struct {
	name        string
	numChildren int
	fieldID     int
	hasFieldID  bool
	stopAt      int // where the struct's terminating byte is, and so where a field may still be added
}

// schemaElements reads the SchemaElement list out of a FileMetaData,
// skipping everything else the footer holds.
func schemaElements(footer []byte) ([]element, error) {
	r := &thrift{b: footer}
	var out []element
	err := r.readStruct(func(id int, typ byte) error {
		if id != fileMetaDataSchema || typ != tList {
			return r.skip(typ, false)
		}
		size, elemType, err := r.listHeader()
		if err != nil {
			return err
		}
		if elemType != tStruct {
			return fmt.Errorf("iceberg: parquet: the footer's schema is a list of type %d, not of structs", elemType)
		}
		for i := 0; i < size; i++ {
			e, err := r.schemaElement()
			if err != nil {
				return err
			}
			out = append(out, e)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// schemaElement reads one SchemaElement, keeping the three things that
// decide whether and where an id goes.
func (t *thrift) schemaElement() (element, error) {
	var e element
	err := t.readStruct(func(id int, typ byte) error {
		switch {
		case id == schemaElementName && typ == tBinary:
			s, err := t.binary()
			if err != nil {
				return err
			}
			e.name = string(s)
			return nil
		case id == schemaElementChildren && typ == tI32:
			n, err := t.varintZigzag()
			if err != nil {
				return err
			}
			e.numChildren = int(n)
			return nil
		case id == schemaElementFieldID && typ == tI32:
			n, err := t.varintZigzag()
			if err != nil {
				return err
			}
			e.hasFieldID, e.fieldID = true, int(n)
			return nil
		}
		return t.skip(typ, false)
	})
	if err != nil {
		return e, err
	}
	e.stopAt = t.i - 1 // the STOP byte readStruct has just consumed
	return e, nil
}

// thrift reads the compact protocol, which is what a Parquet footer is.
type thrift struct {
	b []byte
	i int
}

func (t *thrift) byte() (byte, error) {
	if t.i >= len(t.b) {
		return 0, io.ErrUnexpectedEOF
	}
	c := t.b[t.i]
	t.i++
	return c, nil
}

func (t *thrift) take(n int) ([]byte, error) {
	// n > len-i, not i+n > len: a huge n must not overflow past the check.
	if n < 0 || n > len(t.b)-t.i {
		return nil, io.ErrUnexpectedEOF
	}
	s := t.b[t.i : t.i+n]
	t.i += n
	return s, nil
}

func (t *thrift) varint() (uint64, error) {
	var v uint64
	for shift := uint(0); ; shift += 7 {
		if shift > 63 {
			return 0, fmt.Errorf("iceberg: parquet: a varint in the footer does not end")
		}
		c, err := t.byte()
		if err != nil {
			return 0, err
		}
		v |= uint64(c&0x7f) << shift
		if c&0x80 == 0 {
			return v, nil
		}
	}
}

func (t *thrift) varintZigzag() (int64, error) {
	v, err := t.varint()
	if err != nil {
		return 0, err
	}
	return int64(v>>1) ^ -int64(v&1), nil
}

func (t *thrift) binary() ([]byte, error) {
	n, err := t.varint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(t.b)-t.i) { // #nosec G115 -- a remaining buffer length, never negative
		return nil, io.ErrUnexpectedEOF
	}
	return t.take(int(n)) // #nosec G115 -- n is checked against the remaining buffer above
}

// readStruct walks a struct, handing each field to fn, which must consume
// exactly that field's value.
func (t *thrift) readStruct(fn func(id int, typ byte) error) error {
	last := 0
	for {
		h, err := t.byte()
		if err != nil {
			return err
		}
		if h == 0 { // STOP
			return nil
		}
		typ := h & 0x0f
		id := last + int(h>>4)
		if h>>4 == 0 {
			n, err := t.varintZigzag()
			if err != nil {
				return err
			}
			id = int(n)
		}
		last = id
		if err := fn(id, typ); err != nil {
			return err
		}
	}
}

// listHeader reads a list or set header: its length and its element type.
func (t *thrift) listHeader() (int, byte, error) {
	h, err := t.byte()
	if err != nil {
		return 0, 0, err
	}
	elem := h & 0x0f
	size := int(h >> 4)
	if size == 0x0f {
		n, err := t.varint()
		if err != nil {
			return 0, 0, err
		}
		if n > uint64(len(t.b)) {
			return 0, 0, fmt.Errorf("iceberg: parquet: a list in the footer claims %d elements", n)
		}
		size = int(n) // #nosec G115 -- n is checked against the buffer length above
	}
	if size < 0 || size > len(t.b) {
		return 0, 0, fmt.Errorf("iceberg: parquet: a list in the footer claims %d elements", size)
	}
	return size, elem, nil
}

// skip consumes one value of the given type. inCollection says the value is
// an element of a list, set or map, where a boolean costs a byte of its own
// rather than riding in the field header.
func (t *thrift) skip(typ byte, inCollection bool) error {
	switch typ {
	case tBoolTrue, tBoolFalse:
		if inCollection {
			_, err := t.byte()
			return err
		}
		return nil
	case tByte:
		_, err := t.byte()
		return err
	case tI16, tI32, tI64:
		_, err := t.varintZigzag()
		return err
	case tDouble:
		_, err := t.take(8)
		return err
	case tBinary:
		_, err := t.binary()
		return err
	case tList, tSet:
		size, elem, err := t.listHeader()
		if err != nil {
			return err
		}
		for i := 0; i < size; i++ {
			if err := t.skip(elem, true); err != nil {
				return err
			}
		}
		return nil
	case tMap:
		n, err := t.varint()
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
		kv, err := t.byte()
		if err != nil {
			return err
		}
		key, val := kv>>4, kv&0x0f
		for i := uint64(0); i < n; i++ {
			if err := t.skip(key, true); err != nil {
				return err
			}
			if err := t.skip(val, true); err != nil {
				return err
			}
		}
		return nil
	case tStruct:
		// Its fields have to be consumed too: a struct is skipped by walking
		// it, not by finding the next zero byte.
		return t.readStruct(func(_ int, typ byte) error { return t.skip(typ, false) })
	}
	return fmt.Errorf("iceberg: parquet: the footer holds a value of thrift type %d, which this reader does not know", typ)
}

func zigzag(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) } // #nosec G115 -- zigzag encoding is defined on the two's-complement bits

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// tailRing keeps the last n bytes written to it and nothing more, so a copy
// of any size can be watched for the footer it ends with at a fixed cost.
type tailRing struct {
	buf  []byte
	at   int
	full bool
}

func newTailRing(n int) *tailRing {
	if n < 8 {
		n = 8
	}
	return &tailRing{buf: make([]byte, n)}
}

func (t *tailRing) Write(p []byte) (int, error) {
	n := len(p)
	if len(p) >= len(t.buf) {
		copy(t.buf, p[len(p)-len(t.buf):])
		t.at, t.full = 0, true
		return n, nil
	}
	for len(p) > 0 {
		c := copy(t.buf[t.at:], p)
		p = p[c:]
		t.at += c
		if t.at == len(t.buf) {
			t.at, t.full = 0, true
		}
	}
	return n, nil
}

// bytes is what was written last, in order.
func (t *tailRing) bytes() []byte {
	if !t.full {
		return t.buf[:t.at]
	}
	out := make([]byte, 0, len(t.buf))
	out = append(out, t.buf[t.at:]...)
	return append(out, t.buf[:t.at]...)
}
