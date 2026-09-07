package iceberg

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
	"strings"
	"testing"
)

// A Parquet footer, built by hand, so the stamper can be exercised without a
// Parquet writer to vendor. The shape is the one that matters: FileMetaData
// with a flat schema list, a root that counts its children, and columns that
// carry a name and nothing else.

type fakeColumn struct {
	name    string
	fieldID int // 0 for none
	nested  int // num_children, for the nested case
}

func buildFooter(cols []fakeColumn) []byte {
	var schema []byte
	// The root: name (field 4) and num_children (field 5).
	root := appendField(nil, 0, schemaElementName, tBinary, str("spark_schema"))
	root = appendField(root, schemaElementName, schemaElementChildren, tI32, varint(zigzag(int64(len(cols)))))
	schema = append(schema, append(root, 0)...)
	for _, c := range cols {
		e := appendField(nil, 0, 1, tI32, varint(zigzag(6))) // type: BYTE_ARRAY
		e = appendField(e, 1, 3, tI32, varint(zigzag(1)))    // repetition_type: OPTIONAL
		e = appendField(e, 3, schemaElementName, tBinary, str(c.name))
		last := schemaElementName
		if c.nested > 0 {
			e = appendField(e, last, schemaElementChildren, tI32, varint(zigzag(int64(c.nested))))
			last = schemaElementChildren
		}
		if c.fieldID > 0 {
			e = appendField(e, last, schemaElementFieldID, tI32, varint(zigzag(int64(c.fieldID))))
		}
		schema = append(schema, append(e, 0)...)
	}
	// FileMetaData: version (1), schema (2), num_rows (3), created_by (6).
	var md []byte
	md = appendField(md, 0, 1, tI32, varint(zigzag(2)))
	md = append(md, byte(fileMetaDataSchema-1)<<4|tList)
	md = append(md, listHeaderBytes(len(cols)+1, tStruct)...)
	md = append(md, schema...)
	md = appendField(md, fileMetaDataSchema, 3, tI64, varint(zigzag(60)))
	md = appendField(md, 3, 6, tBinary, str("a test"))
	return append(md, 0)
}

func appendField(b []byte, last, id int, typ byte, value []byte) []byte {
	delta := id - last
	if delta > 0 && delta <= 15 {
		b = append(b, byte(delta)<<4|typ)
	} else {
		b = append(b, typ)
		b = append(b, varint(zigzag(int64(id)))...)
	}
	return append(b, value...)
}

func listHeaderBytes(n int, elem byte) []byte {
	if n < 15 {
		return []byte{byte(n)<<4 | elem}
	}
	return append([]byte{0xf0 | elem}, varint(uint64(n))...)
}

func str(s string) []byte    { return append(varint(uint64(len(s))), s...) }
func varint(v uint64) []byte { return appendVarint(nil, v) }

// parquetFile wraps a footer in the header, length and magic a file has.
func parquetFile(footer []byte) []byte {
	out := []byte("PAR1")
	out = append(out, bytes.Repeat([]byte{0x2a}, 64)...) // stand-in for the data pages
	out = append(out, footer...)
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[:4], uint32(len(footer)))
	copy(trailer[4:], "PAR1")
	return append(out, trailer[:]...)
}

// readBack parses the columns of whatever footer the file ends with.
func readBack(t *testing.T, file []byte) []element {
	t.Helper()
	footer, err := footerOf(file, int64(len(file)))
	if err != nil {
		t.Fatalf("footerOf: %v", err)
	}
	els, err := schemaElements(footer)
	if err != nil {
		t.Fatalf("schemaElements: %v", err)
	}
	return els[1:]
}

func TestStampFieldIDsGivesEveryColumnTheTablesID(t *testing.T) {
	file := parquetFile(buildFooter([]fakeColumn{{name: "branch_code"}, {name: "region"}, {name: "business_date"}}))
	var out bytes.Buffer
	n, changed, err := StampFieldIDs(&out, bytes.NewReader(file), int64(len(file)),
		map[string]int{"branch_code": 1, "region": 3, "business_date": 15})
	if err != nil {
		t.Fatalf("StampFieldIDs: %v", err)
	}
	if !changed {
		t.Fatal("a file with no field ids was reported unchanged")
	}
	if n != int64(out.Len()) {
		t.Fatalf("reported %d bytes, wrote %d", n, out.Len())
	}
	if n <= int64(len(file)) {
		t.Fatalf("the stamped file is not longer than the original: %d, was %d", n, len(file))
	}
	// The original bytes are still there, untouched, in front of the new footer.
	if !bytes.HasPrefix(out.Bytes(), file) {
		t.Fatal("the source file's bytes were not copied through unchanged")
	}
	got := map[string]int{}
	for _, c := range readBack(t, out.Bytes()) {
		if !c.hasFieldID {
			t.Fatalf("%s has no field id", c.name)
		}
		got[c.name] = c.fieldID
	}
	for name, want := range map[string]int{"branch_code": 1, "region": 3, "business_date": 15} {
		if got[name] != want {
			t.Fatalf("%s: field id %d, want %d", name, got[name], want)
		}
	}
}

func TestStampFieldIDsLeavesAFileThatAlreadyHasThemAlone(t *testing.T) {
	file := parquetFile(buildFooter([]fakeColumn{{name: "branch_code", fieldID: 7}, {name: "region", fieldID: 9}}))
	var out bytes.Buffer
	n, changed, err := StampFieldIDs(&out, bytes.NewReader(file), int64(len(file)),
		map[string]int{"branch_code": 1, "region": 3})
	if err != nil {
		t.Fatalf("StampFieldIDs: %v", err)
	}
	if changed {
		t.Fatal("a file that already carries ids was rewritten")
	}
	if n != int64(len(file)) || !bytes.Equal(out.Bytes(), file) {
		t.Fatal("a file that already carries ids was not copied byte for byte")
	}
	for _, c := range readBack(t, out.Bytes()) {
		if c.name == "branch_code" && c.fieldID != 7 {
			t.Fatalf("branch_code: the file's own id became %d", c.fieldID)
		}
	}
}

func TestStampFieldIDsRefusesAColumnTheReplicaDoesNotHave(t *testing.T) {
	file := parquetFile(buildFooter([]fakeColumn{{name: "branch_code"}, {name: "region_cd"}}))
	_, _, err := StampFieldIDs(io.Discard, bytes.NewReader(file), int64(len(file)), map[string]int{"branch_code": 1})
	if err == nil || !strings.Contains(err.Error(), "region_cd") {
		t.Fatalf("a column the replica has no id for: %v, want a refusal naming it", err)
	}
}

func TestStampFieldIDsRefusesNestedColumns(t *testing.T) {
	// A nested column's leaves follow it in the flat list, so the root's
	// child count no longer matches the number of elements.
	file := parquetFile(buildFooter([]fakeColumn{{name: "address", nested: 1}, {name: "city"}}))
	_, _, err := StampFieldIDs(io.Discard, bytes.NewReader(file), int64(len(file)), map[string]int{"address": 1, "city": 2})
	if err == nil || !strings.Contains(err.Error(), "nested") {
		t.Fatalf("a nested schema: %v, want a refusal naming it", err)
	}
}

func TestStampFieldIDsRefusesWhatIsNotParquet(t *testing.T) {
	_, _, err := StampFieldIDs(io.Discard, strings.NewReader("not a parquet file at all"), 25, nil)
	if err == nil || !strings.Contains(err.Error(), "PAR1") {
		t.Fatalf("a file that is not Parquet: %v, want a refusal", err)
	}
}

// The tail ring is what keeps the copy streaming: whatever the file's size,
// only the last few bytes are ever held.
func TestTailRingKeepsTheLastBytes(t *testing.T) {
	r := newTailRing(8)
	for _, chunk := range []string{"abc", "de", "fghijkl", "mn"} {
		if _, err := r.Write([]byte(chunk)); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if got := string(r.bytes()); got != "ghijklmn" {
		t.Fatalf("tail: %q", got)
	}
	r = newTailRing(8)
	_, _ = r.Write([]byte("ab"))
	if got := string(r.bytes()); got != "ab" {
		t.Fatalf("a short file's tail: %q", got)
	}
}

// A file the replicator has actually met, when one is put in front of the
// test: ARTIO_TEST_PARQUET names a Parquet file, and the ids of its columns
// are whatever the file's own order suggests. It proves the reader against a
// real footer rather than a built one.
func TestStampFieldIDsOnARealFile(t *testing.T) {
	path := os.Getenv("ARTIO_TEST_PARQUET")
	if path == "" {
		t.Skip("set ARTIO_TEST_PARQUET to a Parquet file to run this")
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	footer, err := footerOf(body, int64(len(body)))
	if err != nil {
		t.Fatalf("footerOf: %v", err)
	}
	els, err := schemaElements(footer)
	if err != nil {
		t.Fatalf("schemaElements: %v", err)
	}
	ids := map[string]int{}
	for i, c := range els[1:] {
		ids[c.name] = i + 1
	}
	var out bytes.Buffer
	if _, _, err := StampFieldIDs(&out, bytes.NewReader(body), int64(len(body)), ids); err != nil {
		t.Fatalf("StampFieldIDs: %v", err)
	}
	for i, c := range readBack(t, out.Bytes()) {
		if !c.hasFieldID || c.fieldID != i+1 {
			t.Fatalf("%s: field id %d (present %v), want %d", c.name, c.fieldID, c.hasFieldID, i+1)
		}
	}
}
