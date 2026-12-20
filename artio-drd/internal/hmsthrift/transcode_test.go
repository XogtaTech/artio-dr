package hmsthrift

import (
	"encoding/json"
	"strings"
	"testing"
)

// transcodeAndRead round-trips a TJSON struct through the binary encoder and
// back out with the reader, which is the property that matters: whatever Hive
// sent must survive to the metastore unchanged.
func transcodeAndRead(t *testing.T, tjson string) *reader {
	t.Helper()
	w := &writer{}
	if err := transcodeStructJSON(w, json.RawMessage(tjson)); err != nil {
		t.Fatalf("transcode: %v", err)
	}
	return &reader{src: strings.NewReader(string(w.buf))}
}

func TestTranscodePrimitiveFields(t *testing.T) {
	r := transcodeAndRead(t, `{"1":{"str":"orders"},"4":{"i32":1787599722},"5":{"tf":0},"6":{"i64":99}}`)

	type field struct {
		id  int16
		typ byte
	}
	seen := map[field]any{}
	for {
		fieldType, id, err := r.readFieldBegin()
		if err != nil {
			t.Fatalf("readFieldBegin: %v", err)
		}
		if fieldType == typeStop {
			break
		}
		switch fieldType {
		case typeString:
			v, _ := r.readString()
			seen[field{id, fieldType}] = v
		case typeI32:
			v, _ := r.readI32()
			seen[field{id, fieldType}] = v
		case typeI64:
			v, _ := r.readI64()
			seen[field{id, fieldType}] = v
		case typeBool:
			v, _ := r.readByte()
			seen[field{id, fieldType}] = v
		default:
			t.Fatalf("unexpected field type %d", fieldType)
		}
	}

	if seen[field{1, typeString}] != "orders" {
		t.Errorf("field 1 = %v", seen[field{1, typeString}])
	}
	if seen[field{4, typeI32}] != int32(1787599722) {
		t.Errorf("field 4 = %v", seen[field{4, typeI32}])
	}
	if seen[field{5, typeBool}] != byte(0) {
		t.Errorf("field 5 = %v", seen[field{5, typeBool}])
	}
	if seen[field{6, typeI64}] != int64(99) {
		t.Errorf("field 6 = %v", seen[field{6, typeI64}])
	}
}

// A real StorageDescriptor fragment: nested struct, list-of-struct, and a map.
// This is the shape that would need hand-modelled Go structs otherwise.
func TestTranscodeNestedStorageDescriptor(t *testing.T) {
	const sd = `{"7":{"rec":{
		"1":{"lst":["rec",2,{"1":{"str":"id"},"2":{"str":"int"}},{"1":{"str":"amt"},"2":{"str":"double"}}]},
		"2":{"str":"hdfs://dr-nn:8020/warehouse/sales.db/orders"},
		"7":{"rec":{"3":{"map":["str","str",1,{"serialization.format":"1"}]}}},
		"12":{"tf":1}}}}`

	r := transcodeAndRead(t, sd)

	fieldType, id, err := r.readFieldBegin()
	if err != nil || fieldType != typeStruct || id != 7 {
		t.Fatalf("outer field = type %d id %d err %v", fieldType, id, err)
	}
	// cols: list<FieldSchema> of 2
	ft, fid, _ := r.readFieldBegin()
	if ft != typeList || fid != 1 {
		t.Fatalf("cols field = type %d id %d", ft, fid)
	}
	elemType, _ := r.readByte()
	count, _ := r.readI32()
	if elemType != typeStruct || count != 2 {
		t.Fatalf("cols = %d elements of type %d", count, elemType)
	}
	for i := 0; i < 2; i++ {
		if err := r.skipValue(typeStruct); err != nil {
			t.Fatalf("skip col %d: %v", i, err)
		}
	}
	// location
	ft, fid, _ = r.readFieldBegin()
	if ft != typeString || fid != 2 {
		t.Fatalf("location field = type %d id %d", ft, fid)
	}
	location, _ := r.readString()
	if location != "hdfs://dr-nn:8020/warehouse/sales.db/orders" {
		t.Fatalf("location = %q — the rewritten location must survive transcoding", location)
	}
	// serdeInfo with its parameter map
	ft, fid, _ = r.readFieldBegin()
	if ft != typeStruct || fid != 7 {
		t.Fatalf("serde field = type %d id %d", ft, fid)
	}
	ft, fid, _ = r.readFieldBegin()
	if ft != typeMap || fid != 3 {
		t.Fatalf("serde params = type %d id %d", ft, fid)
	}
	keyType, _ := r.readByte()
	valType, _ := r.readByte()
	entries, _ := r.readI32()
	if keyType != typeString || valType != typeString || entries != 1 {
		t.Fatalf("map header: key %d val %d n %d", keyType, valType, entries)
	}
	key, _ := r.readString()
	value, _ := r.readString()
	if key != "serialization.format" || value != "1" {
		t.Fatalf("map entry = %q:%q", key, value)
	}
}

func TestTranscodeRejectsUnknownTag(t *testing.T) {
	// An unrecognised tag must fail loudly. Guessing at the width would put a
	// silently corrupt object into the DR catalog.
	w := &writer{}
	err := transcodeStructJSON(w, json.RawMessage(`{"1":{"wat":"x"}}`))
	if err == nil || !strings.Contains(err.Error(), "unknown TJSON type tag") {
		t.Fatalf("expected an unknown-tag error, got %v", err)
	}
}

func TestTranscodeRejectsFieldIDOutsideI16(t *testing.T) {
	// Thrift field ids are i16. A larger key must be refused, not wrapped onto
	// another field's id.
	for _, key := range []string{"32768", "-32769", "65537"} {
		w := &writer{}
		err := transcodeStructJSON(w, json.RawMessage(`{"`+key+`":{"i32":1}}`))
		if err == nil || !strings.Contains(err.Error(), "i16 field id range") {
			t.Fatalf("key %s: expected a field id range error, got %v", key, err)
		}
	}
}

func TestTranscodeRejectsMiscountedList(t *testing.T) {
	// A declared count that disagrees with the payload means the body was
	// truncated or rewritten badly; refuse rather than emit a short list.
	w := &writer{}
	err := transcodeStructJSON(w, json.RawMessage(`{"1":{"lst":["str",3,"a","b"]}}`))
	if err == nil || !strings.Contains(err.Error(), "declares 3") {
		t.Fatalf("expected a count mismatch error, got %v", err)
	}
}

func TestTranscodeRejectsMiscountedMap(t *testing.T) {
	w := &writer{}
	err := transcodeStructJSON(w, json.RawMessage(`{"1":{"map":["str","str",2,{"a":"b"}]}}`))
	if err == nil || !strings.Contains(err.Error(), "declares 2") {
		t.Fatalf("expected a count mismatch error, got %v", err)
	}
}

func TestTranscodeIntegerMapKeys(t *testing.T) {
	// TJSON renders every map key as a JSON string, so non-string key types
	// have to be parsed back to their numeric form.
	r := transcodeAndRead(t, `{"1":{"map":["i32","str",1,{"7":"seven"}]}}`)
	ft, _, _ := r.readFieldBegin()
	if ft != typeMap {
		t.Fatalf("field type = %d", ft)
	}
	keyType, _ := r.readByte()
	_, _ = r.readByte()
	_, _ = r.readI32()
	if keyType != typeI32 {
		t.Fatalf("key type = %d", keyType)
	}
	key, _ := r.readI32()
	if key != 7 {
		t.Fatalf("key = %d, want 7", key)
	}
}

func TestTranscodeEmptyContainers(t *testing.T) {
	// Empty lists and maps are ordinary in table objects and must encode as
	// zero-length rather than being skipped.
	r := transcodeAndRead(t, `{"8":{"lst":["rec",0]},"9":{"map":["str","str",0,{}]}}`)

	ft, id, _ := r.readFieldBegin()
	if ft != typeList || id != 8 {
		t.Fatalf("field = type %d id %d", ft, id)
	}
	if _, err := r.readByte(); err != nil {
		t.Fatalf("elem type: %v", err)
	}
	if n, _ := r.readI32(); n != 0 {
		t.Fatalf("empty list encoded %d elements", n)
	}
	ft, id, _ = r.readFieldBegin()
	if ft != typeMap || id != 9 {
		t.Fatalf("field = type %d id %d", ft, id)
	}
	_, _ = r.readByte()
	_, _ = r.readByte()
	if n, _ := r.readI32(); n != 0 {
		t.Fatalf("empty map encoded %d entries", n)
	}
}

// An integer map key is parsed at its Thrift width: a value that does not fit
// is refused instead of being written truncated.
func TestTranscodeMapKeyRejectsOutOfRangeKeys(t *testing.T) {
	for _, tc := range []struct {
		keyType byte
		key     string
	}{
		{typeByte, "128"},
		{typeI16, "32768"},
		{typeI32, "2147483648"},
		{typeI32, "-2147483649"},
	} {
		if err := transcodeMapKey(&writer{}, tc.keyType, tc.key); err == nil {
			t.Errorf("type %d key %s: accepted, want an out-of-range error", tc.keyType, tc.key)
		}
	}
	w := &writer{}
	if err := transcodeMapKey(w, typeI32, "-2147483648"); err != nil {
		t.Fatalf("in-range i32 key: %v", err)
	}
}
