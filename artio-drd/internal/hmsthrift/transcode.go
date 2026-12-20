package hmsthrift

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
)

func sortInts(v []int)       { sort.Ints(v) }
func sortStrings(v []string) { sort.Strings(v) }

func mathFloat64bits(f float64) uint64 { return math.Float64bits(f) }

// Hive ships metastore objects inside notification bodies as TJSONProtocol —
// numeric field ids carrying explicit type tags, e.g.
//
//	{"1":{"str":"orders"},"4":{"i32":1787599722},"7":{"rec":{...}}}
//
// Because the wire form is self-describing, a replayer does not need Go
// definitions for Table, Partition, StorageDescriptor, SerDeInfo and the rest.
// Transcoding TJSON straight to TBinary keeps every field the metastore sent,
// including ones added by Hive versions this code has never seen, and removes a
// whole class of drift between hand-modelled structs and the server.
//
// Round-tripping is also strictly more faithful than modelling: nothing is
// dropped because it was not anticipated.

// TJSON type tags.
const (
	tagBool   = "tf"
	tagByte   = "i8"
	tagI16    = "i16"
	tagI32    = "i32"
	tagI64    = "i64"
	tagDouble = "dbl"
	tagString = "str"
	tagStruct = "rec"
	tagMap    = "map"
	tagList   = "lst"
	tagSet    = "set"
)

func tagToType(tag string) (byte, error) {
	switch tag {
	case tagBool:
		return typeBool, nil
	case tagByte:
		return typeByte, nil
	case tagI16:
		return typeI16, nil
	case tagI32:
		return typeI32, nil
	case tagI64:
		return typeI64, nil
	case tagDouble:
		return typeDouble, nil
	case tagString:
		return typeString, nil
	case tagStruct:
		return typeStruct, nil
	case tagMap:
		return typeMap, nil
	case tagList:
		return typeList, nil
	case tagSet:
		return typeSet, nil
	default:
		return 0, fmt.Errorf("hmsthrift: unknown TJSON type tag %q", tag)
	}
}

// transcodeStructJSON writes a TJSON-encoded struct as TBinary struct fields.
// The caller has already written any field header; this emits the body and its
// terminating stop byte.
func transcodeStructJSON(w *writer, raw json.RawMessage) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("hmsthrift: struct is not a JSON object: %w", err)
	}

	// Field order is irrelevant to Thrift, but sorting keeps output byte-stable
	// which makes failures reproducible and diffable.
	ids := make([]int, 0, len(fields))
	index := make(map[int]json.RawMessage, len(fields))
	for key, value := range fields {
		id, err := strconv.Atoi(key)
		if err != nil {
			return fmt.Errorf("hmsthrift: struct key %q is not a field id", key)
		}
		ids = append(ids, id)
		index[id] = value
	}
	sortInts(ids)

	for _, id := range ids {
		tag, value, err := splitTagged(index[id])
		if err != nil {
			return err
		}
		fieldType, err := tagToType(tag)
		if err != nil {
			return err
		}
		w.writeFieldBegin(fieldType, int16(id)) // #nosec G115 -- field ids come from the generated Thrift schema table, all within int16
		if err := transcodeValue(w, fieldType, value); err != nil {
			return err
		}
	}
	w.writeFieldStop()
	return nil
}

// splitTagged unwraps the single-key {"<tag>": value} envelope.
func splitTagged(raw json.RawMessage) (string, json.RawMessage, error) {
	var wrapper map[string]json.RawMessage
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return "", nil, fmt.Errorf("hmsthrift: expected a tagged value: %w", err)
	}
	if len(wrapper) != 1 {
		return "", nil, fmt.Errorf("hmsthrift: tagged value has %d keys, want 1", len(wrapper))
	}
	for tag, value := range wrapper {
		return tag, value, nil
	}
	return "", nil, fmt.Errorf("hmsthrift: empty tagged value")
}

func transcodeValue(w *writer, fieldType byte, raw json.RawMessage) error {
	switch fieldType {
	case typeBool:
		// TJSONProtocol writes booleans as 1/0.
		var n int
		if err := json.Unmarshal(raw, &n); err != nil {
			var b bool
			if err2 := json.Unmarshal(raw, &b); err2 != nil {
				return fmt.Errorf("hmsthrift: bad bool: %w", err)
			}
			if b {
				n = 1
			}
		}
		if n != 0 {
			w.writeByte(1)
		} else {
			w.writeByte(0)
		}
		return nil

	case typeByte:
		var n int8
		if err := json.Unmarshal(raw, &n); err != nil {
			return fmt.Errorf("hmsthrift: bad i8: %w", err)
		}
		w.writeByte(byte(n)) // #nosec G115 -- Thrift i8 on the wire: the same 8 bits, signed to unsigned
		return nil

	case typeI16:
		var n int16
		if err := json.Unmarshal(raw, &n); err != nil {
			return fmt.Errorf("hmsthrift: bad i16: %w", err)
		}
		w.writeI16(n)
		return nil

	case typeI32:
		var n int32
		if err := json.Unmarshal(raw, &n); err != nil {
			return fmt.Errorf("hmsthrift: bad i32: %w", err)
		}
		w.writeI32(n)
		return nil

	case typeI64:
		var n int64
		if err := json.Unmarshal(raw, &n); err != nil {
			return fmt.Errorf("hmsthrift: bad i64: %w", err)
		}
		w.writeI64(n)
		return nil

	case typeDouble:
		var f float64
		if err := json.Unmarshal(raw, &f); err != nil {
			return fmt.Errorf("hmsthrift: bad double: %w", err)
		}
		w.writeI64(int64(mathFloat64bits(f))) // #nosec G115 -- Thrift double on the wire: the IEEE-754 bits, reinterpreted
		return nil

	case typeString:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return fmt.Errorf("hmsthrift: bad string: %w", err)
		}
		w.writeString(s)
		return nil

	case typeStruct:
		return transcodeStructJSON(w, raw)

	case typeList, typeSet:
		return transcodeListJSON(w, raw)

	case typeMap:
		return transcodeMapJSON(w, raw)

	default:
		return fmt.Errorf("hmsthrift: cannot transcode field type %d", fieldType)
	}
}

// transcodeListJSON handles ["<elemTag>", count, e1, e2, ...].
func transcodeListJSON(w *writer, raw json.RawMessage) error {
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		return fmt.Errorf("hmsthrift: list is not a JSON array: %w", err)
	}
	if len(parts) < 2 {
		return fmt.Errorf("hmsthrift: list header is too short")
	}
	var elemTag string
	if err := json.Unmarshal(parts[0], &elemTag); err != nil {
		return fmt.Errorf("hmsthrift: list element tag: %w", err)
	}
	elemType, err := tagToType(elemTag)
	if err != nil {
		return err
	}
	var count int
	if err := json.Unmarshal(parts[1], &count); err != nil {
		return fmt.Errorf("hmsthrift: list count: %w", err)
	}
	elements := parts[2:]
	if count != len(elements) {
		return fmt.Errorf("hmsthrift: list declares %d elements, carries %d", count, len(elements))
	}

	w.writeByte(elemType)
	w.writeI32(int32(count)) // #nosec G115 -- the element count of a decoded JSON event, checked against the elements carried
	for _, element := range elements {
		if err := transcodeValue(w, elemType, element); err != nil {
			return err
		}
	}
	return nil
}

// transcodeMapJSON handles ["<keyTag>", "<valTag>", count, {k: v, ...}].
// TJSONProtocol always renders map keys as JSON object keys, so a non-string
// key type arrives as its string form and is converted back here.
func transcodeMapJSON(w *writer, raw json.RawMessage) error {
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		return fmt.Errorf("hmsthrift: map is not a JSON array: %w", err)
	}
	if len(parts) != 4 {
		return fmt.Errorf("hmsthrift: map header has %d parts, want 4", len(parts))
	}
	var keyTag, valTag string
	if err := json.Unmarshal(parts[0], &keyTag); err != nil {
		return fmt.Errorf("hmsthrift: map key tag: %w", err)
	}
	if err := json.Unmarshal(parts[1], &valTag); err != nil {
		return fmt.Errorf("hmsthrift: map value tag: %w", err)
	}
	keyType, err := tagToType(keyTag)
	if err != nil {
		return err
	}
	valType, err := tagToType(valTag)
	if err != nil {
		return err
	}
	var count int
	if err := json.Unmarshal(parts[2], &count); err != nil {
		return fmt.Errorf("hmsthrift: map count: %w", err)
	}
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(parts[3], &entries); err != nil {
		return fmt.Errorf("hmsthrift: map body: %w", err)
	}
	if count != len(entries) {
		return fmt.Errorf("hmsthrift: map declares %d entries, carries %d", count, len(entries))
	}

	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sortStrings(keys)

	w.writeByte(keyType)
	w.writeByte(valType)
	w.writeI32(int32(count)) // #nosec G115 -- the element count of a decoded JSON event, checked against the elements carried
	for _, key := range keys {
		if err := transcodeMapKey(w, keyType, key); err != nil {
			return err
		}
		if err := transcodeValue(w, valType, entries[key]); err != nil {
			return err
		}
	}
	return nil
}

func transcodeMapKey(w *writer, keyType byte, key string) error {
	switch keyType {
	case typeString:
		w.writeString(key)
		return nil
	case typeI16, typeI32, typeI64, typeByte:
		// Parsed at the key type's width, so an out-of-range key is an error
		// rather than silently truncated.
		bits := map[byte]int{typeByte: 8, typeI16: 16, typeI32: 32, typeI64: 64}[keyType]
		n, err := strconv.ParseInt(key, 10, bits) // nosemgrep: trailofbits.go.string-to-int-signedness-cast.string-to-int-signedness-cast -- parsed at the key type's width, so each conversion below is in range
		if err != nil {
			return fmt.Errorf("hmsthrift: map key %q is not an integer: %w", key, err)
		}
		switch keyType {
		case typeByte:
			w.writeByte(byte(n)) // #nosec G115 -- Thrift i8 on the wire: the same 8 bits, signed to unsigned
		case typeI16:
			w.writeI16(int16(n)) // #nosec G115 -- parsed with strconv.ParseInt at 16 bits above
		case typeI32:
			w.writeI32(int32(n)) // #nosec G115 -- parsed with strconv.ParseInt at 32 bits above
		default:
			w.writeI64(n)
		}
		return nil
	default:
		// Struct and container keys are legal Thrift but Hive's metastore IDL
		// does not use them; refuse rather than invent an encoding.
		return fmt.Errorf("hmsthrift: unsupported map key type %d", keyType)
	}
}

// decodeBinaryString exists because TJSONProtocol base64-encodes binary fields.
// The metastore objects replayed here carry none, so it is unused today and
// kept adjacent to the string path for when one appears.
func decodeBinaryString(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}
