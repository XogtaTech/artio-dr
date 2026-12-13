package iceberg

import (
	"errors"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/avroguard"
)

// hostileManifest is a container whose single block holds payload, built by
// hand because no encoder writes these.
func hostileManifest(schema string, count int64, payload []byte) []byte {
	zz := func(v int64) []byte {
		u := uint64(v<<1) ^ uint64(v>>63)
		var out []byte
		for u >= 0x80 {
			out = append(out, byte(u)|0x80)
			u >>= 7
		}
		return append(out, byte(u))
	}
	sync := make([]byte, 16)
	var b []byte
	b = append(b, "Obj\x01"...)
	b = append(b, zz(1)...)
	b = append(b, zz(11)...)
	b = append(b, "avro.schema"...)
	b = append(b, zz(int64(len(schema)))...)
	b = append(b, schema...)
	b = append(b, zz(0)...)
	b = append(b, sync...)
	b = append(b, zz(count)...)
	b = append(b, zz(int64(len(payload)))...)
	b = append(b, payload...)
	return append(b, sync...)
}

// A manifest is read from a store the replicator does not control. These are
// the shapes the advisories describe, plus a block that declares 2^62
// records; ReadAvro refuses each promptly, before hamba decodes a byte.
func TestReadAvroRefusesHostileManifests(t *testing.T) {
	// The shape of column_sizes: an array of key/value records.
	const entry = `{"type":"record","name":"manifest_entry","fields":[
		{"name":"status","type":"int"},
		{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118",
			"fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
		{"name":"props","type":{"type":"map","values":"null"}}]}`
	huge := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01} // 2^62
	minInt := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	cases := map[string][]byte{
		"GO-2026-5046 array count 2^62":   hostileManifest(entry, 1, append([]byte{2, 2}, huge...)),
		"GO-2026-5047 array count MinInt": hostileManifest(entry, 1, append([]byte{2, 2}, minInt...)),
		"GO-2026-5048 map count 2^62":     hostileManifest(entry, 1, append([]byte{2, 0}, huge...)),
		"record count 2^62":               hostileManifest(entry, 1<<62, []byte{2, 0, 0}),
		"string length 2^62":              hostileManifest(`"string"`, 1, huge),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := ReadAvro(body)
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, avroguard.ErrLimit) && !errors.Is(err, avroguard.ErrMalformed) {
					t.Fatalf("want a limit or malformed error, got %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("a hostile manifest hung ReadAvro")
			}
		})
	}
}

func TestReadAvroRefusesAnOversizedFile(t *testing.T) {
	if _, err := ReadAvro(make([]byte, maxManifestBytes+1)); err == nil {
		t.Fatal("an oversized manifest was read")
	}
}
