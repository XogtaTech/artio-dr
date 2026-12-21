package hmsstream

import (
	"context"
	"strings"
	"testing"
)

// The pentest of 2026-12-21 (E-4): a location the rewrite owns must not be
// steerable outside the target prefix by the text after the prefix, and a
// location the rewrite does not own must not be rewritten at all.

func handleBody(t *testing.T, rewrite LocationRewrite, location string) (replayed []ReplayRequest, skipped []SkipReason) {
	t.Helper()
	replayer := &recordingReplayer{}
	sink := &MetadataSink{Rewrite: rewrite, Replayer: replayer, Logf: func(string, ...any) {}}
	sink.OnSkip = func(_ Event, reason SkipReason) { skipped = append(skipped, reason) }
	event := Normalize(Notification{
		EventID: 7, EventType: "CREATE_TABLE", Database: "db", Table: "t", MessageFormat: "json-0.2",
		MessageBody: `{"tableObjJson":"{\"sd\":{\"location\":\"` + location + `\"}}","location":"` + location + `"}`,
	})
	if err := sink.Handle(context.Background(), event); err != nil {
		t.Fatalf("Handle(%q): %v", location, err)
	}
	return replayer.requests, skipped
}

var unsafeLocationSuffixes = []string{
	"/../../etc",
	"/t/../../../etc/passwd",
	"/..",
	"/./t",
	"/t//x",
	"/%2e%2e/%2e%2e/etc",
	"/%2E%2E/x",
	"/%2e%2e%2f%2e%2e%2fetc",
	"/t%2f..%2f..%2fetc",
	"/%252e%252e/%252e%252e/etc",
	"/%25%32%65%25%32%65/x",
	`/\u002e\u002e/\u002e\u002e/etc`,
	`/t\/..\/..\/etc`,
	`/t\\..`,
	"/t/..\\\\..",
}

func TestPrefixRewriteRefusesTraversalAfterTheSourcePrefix(t *testing.T) {
	rewrite, err := NewLocationRewrite("PREFIX", "hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror", nil,
		"hdfs://nameservice1/warehouse")
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"hdfs://primary:8020/warehouse", "hdfs://nameservice1/warehouse"} {
		for _, suffix := range unsafeLocationSuffixes {
			location := source + suffix
			replayed, skipped := handleBody(t, rewrite, location)
			if len(replayed) != 0 {
				t.Errorf("%q replayed as %s", location, replayed[0].RewrittenBody)
			}
			if len(skipped) != 1 || skipped[0] != SkipUnsafeLocation {
				t.Errorf("%q: skips %v, want [%s]", location, skipped, SkipUnsafeLocation)
			}
			if !strings.Contains(suffix, `\`) {
				if _, err := rewrite.RewriteLocation(location); err == nil {
					t.Errorf("RewriteLocation(%q) accepted", location)
				}
			}
		}
	}
}

func TestRelativeRewriteRefusesTraversalAfterTheAuthority(t *testing.T) {
	rewrite, err := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020", "nameservice1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"hdfs://primary:8020", "hdfs://nameservice1", "HDFS://PRIMARY:8020"} {
		for _, suffix := range unsafeLocationSuffixes {
			location := source + "/warehouse" + suffix
			replayed, skipped := handleBody(t, rewrite, location)
			if len(replayed) != 0 {
				t.Errorf("%q replayed as %s", location, replayed[0].RewrittenBody)
			}
			if len(skipped) != 1 || skipped[0] != SkipUnsafeLocation {
				t.Errorf("%q: skips %v, want [%s]", location, skipped, SkipUnsafeLocation)
			}
			if !strings.Contains(suffix, `\`) {
				if _, err := rewrite.RewriteLocation(location); err == nil {
					t.Errorf("RewriteLocation(%q) accepted", location)
				}
			}
		}
	}
}

// The source prefix matches only at a segment boundary, with the scheme and
// authority exactly as configured. Anything else is not this rewrite's
// location and is replayed untouched — never folded into the target.
func TestPrefixRewriteMatchesOnlyAtASegmentBoundary(t *testing.T) {
	rewrite, err := NewLocationRewrite("PREFIX", "hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, foreign := range []string{
		"hdfs://primary:8020/warehouse-evil/t",
		"hdfs://primary:8020/warehouse.bak/t",
		"hdfs://primary:8020/warehouse%2fx/t",
		"hdfs://primary:80201/warehouse/t",
		"hdfs://primary:8020.evil/warehouse/t",
		"xhdfs://primary:8020/warehouse/t",
		"s3a://bucket/hdfs://primary:8020/warehouse/t",
	} {
		replayed, skipped := handleBody(t, rewrite, foreign)
		if len(skipped) != 0 || len(replayed) != 1 {
			t.Errorf("%q: replayed %d, skips %v", foreign, len(replayed), skipped)
			continue
		}
		if body := replayed[0].RewrittenBody; strings.Contains(body, "dr:8020") || strings.Contains(body, "mirror") {
			t.Errorf("%q was rewritten: %s", foreign, body)
		}
		if got, err := rewrite.RewriteLocation(foreign); err != nil || got != foreign {
			t.Errorf("RewriteLocation(%q) = %q, %v", foreign, got, err)
		}
	}
	for location, want := range map[string]string{
		"hdfs://primary:8020/warehouse":              "hdfs://dr:8020/mirror",
		"hdfs://primary:8020/warehouse/":             "hdfs://dr:8020/mirror/",
		"hdfs://primary:8020/warehouse/db.db/t":      "hdfs://dr:8020/mirror/db.db/t",
		"hdfs://primary:8020/warehouse/t/dt=1 2%3A3": "hdfs://dr:8020/mirror/t/dt=1 2%3A3",
		"hdfs://primary:8020/warehouse/..hidden/t":   "hdfs://dr:8020/mirror/..hidden/t",
	} {
		replayed, skipped := handleBody(t, rewrite, location)
		if len(skipped) != 0 || len(replayed) != 1 || !strings.Contains(replayed[0].RewrittenBody, `"location":"`+want+`"`) {
			t.Errorf("%q: skips %v, replayed %v, want %q", location, skipped, replayed, want)
		}
		if got, err := rewrite.RewriteLocation(location); err != nil || got != want {
			t.Errorf("RewriteLocation(%q) = %q, %v, want %q", location, got, err, want)
		}
	}
}

// RELATIVE strips only an authority listed exactly; a near miss is a
// different cluster, and an empty list is refused rather than read as "any".
func TestRelativeRewriteStripsOnlyListedAuthorities(t *testing.T) {
	if _, err := NewLocationRewrite("RELATIVE", "", "", nil); err == nil {
		t.Fatal("RELATIVE with no stripAuthorities accepted: it would strip every cluster's authority")
	}
	if _, err := NewLocationRewrite("RELATIVE", "", "", []string{" "}); err == nil {
		t.Fatal("RELATIVE with only blank stripAuthorities accepted")
	}
	rewrite, err := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	if err != nil {
		t.Fatal(err)
	}
	for _, foreign := range []string{
		"hdfs://primary/warehouse/t",
		"hdfs://primary:9999/warehouse/t",
		"hdfs://user@primary:8020/warehouse/t",
		"hdfs://primary:8020.evil/warehouse/t",
		"hdfs://evil:8020/warehouse/t",
		"s3a://primary:8020/warehouse/t",
	} {
		replayed, skipped := handleBody(t, rewrite, foreign)
		if len(skipped) != 0 || len(replayed) != 1 || !strings.Contains(replayed[0].RewrittenBody, `"location":"`+foreign+`"`) {
			t.Errorf("%q: skips %v, replayed %v — it is not the primary's and must stay as it is", foreign, skipped, replayed)
		}
		if got, err := rewrite.RewriteLocation(foreign); err != nil || got != foreign {
			t.Errorf("RewriteLocation(%q) = %q, %v", foreign, got, err)
		}
	}
	replayed, _ := handleBody(t, rewrite, "hdfs://primary:8020/warehouse/t")
	if len(replayed) != 1 || !strings.Contains(replayed[0].RewrittenBody, `"location":"/warehouse/t"`) {
		t.Fatalf("listed authority not stripped: %v", replayed)
	}
}

// Configured prefixes are Artio's own settings: refused when unclean.
func TestLocationRewriteRefusesUncleanConfiguredPrefixes(t *testing.T) {
	for _, pair := range [][2]string{
		{"hdfs://primary:8020/warehouse/..", "hdfs://dr:8020/mirror"},
		{"hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror/../.."},
		{"hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror/%2e%2e"},
		{"hdfs://primary:8020//warehouse", "hdfs://dr:8020/mirror"},
		{"warehouse", "hdfs://dr:8020/mirror"},
	} {
		if _, err := NewLocationRewrite("PREFIX", pair[0], pair[1], nil); err == nil {
			t.Errorf("NewLocationRewrite(%q, %q) accepted", pair[0], pair[1])
		}
	}
	if _, err := NewLocationRewrite("PREFIX", "hdfs://p:8020", "hdfs://dr:8020", nil, "hdfs://ns/../x"); err == nil {
		t.Error("an unclean source alias was accepted")
	}
}

// An Iceberg table in the metastore names its current metadata file in the
// table's parameters, and the rewrite treats metadata_location and
// previous_metadata_location exactly as it treats the storage location: the
// same unsafe spellings refuse the event, raw or JSON-escaped.
func TestIcebergMetadataLocationParametersFollowTheSameRules(t *testing.T) {
	rewrite, err := NewLocationRewrite("PREFIX", "hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror", nil)
	if err != nil {
		t.Fatal(err)
	}
	icebergBody := func(param, location string) string {
		return `{"tableObjJson":"{\"sd\":{\"location\":\"hdfs://primary:8020/warehouse/db.db/t\"},` +
			`\"parameters\":{\"table_type\":\"ICEBERG\",\"` + param + `\":\"` + location + `\"}}"}`
	}
	for _, param := range []string{"metadata_location", "previous_metadata_location"} {
		for _, suffix := range unsafeLocationSuffixes {
			location := "hdfs://primary:8020/warehouse/db.db/t/metadata" + suffix
			if out, err := rewrite.RewriteBody(icebergBody(param, location)); err == nil {
				t.Errorf("%s %q rewritten to %s", param, location, out)
			}
		}
		foreign := "hdfs://primary:8020/warehouse-evil/db.db/t/metadata/v1.metadata.json"
		if out, err := rewrite.RewriteBody(icebergBody(param, foreign)); err != nil || !strings.Contains(out, foreign) {
			t.Errorf("%s %q: %s, %v", param, foreign, out, err)
		}
		safe := "hdfs://primary:8020/warehouse/db.db/t/metadata/00001-a.metadata.json"
		out, err := rewrite.RewriteBody(icebergBody(param, safe))
		if err != nil || !strings.Contains(out, "hdfs://dr:8020/mirror/db.db/t/metadata/00001-a.metadata.json") {
			t.Errorf("%s %q: %s, %v", param, safe, out, err)
		}
	}
}
