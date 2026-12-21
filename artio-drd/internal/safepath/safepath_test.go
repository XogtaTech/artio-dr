package safepath

import "testing"

func TestSegmentsRefusesEveryTraversalSpelling(t *testing.T) {
	for _, bad := range []string{
		"", "relative", "/..", "/a/..", "/a/../b", "/.", "/a/./b", "//a", "/a//b", "/a/",
		"/%2e%2e", "/%2E%2e/x", "/%2e", "/a%2fb", "/a%2F..", "/%2e%2e%2f%2e%2e%2fetc",
		"/a%5cb", "/a\\b", "/a\x00b", "/a\nb", "/%00",
		"/%252e%252e", "/%25%32%65", "/a%2541",
	} {
		if segments, err := Segments(bad, false); err == nil {
			t.Errorf("Segments(%q) = %q, want a refusal", bad, segments)
		}
	}
}

func TestSegmentsKeepsOrdinaryNames(t *testing.T) {
	for _, good := range []string{
		"/", "/a", "/a/b.c", "/..a", "/a..", "/a...b", "/x%41", "/100%", "/%zz", "/a b/c d",
		"/dt=2026-12-21 10%3A00", "/ünïcode",
	} {
		if _, err := Segments(good, false); err != nil {
			t.Errorf("Segments(%q): %v", good, err)
		}
	}
	if segments, err := Segments("/a/b/", true); err != nil || len(segments) != 2 {
		t.Errorf("trailing slash allowed: %q, %v", segments, err)
	}
	if _, err := Segments("/a//", true); err == nil {
		t.Error("only one trailing slash is allowed")
	}
}

func TestJoinNeverCleans(t *testing.T) {
	if got := Join("/", nil); got != "/" {
		t.Errorf("Join(/) = %q", got)
	}
	if got := Join("/dr/", []string{"a", "b"}); got != "/dr/a/b" {
		t.Errorf("Join = %q", got)
	}
}

func TestSplitQualified(t *testing.T) {
	for input, want := range map[string][4]string{
		"hdfs://nn:8020/a/b": {"hdfs", "nn:8020", "/a/b", "q"},
		"hdfs://nn:8020":     {"hdfs", "nn:8020", "/", "q"},
		"/a/b":               {"", "", "/a/b", ""},
		"/a/hdfs://x/b":      {"", "", "/a/hdfs://x/b", ""},
		"hdfs://u@nn:8020/a": {"hdfs", "u@nn:8020", "/a", "q"},
		"file:///etc/passwd": {"file", "", "/etc/passwd", "q"},
	} {
		scheme, authority, rest, qualified := SplitQualified(input)
		if scheme != want[0] || authority != want[1] || rest != want[2] || qualified != (want[3] == "q") {
			t.Errorf("SplitQualified(%q) = %q %q %q %v", input, scheme, authority, rest, qualified)
		}
	}
}

func TestPathPart(t *testing.T) {
	for input, want := range map[string]string{
		"hdfs://nn:8020/w": "/w", "hdfs://nn:8020": "/", "file:/tmp/x": "/tmp/x", "/w/x": "/w/x",
	} {
		if got, ok := PathPart(input); !ok || got != want {
			t.Errorf("PathPart(%q) = %q, %v", input, got, ok)
		}
	}
	for _, bad := range []string{"warehouse", "1x:/a", ":/a", "file:tmp"} {
		if got, ok := PathPart(bad); ok {
			t.Errorf("PathPart(%q) = %q, want not ok", bad, got)
		}
	}
}
