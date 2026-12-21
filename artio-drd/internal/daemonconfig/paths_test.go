package daemonconfig

import (
	"strings"
	"testing"
)

func sinkPathConfig(t *testing.T, copyLine, metadataLine string) error {
	t.Helper()
	lines := []string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020', hms: 'thrift://primary-hms:9083'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: dr",
		"        copy: " + copyLine,
	}
	if metadataLine != "" {
		lines = append(lines, "        metadata: "+metadataLine)
	}
	_, err := Load(writeConfig(t, strings.Join(lines, "\n")))
	return err
}

// Artio's own path settings are refused when unclean, never cleaned into a
// different place than the one written (pentest 2026-12-21, E-3).
func TestLoadRefusesUncleanSinkPaths(t *testing.T) {
	for _, copyLine := range []string{
		"{kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: '/mirror/../etc'}",
		"{kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: 'mirror'}",
		"{kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: '/mirror//x'}",
		"{kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: '/mirror/%2e%2e'}",
		"{kind: S3, bucket: b, region: r, sourcePrefix: 'hdfs://primary:8020', prefix: 'a/../b'}",
		"{kind: S3, bucket: b, region: r, sourcePrefix: 'hdfs://primary:8020/w/..', prefix: 'm'}",
	} {
		if err := sinkPathConfig(t, copyLine, ""); err == nil {
			t.Errorf("accepted %s", copyLine)
		}
	}
	if err := sinkPathConfig(t, "{kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: '/mirror/'}", ""); err != nil {
		t.Errorf("a trailing slash on targetRoot is fine: %v", err)
	}
}

// RELATIVE strips only the primary's authority unless told otherwise.
func TestRelativeLocationModeDefaultsToThePrimaryAuthority(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020', hms: 'thrift://primary-hms:9083'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020'}",
		"        metadata: {kind: HMS, hms: 'thrift://dr-hms:9083', locationMode: RELATIVE}",
	}, "\n"))
	config, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	strip := config.Artio.DR.Sinks[0].Metadata.StripAuthorities
	if len(strip) != 1 || strip[0] != "primary:8020" {
		t.Fatalf("stripAuthorities = %q, want [primary:8020]", strip)
	}
}
