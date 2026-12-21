package daemonconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
)

func baseConfig(lines ...string) string {
	return strings.Join(append([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020', hms: 'thrift://hms:9083'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020'}",
		"        metadata: {kind: HMS, hms: 'thrift://dr-hms:9083', locationMode: RELATIVE}",
	}, lines...), "\n")
}

// A misspelt safety key used to be dropped: the daemon started with the
// setting silently off. Now the key is named and the config refused.
func TestUnknownKeysAreRefusedAndNamed(t *testing.T) {
	for _, c := range []struct {
		name, yaml, key string
	}{
		{"misspelt readiness section", baseConfig(
			"    readines:",
			"      datasets: [{name: ledger, database: finance}]"), "readines"},
		{"misspelt requireEncryption", strings.Replace(baseConfig(),
			"namenode: 'hdfs://dr:8020'}", "namenode: 'hdfs://dr:8020', requireEncrytion: true}", 1), "requireEncrytion"},
		{"unknown dataset requirement", baseConfig(
			"    readiness:",
			"      datasets: [{name: ledger, database: finance, require: {reconcilation: true}}]"),
			"reconcilation"},
		// Every dataset gates the verdict (pentest E-5): a dataset marked
		// non-critical used to leave the gate READY while it was blocked.
		{"retired critical flag", baseConfig(
			"    readiness:",
			"      datasets: [{name: ledger, database: finance, critical: false}]"), "critical"},
		{"unknown top-level key", baseConfig() + "\nartio_dr: {}", "artio_dr"},
	} {
		_, err := Load(writeConfig(t, c.yaml))
		if err == nil || !strings.Contains(err.Error(), c.key) {
			t.Errorf("%s: err = %v, want the key %q named", c.name, err, c.key)
		}
	}
	if _, err := Load(writeConfig(t, baseConfig()+"\n---\nartio: {}")); err == nil {
		t.Error("a second YAML document must be refused")
	}
	if _, err := Load(writeConfig(t, "")); err == nil {
		t.Error("an empty file must be refused")
	}
}

// Every Go daemon config shipped in the repository (artio-drd*.yaml under
// docker/ and artio-dr-deploy/config/) loads strictly, defaults and
// validation included, so the examples an operator copies are the ones the
// daemon accepts. The Java engine's artio-dr*.yaml files are loaded by
// DaemonConfig's ShippedConfigsTest.
func TestShippedDaemonConfigsLoadStrictly(t *testing.T) {
	repo := filepath.Join("..", "..", "..")
	var paths []string
	for _, dir := range []string{"docker", filepath.Join("artio-dr-deploy", "config")} {
		err := filepath.WalkDir(filepath.Join(repo, dir), func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name := entry.Name()
			if !entry.IsDir() && strings.HasPrefix(name, "artio-drd") &&
				(strings.HasSuffix(name, ".yaml") || strings.HasSuffix(name, ".yaml.example")) {
				paths = append(paths, path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// Fail closed: a glob that matched nothing has proved nothing.
	if len(paths) < 9 {
		t.Fatalf("found %d shipped artio-drd configs, want at least 9: %v", len(paths), paths)
	}
	for _, path := range paths {
		if _, err := Load(path); err != nil {
			t.Errorf("%s: %v", path, err)
		}
	}
}

// The KMS hands out data encryption keys; plain http would send them in clear.
func TestKMSURLMustBeHTTPS(t *testing.T) {
	linkpolicy.Reset()
	t.Setenv(linkpolicy.Env, "")
	primaryKMS := func(url string) string {
		return strings.Replace(baseConfig("    kerberos: {principal: 'artio/dr@EXAMPLE.COM', keytab: '/etc/artio.keytab'}"),
			"hms: 'thrift://hms:9083'}", "hms: 'thrift://hms:9083', kmsUrl: '"+url+"', kmsSpn: 'HTTP/kms'}", 1)
	}
	sinkKMS := func(url string) string {
		return strings.Replace(baseConfig("    kerberos: {principal: 'artio/dr@EXAMPLE.COM', keytab: '/etc/artio.keytab'}"),
			"namenode: 'hdfs://dr:8020'}", "namenode: 'hdfs://dr:8020', kmsUrl: '"+url+"', kmsSpn: 'HTTP/kms'}", 1)
	}
	for _, build := range []func(string) string{primaryKMS, sinkKMS} {
		if _, err := Load(writeConfig(t, build("https://kms.example:16000/kms"))); err != nil {
			t.Fatalf("https KMS refused: %v", err)
		}
		for _, url := range []string{"http://kms.example:16000/kms", "http://127.0.0.1:16000/kms"} {
			if _, err := Load(writeConfig(t, build(url))); err == nil || !strings.Contains(err.Error(), "kmsUrl must use https") {
				t.Errorf("%s: err = %v, want refused", url, err)
			}
		}
	}
	t.Setenv(linkpolicy.Env, "1")
	if _, err := Load(writeConfig(t, primaryKMS("http://127.0.0.1:16000/kms"))); err != nil {
		t.Errorf("loopback http with the development switch: %v", err)
	}
	if _, err := Load(writeConfig(t, sinkKMS("http://kms.example:16000/kms"))); err == nil {
		t.Error("the development switch must not allow a remote plain-http KMS")
	}
}

// Off loopback, the admin API needs TLS and an authenticated client.
func TestAdminOffLoopbackNeedsTLSAndAuthentication(t *testing.T) {
	t.Setenv("ARTIO_DR_ADMIN_BIND", "")
	t.Setenv("ARTIO_DR_ADMIN_TOKEN_FILE", "")
	admin := func(lines ...string) string { return baseConfig(append([]string{"    admin:"}, lines...)...) }
	for _, ok := range []string{
		admin("      httpPort: 8080"),
		admin("      bindAddress: 127.0.0.1"),
		admin("      bindAddress: localhost"),
		admin("      bindAddress: '::1'"),
		admin("      bindAddress: 0.0.0.0", "      tokenFile: /etc/artio/admin-token",
			"      tls: {certFile: /etc/artio/admin.crt, keyFile: /etc/artio/admin.key}"),
		admin("      bindAddress: 10.0.0.5",
			"      tls: {certFile: /etc/artio/admin.crt, keyFile: /etc/artio/admin.key, clientCaFile: /etc/artio/ca.crt}"),
	} {
		if _, err := Load(writeConfig(t, ok)); err != nil {
			t.Errorf("refused:\n%s\n%v", ok, err)
		}
	}
	for _, bad := range []string{
		admin("      bindAddress: 0.0.0.0"),
		admin("      bindAddress: 10.0.0.5", "      tokenFile: /etc/artio/admin-token"),
		admin("      bindAddress: 10.0.0.5",
			"      tls: {certFile: /etc/artio/admin.crt, keyFile: /etc/artio/admin.key}"),
		admin("      bindAddress: admin.example.com", "      tokenFile: /etc/artio/admin-token"),
		admin("      tls: {certFile: /etc/artio/admin.crt}"),
		admin("      tls: {clientCaFile: /etc/artio/ca.crt}"),
	} {
		if _, err := Load(writeConfig(t, bad)); err == nil {
			t.Errorf("accepted:\n%s", bad)
		}
	}
	t.Setenv("ARTIO_DR_ADMIN_BIND", "0.0.0.0")
	if _, err := Load(writeConfig(t, admin("      httpPort: 8080"))); err == nil ||
		!strings.Contains(err.Error(), "not a loopback address") {
		t.Errorf("ARTIO_DR_ADMIN_BIND off loopback without authentication: err = %v", err)
	}
}
