package daemonconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadDecodesDaemonConfig(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary:",
		"      namenode: hdfs://primary:8020",
		"      hms: thrift://hms:9083",
		"      nameservice: primary-ns",
		"    sinks:",
		"      - name: dr",
		"        copy:",
		"          kind: HDFS",
		"          namenode: hdfs://dr:8020",
		"          targetRoot: /mirror",
		"        metadata:",
		"          kind: HMS",
		"          hms: thrift://dr-hms:9083",
		"          locationMode: RELATIVE",
		"          stripAuthorities: [primary, primary:8020]",
		"    filter:",
		"      includeGlobs: [/warehouse/**]",
		"    zk:",
		"      connect: zk1:2181,zk2:2181",
		"      namespace: /artio/dr",
		"      sessionTimeoutMs: 20000",
		"      connectionTimeoutMs: 7000",
		"    admin:",
		"      httpPort: 9090",
	}, "\n"))

	config, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	dr := config.Artio.DR
	if dr.Primary.NameNode != "hdfs://primary:8020" || dr.Primary.HMS != "thrift://hms:9083" {
		t.Fatalf("unexpected primary config: %#v", dr.Primary)
	}
	if dr.ZK.SessionTimeout != 20*time.Second || dr.ZK.ConnectionTimeout != 7*time.Second {
		t.Fatalf("unexpected ZooKeeper timeouts: %#v", dr.ZK)
	}
	if dr.Admin.HTTPPort != 9090 {
		t.Fatalf("admin port = %d, want 9090", dr.Admin.HTTPPort)
	}
	if dr.EventSource.PollInterval != time.Second || dr.Sinks[0].Copy.TargetRoot != "/mirror" {
		t.Fatalf("unexpected data-plane config: %#v", dr)
	}
	if dr.EventSource.HMSBatchSize != 1000 {
		t.Fatalf("HMS batch size = %d", dr.EventSource.HMSBatchSize)
	}
	if dr.Sinks[0].Metadata.HMS != "thrift://dr-hms:9083" || dr.Sinks[0].Metadata.LocationMode != "RELATIVE" {
		t.Fatalf("unexpected metadata config: %#v", dr.Sinks[0].Metadata)
	}
}

func TestLoadRejectsMissingStateStore(t *testing.T) {
	path := writeConfig(t, "artio:\n  dr:\n    primary:\n      namenode: hdfs://primary:8020\n")

	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "artio.dr.zk.connect") {
		t.Fatalf("error = %v, want missing ZooKeeper settings", err)
	}
}

func TestLoadRejectsEncryptionWithoutKMS(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020', requireEncryption: true}",
	}, "\n"))

	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "requires kmsUrl and kmsSpn") {
		t.Fatalf("error = %v, want missing KMS settings", err)
	}
}

func TestLoadRejectsHMSMetadataWithoutTargetURI(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020', hms: 'thrift://primary-hms:9083'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020'}",
		"        metadata: {kind: HMS}",
	}, "\n"))

	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "metadata.hms is required") {
		t.Fatalf("error = %v, want missing target HMS URI", err)
	}
}

func TestLoadDefaultsHMSPrefixRewriteToClusterNameNodes(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020', hms: 'thrift://primary-hms:9083'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    eventSource: {hmsBatchSize: 2500}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020'}",
		"        metadata: {kind: HMS, hms: 'thrift://dr-hms:9083'}",
	}, "\n"))

	config, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	metadata := config.Artio.DR.Sinks[0].Metadata
	if metadata.LocationMode != "PREFIX" || metadata.SourcePrefix != "hdfs://primary:8020" || metadata.TargetPrefix != "hdfs://dr:8020" {
		t.Fatalf("metadata defaults = %#v", metadata)
	}
	if config.Artio.DR.EventSource.HMSBatchSize != 2500 {
		t.Fatalf("HMS batch size = %d", config.Artio.DR.EventSource.HMSBatchSize)
	}
}

func writeConfig(t *testing.T, payload string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "artio-dr.yaml")
	if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// ── ADLS ──────────────────────────────────────────────────────────────────

func adlsConfig(t *testing.T, copyLine string) (Config, error) {
	t.Helper()
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: cold",
		"        copy: " + copyLine,
	}, "\n"))
	return Load(path)
}

func TestLoadAcceptsADLSSink(t *testing.T) {
	config, err := adlsConfig(t, "{kind: ADLS, account: mycorp, container: artio-backup, "+
		"prefix: 'primary-prod/', tenantId: t, clientId: c, clientSecret: s}")
	if err != nil {
		t.Fatalf("ADLS sink rejected: %v", err)
	}
	copyCfg := config.Artio.DR.Sinks[0].Copy
	if !copyCfg.IsObjectStore() || !copyCfg.IsADLS() {
		t.Fatalf("ADLS not recognised as an object store: %+v", copyCfg)
	}
	// oauth is the engine's default too, so one YAML describes a target for
	// either tier.
	if copyCfg.AuthType != "oauth" {
		t.Errorf("authType defaulted to %q, want oauth", copyCfg.AuthType)
	}
	// sourcePrefix defaults to the primary NameNode, as it does for S3.
	if copyCfg.SourcePrefix != "hdfs://primary:8020" {
		t.Errorf("sourcePrefix = %q, want the primary namenode", copyCfg.SourcePrefix)
	}
	// pathStyle is an S3 concept and must not be invented for Azure.
	if copyCfg.PathStyle != nil {
		t.Errorf("pathStyle was defaulted for an ADLS sink: %v", *copyCfg.PathStyle)
	}
}

func TestLoadRejectsIncompleteADLSSinks(t *testing.T) {
	cases := []struct {
		name string
		copy string
		want string
	}{
		{
			"no account",
			"{kind: ADLS, container: c, tenantId: t, clientId: i, clientSecret: s}",
			"requires account and container",
		},
		{
			"no container",
			"{kind: ADLS, account: a, tenantId: t, clientId: i, clientSecret: s}",
			"requires account and container",
		},
		{
			"oauth missing the secret",
			"{kind: ADLS, account: a, container: c, tenantId: t, clientId: i}",
			"requires tenantId, clientId and clientSecret",
		},
		{
			"sharedKey without a key",
			"{kind: ADLS, account: a, container: c, authType: sharedKey}",
			"requires accountKey",
		},
		{
			"sas without a token",
			"{kind: ADLS, account: a, container: c, authType: sas}",
			"requires sasToken",
		},
		{
			"unknown auth type",
			"{kind: ADLS, account: a, container: c, authType: kerberos}",
			"authType must be oauth, sharedKey or sas",
		},
		{
			"WORM without a journal prefix",
			"{kind: ADLS, account: a, container: c, authType: sharedKey, accountKey: k, writeMode: WORM}",
			"requires wormJournalPrefix",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := adlsConfig(t, tc.copy)
			if err == nil {
				t.Fatalf("expected %s to be rejected", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// An ADLS sink must not be asked for a bucket — that check belongs to the
// S3-family kinds only.
func TestLoadDoesNotRequireBucketForADLS(t *testing.T) {
	_, err := adlsConfig(t,
		"{kind: ADLS, account: a, container: c, authType: sharedKey, accountKey: a2V5}")
	if err != nil {
		t.Fatalf("ADLS sink without a bucket was rejected: %v", err)
	}
}

func TestLoadRejectsUnknownCopyKind(t *testing.T) {
	_, err := adlsConfig(t, "{kind: SWIFT, bucket: b}")
	if err == nil || !strings.Contains(err.Error(), "HDFS, S3, S3COMPAT, GCS or ADLS") {
		t.Fatalf("error = %v, want the list of supported kinds", err)
	}
}

// ── GCS ───────────────────────────────────────────────────────────────────

func gcsConfig(t *testing.T, copyLine string) (Config, error) {
	t.Helper()
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: cold",
		"        copy: " + copyLine,
	}, "\n"))
	return Load(path)
}

// The credential decides the API, mirroring Google's own application-default
// chain — so a configuration written before the native client existed keeps
// working, unedited, on the S3 interoperability path.
func TestGCSAuthModeFollowsTheCredential(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")

	cases := []struct {
		name     string
		copy     string
		wantMode string
		wantS3   bool
	}{
		{
			"HMAC keys keep the S3 path",
			"{kind: GCS, bucket: b, accessKeyId: k, secretAccessKey: s}",
			"hmac", true,
		},
		{
			"a service account key selects the native API",
			"{kind: GCS, bucket: b, serviceAccountKey: /run/secrets/gcs.json}",
			"serviceaccount", false,
		},
		{
			"no credential at all means workload identity",
			"{kind: GCS, bucket: b}",
			"metadata", false,
		},
		{
			"an explicit authType wins over the credential",
			"{kind: GCS, bucket: b, authType: metadata, accessKeyId: k, secretAccessKey: s}",
			"metadata", false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config, err := gcsConfig(t, tc.copy)
			if err != nil {
				t.Fatalf("rejected: %v", err)
			}
			copyCfg := config.Artio.DR.Sinks[0].Copy
			if got := copyCfg.GCSAuthMode(); got != tc.wantMode {
				t.Errorf("auth mode = %q, want %q", got, tc.wantMode)
			}
			if got := copyCfg.UsesS3Client(); got != tc.wantS3 {
				t.Errorf("UsesS3Client = %v, want %v", got, tc.wantS3)
			}
			// pathStyle is an S3 concept; it must not be invented for a sink
			// that will not go through the S3 client.
			if !tc.wantS3 && copyCfg.PathStyle != nil {
				t.Errorf("pathStyle was defaulted for a native GCS sink")
			}
			if tc.wantS3 && copyCfg.PathStyle == nil {
				t.Errorf("pathStyle was not defaulted for an S3-client sink")
			}
		})
	}
}

func TestGCSServiceAccountKeyMayComeFromTheEnvironment(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/run/secrets/gcs.json")
	config, err := gcsConfig(t, "{kind: GCS, bucket: b}")
	if err != nil {
		t.Fatalf("rejected: %v", err)
	}
	if got := config.Artio.DR.Sinks[0].Copy.GCSAuthMode(); got != "serviceaccount" {
		t.Fatalf("auth mode = %q, want serviceaccount — GOOGLE_APPLICATION_CREDENTIALS "+
			"is the variable every Google tool honours", got)
	}
}

func TestLoadRejectsIncompleteGCSSinks(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	cases := []struct {
		name string
		copy string
		want string
	}{
		{"no bucket", "{kind: GCS, accessKeyId: k, secretAccessKey: s}", "requires a bucket"},
		{"hmac without a secret", "{kind: GCS, bucket: b, authType: hmac, accessKeyId: k}",
			"requires accessKeyId and secretAccessKey"},
		{"serviceAccount without a key", "{kind: GCS, bucket: b, authType: serviceAccount}",
			"requires serviceAccountKey"},
		{"unknown auth type", "{kind: GCS, bucket: b, authType: kerberos}",
			"authType must be serviceAccount, metadata or hmac"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := gcsConfig(t, tc.copy); err == nil {
				t.Fatalf("expected %s to be rejected", tc.name)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// atomicRename must be explicit. It changes which API a rename goes through, so
// it should never arrive by default.
func TestAtomicRenameIsOffUnlessAsked(t *testing.T) {
	config, err := adlsConfig(t, "{kind: ADLS, account: a, container: c, "+
		"authType: sharedKey, accountKey: a2V5}")
	if err != nil {
		t.Fatal(err)
	}
	if config.Artio.DR.Sinks[0].Copy.AtomicRename {
		t.Fatal("atomicRename defaulted to true")
	}

	config, err = adlsConfig(t, "{kind: ADLS, account: a, container: c, "+
		"authType: sharedKey, accountKey: a2V5, atomicRename: true}")
	if err != nil {
		t.Fatal(err)
	}
	if !config.Artio.DR.Sinks[0].Copy.AtomicRename {
		t.Fatal("atomicRename: true was not decoded")
	}
}

// ── copy workers, metadata gate, HMS SPN, ZK digest auth ─────────────────

var minimalDrYAML = strings.Join([]string{
	"artio:",
	"  dr:",
	"    primary: {namenode: 'hdfs://primary:8020'}",
	"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
	"    sinks:",
	"      - name: dr",
	"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: /mirror}",
}, "\n")

func TestDefaultsForConcurrencyAndMetadataGate(t *testing.T) {
	config, err := Load(writeConfig(t, minimalDrYAML))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	event := config.Artio.DR.EventSource
	if event.CopyWorkers != defaultCopyWorkers {
		t.Fatalf("copyWorkers = %d, want %d", event.CopyWorkers, defaultCopyWorkers)
	}
	if want := 3 * event.PollInterval; event.MetadataGate != want {
		t.Fatalf("metadataGate = %v, want %v (3 poll intervals)", event.MetadataGate, want)
	}
}

func TestMetadataGateCanBeOverriddenOrDisabled(t *testing.T) {
	payload := strings.Replace(minimalDrYAML,
		"primary:", "eventSource: {pollIntervalMs: 1000, metadataGateMs: 45000}\n    primary:", 1)
	config, err := Load(writeConfig(t, payload))
	if err != nil {
		t.Fatalf("load override: %v", err)
	}
	if got := config.Artio.DR.EventSource.MetadataGate; got != 45*time.Second {
		t.Fatalf("metadataGate = %v, want 45s", got)
	}

	disabled := strings.Replace(minimalDrYAML,
		"primary:", "eventSource: {pollIntervalMs: 1000, metadataGateMs: -1}\n    primary:", 1)
	config, err = Load(writeConfig(t, disabled))
	if err != nil {
		t.Fatalf("load disabled: %v", err)
	}
	if got := config.Artio.DR.EventSource.MetadataGate; got != -1 {
		t.Fatalf("metadataGate = %v, want -1 (disabled)", got)
	}
}

func TestHMSSPNDerivesFromEndpointAndRealm(t *testing.T) {
	payload := strings.Replace(minimalDrYAML,
		"primary: {namenode: 'hdfs://primary:8020'}",
		"primary: {namenode: 'hdfs://primary:8020', hms: 'thrift://metastore.site:9083'}\n"+
			"    kerberos: {principal: 'artio@PROD.REALM', keytab: /etc/artio.keytab}",
		1)
	config, err := Load(writeConfig(t, payload))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	spn := config.Artio.DR.Primary.HMSSPN
	if want := "hive/metastore.site@PROD.REALM"; spn != want {
		t.Fatalf("hmsSpn = %q, want %q", spn, want)
	}
}

func TestDigestAuthIsAcceptedAndValidated(t *testing.T) {
	payload := strings.Replace(minimalDrYAML,
		"zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"zk: {connect: 'zk:2181', namespace: '/artio/dr', digestAuth: 'artio:s3cret'}",
		1)
	config, err := Load(writeConfig(t, payload))
	if err != nil {
		t.Fatalf("load with digestAuth: %v", err)
	}
	if config.Artio.DR.ZK.DigestAuth != "artio:s3cret" {
		t.Fatal("digestAuth was not carried through")
	}

	broken := strings.Replace(minimalDrYAML,
		"zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"zk: {connect: 'zk:2181', namespace: '/artio/dr', digestAuth: 'no-separator'}",
		1)
	if _, err := Load(writeConfig(t, broken)); err == nil ||
		!strings.Contains(err.Error(), "user:password") {
		t.Fatalf("expected digestAuth validation error, got %v", err)
	}
}

// Naming the DR zone's key without requiring a zone leaves the plaintext hole
// open: with no zone at all there is no key to compare, and the write lands
// unencrypted having passed every check.
func TestLoadRejectsExpectedEZKeyWithoutRequireEncryption(t *testing.T) {
	sinkCopy := func(extra string) string {
		return strings.Join([]string{
			"artio:",
			"  dr:",
			"    primary: {namenode: 'hdfs://primary:8020'}",
			"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
			"    kerberos: {principal: 'artio/dr@EXAMPLE.COM', keytab: '/etc/artio.keytab'}",
			"    sinks:",
			"      - name: dr",
			"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020', " +
				"kmsUrl: 'https://dr-kms:16000/kms', kmsSpn: 'HTTP/dr-kms', " + extra + "}",
		}, "\n")
	}

	_, err := Load(writeConfig(t, sinkCopy("expectedEzKey: dr-key")))
	if err == nil || !strings.Contains(err.Error(), "requireEncryption") {
		t.Fatalf("error = %v, want expectedEzKey to demand requireEncryption", err)
	}

	if _, err := Load(writeConfig(t,
		sinkCopy("expectedEzKey: dr-key, requireEncryption: true"))); err != nil {
		t.Fatalf("the paired form should load: %v", err)
	}
}

// The encryption-zone guard is on unless a sink opts out, and a config that
// spells out requireEncryption: false, as every pre-guard example did, still
// loads unchanged.
func TestPlaintextCopyIsRefusedUnlessASinkOptsOut(t *testing.T) {
	sinkCopy := func(extra string) string {
		return strings.Join([]string{
			"artio:",
			"  dr:",
			"    primary: {namenode: 'hdfs://primary:8020'}",
			"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
			"    kerberos: {principal: 'artio/dr@EXAMPLE.COM', keytab: '/etc/artio.keytab'}",
			"    sinks:",
			"      - name: dr",
			"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020', " +
				"kmsUrl: 'https://dr-kms:16000/kms', kmsSpn: 'HTTP/dr-kms'" + extra + "}",
		}, "\n")
	}
	config, err := Load(writeConfig(t, sinkCopy("")))
	if err != nil {
		t.Fatal(err)
	}
	if config.Artio.DR.Sinks[0].Copy.AllowPlaintextCopy {
		t.Fatal("allowPlaintextCopy defaulted on")
	}
	config, err = Load(writeConfig(t, sinkCopy(", requireEncryption: false")))
	if err != nil {
		t.Fatalf("an explicit requireEncryption: false must keep loading: %v", err)
	}
	if config.Artio.DR.Sinks[0].Copy.AllowPlaintextCopy {
		t.Fatal("requireEncryption: false must not opt out of the guard")
	}
	config, err = Load(writeConfig(t, sinkCopy(", allowPlaintextCopy: true")))
	if err != nil || !config.Artio.DR.Sinks[0].Copy.AllowPlaintextCopy {
		t.Fatalf("the opt-out did not load: %v", err)
	}
	if _, err := Load(writeConfig(t, sinkCopy(", allowPlaintextCopy: true, requireEncryption: true"))); err == nil ||
		!strings.Contains(err.Error(), "allowPlaintextCopy") {
		t.Fatalf("error = %v, want the contradiction named", err)
	}
}

// The delay window is what stops a ._COPYING_ staging file crossing the link,
// so it has to survive the YAML round trip.
func TestLoadReadsTheDelayWindow(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    eventSource: {delayWindowMs: 300000}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020'}",
	}, "\n"))

	config, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := config.Artio.DR.EventSource.DelayWindow; got != 5*time.Minute {
		t.Fatalf("delay window = %s, want 5m", got)
	}
}

// Absent means apply as read, which is what the daemon did before the buffer.
func TestDelayWindowDefaultsToNone(t *testing.T) {
	path := writeConfig(t, strings.Join([]string{
		"artio:",
		"  dr:",
		"    primary: {namenode: 'hdfs://primary:8020'}",
		"    zk: {connect: 'zk:2181', namespace: '/artio/dr'}",
		"    sinks:",
		"      - name: dr",
		"        copy: {kind: HDFS, namenode: 'hdfs://dr:8020'}",
	}, "\n"))
	config, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := config.Artio.DR.EventSource.DelayWindow; got != 0 {
		t.Fatalf("delay window = %s, want none", got)
	}
}

func TestVerifyDefaultsByKindAndIsValidated(t *testing.T) {
	const s3 = "{kind: S3, bucket: b, accessKeyId: a, secretAccessKey: s"
	const hdfs = "{kind: HDFS, namenode: 'hdfs://dr:8020', targetRoot: /dr"
	accepted := map[string]string{
		s3 + "}":                   "checksum",
		s3 + ", verify: sha256}":   "sha256",
		s3 + ", verify: NONE}":     "none",
		hdfs + "}":                 "length",
		hdfs + ", verify: sha256}": "sha256",
		hdfs + ", verify: length}": "length",
		s3 + ", verify: checksum}": "checksum",
	}
	for line, want := range accepted {
		config, err := adlsConfig(t, line)
		if err != nil {
			t.Fatalf("%s rejected: %v", line, err)
		}
		if got := config.Artio.DR.Sinks[0].Copy.VerifyMode(); got != want {
			t.Errorf("%s: verify mode %q, want %q", line, got, want)
		}
	}
	rejected := map[string]string{
		hdfs + ", verify: checksum}": "HDFS block checksums",
		s3 + ", verify: length}":     "checksum, sha256 or none",
		s3 + ", verify: md5}":        "checksum, sha256 or none",
	}
	for line, want := range rejected {
		_, err := adlsConfig(t, line)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: want an error mentioning %q, got %v", line, want, err)
		}
	}
}

// ── recovery readiness ────────────────────────────────────────────────────

func readinessConfig(t *testing.T, readiness ...string) (Config, error) {
	t.Helper()
	lines := []string{
		"artio:",
		"  dr:",
		"    primary:",
		"      namenode: hdfs://primary:8020",
		"      hms: thrift://hms:9083",
		"    sinks:",
		"      - name: dr",
		"        copy:",
		"          kind: HDFS",
		"          namenode: hdfs://dr:8020",
		"        metadata:",
		"          kind: HMS",
		"          hms: thrift://dr-hms:9083",
		"    zk:",
		"      connect: zk1:2181",
		"      namespace: /artio/dr",
		"    readiness:",
	}
	return Load(writeConfig(t, strings.Join(append(lines, readiness...), "\n")))
}

func TestLoadDecodesReadinessDatasets(t *testing.T) {
	config, err := readinessConfig(t,
		"      maxMetadataLagMs: 30000",
		"      reconcileIntervalMs: 3600000",
		"      datasets:",
		"        - name: ledger",
		"          database: Finance",
		"          tables: [entries, acct_*]",
		"          critical: true",
		"          require:",
		"            reconciliation: true",
		"            reconciliationMaxAgeMs: 86400000",
		"            authorizationAttestation: true",
		"            toleratedEventTypes: [update_table_column_stat]",
	)
	if err != nil {
		t.Fatal(err)
	}
	readiness := config.Artio.DR.Readiness
	dataset := readiness.Datasets[0]
	if readiness.MaxMetadataLag != 30*time.Second || readiness.ReconcileInterval != time.Hour ||
		dataset.Database != "finance" || !dataset.Critical || !dataset.Require.Reconciliation ||
		dataset.Require.ReconciliationMaxAgeMS != 86400000 || dataset.Require.ToleratedEventTypes[0] != "UPDATE_TABLE_COLUMN_STAT" {
		t.Fatalf("readiness = %+v", readiness)
	}
	defaults, err := readinessConfig(t, "      datasets: []")
	if err != nil || defaults.Artio.DR.Readiness.MaxMetadataLag != time.Minute || defaults.Artio.DR.Readiness.ReconcileInterval != 0 {
		t.Fatalf("defaults = %+v, %v", defaults.Artio.DR.Readiness, err)
	}
}

func TestLoadRejectsInvalidReadinessDatasets(t *testing.T) {
	for want, lines := range map[string][]string{
		"name must be letters": {"      datasets:", "        - name: 'a b'", "          database: d"},
		"declared twice": {"      datasets:", "        - name: a", "          database: d",
			"        - name: a", "          database: e"},
		"database is required": {"      datasets:", "        - name: a"},
		"not a valid glob":     {"      datasets:", "        - name: a", "          database: d", "          tables: ['[']"},
		"requires reconciliation: true": {"      datasets:", "        - name: a", "          database: d",
			"          require:", "            reconciliationMaxAgeMs: 10"},
		"maxMetadataLagMs must not be negative": {"      maxMetadataLagMs: -1"},
	} {
		if _, err := readinessConfig(t, lines...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want error containing %q, got %v", want, err)
		}
	}
	noHMS := writeConfig(t, strings.Join([]string{
		"artio:", "  dr:", "    primary:", "      namenode: hdfs://primary:8020",
		"    sinks:", "      - name: dr", "        copy:", "          kind: HDFS", "          namenode: hdfs://dr:8020",
		"    zk:", "      connect: zk1:2181", "      namespace: /artio/dr",
		"    readiness:", "      datasets:", "        - name: a", "          database: d",
	}, "\n"))
	if _, err := Load(noHMS); err == nil || !strings.Contains(err.Error(), "needs a sink with metadata.kind HMS") {
		t.Fatalf("datasets without a metadata sink: %v", err)
	}
}
