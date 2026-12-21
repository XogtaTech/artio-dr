package daemonconfig

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/artio-drd/internal/safepath"
	"gopkg.in/yaml.v3"
)

const (
	defaultAdminPort      = 8080
	defaultSessionTimeout = 15 * time.Second
	defaultConnectTimeout = 10 * time.Second
	defaultCopyWorkers    = 8
)

type Config struct {
	Artio struct {
		DR DRConfig `yaml:"dr"`
	} `yaml:"artio"`
}

type DRConfig struct {
	Primary     PrimaryConfig     `yaml:"primary"`
	EventSource EventSourceConfig `yaml:"eventSource"`
	Sinks       []SinkConfig      `yaml:"sinks"`
	Kerberos    KerberosConfig    `yaml:"kerberos"`
	Filter      FilterConfig      `yaml:"filter"`
	ZK          ZKConfig          `yaml:"zk"`
	Admin       AdminConfig       `yaml:"admin"`
	Readiness   ReadinessConfig   `yaml:"readiness"`
}

// ReadinessConfig declares the datasets whose recovery readiness the daemon
// reports, and what each needs before DR can serve it. A caught-up stream is
// necessary for promotion, not sufficient: these are the rest.
type ReadinessConfig struct {
	// MaxMetadataLagMS is the metadata lag beyond which the stream no longer
	// counts as caught up. Zero defaults to 60 seconds.
	MaxMetadataLagMS int           `yaml:"maxMetadataLagMs"`
	MaxMetadataLag   time.Duration `yaml:"-"`
	// ReconcileIntervalMS, when positive, has the active daemon reconcile
	// every declared dataset on this interval and record the result. Zero
	// leaves reconciliation to `artio-drd readiness reconcile`.
	ReconcileIntervalMS int             `yaml:"reconcileIntervalMs"`
	ReconcileInterval   time.Duration   `yaml:"-"`
	Datasets            []DatasetConfig `yaml:"datasets"`
}

// DatasetConfig is one declared dataset.
type DatasetConfig struct {
	// Name identifies the dataset on the command line and in metrics:
	// letters, digits, '.', '_' and '-'.
	Name     string `yaml:"name"`
	Database string `yaml:"database"`
	// Tables are globs on table names; empty means the whole database.
	Tables []string `yaml:"tables"`
	// Every declared dataset gates `artio-drd readiness check` and the
	// overall verdict on /admin/readiness; there is no non-critical dataset.
	Require DatasetRequirements `yaml:"require"`
}

// DatasetRequirements are a dataset's recovery requirements. Skipped and
// excluded metastore changes always block; these add to that.
type DatasetRequirements struct {
	// Reconciliation requires a passing reconciliation of DR against the
	// primary, no older than ReconciliationMaxAgeMS when that is set.
	Reconciliation         bool  `yaml:"reconciliation"`
	ReconciliationMaxAgeMS int64 `yaml:"reconciliationMaxAgeMs"`
	// AuthorizationAttestation requires an operator's attestation that the
	// dataset's Ranger (or Sentry) policies are restored on the DR site, no
	// older than AuthorizationMaxAgeMS when that is set.
	AuthorizationAttestation bool  `yaml:"authorizationAttestation"`
	AuthorizationMaxAgeMS    int64 `yaml:"authorizationMaxAgeMs"`
	// ToleratedEventTypes are metastore event types whose skips this dataset
	// accepts (UPDATE_TABLE_COLUMN_STAT, say). Reported, never blocking.
	ToleratedEventTypes []string `yaml:"toleratedEventTypes"`
}

type PrimaryConfig struct {
	NameNode string `yaml:"namenode"`
	HMS      string `yaml:"hms"`
	// HMSSPN is the metastore's Kerberos service principal, used only when
	// kerberos credentials are configured. Defaults to hive/<host>@<realm>
	// derived from primary.hms and the daemon principal.
	HMSSPN      string `yaml:"hmsSpn"`
	NameService string `yaml:"nameservice"`
	KMSURL      string `yaml:"kmsUrl"`
	KMSSPN      string `yaml:"kmsSpn"`
}

type EventSourceConfig struct {
	PollIntervalMS int           `yaml:"pollIntervalMs"`
	PollInterval   time.Duration `yaml:"-"`
	HMSBatchSize   int           `yaml:"hmsBatchSize"`

	// CopyWorkers is how many file operations of one HDFS batch run at once.
	// Operations on the same path stay strictly ordered; SUBTREE_SYNC is a
	// barrier. Zero means the default of 8; one restores serial application.
	CopyWorkers int `yaml:"copyWorkers"`

	// MetadataGateMS bounds how stale the data plane may be before HMS replay
	// pauses (metadata-after-data ordering). Zero defaults to three poll
	// intervals; a negative value disables the gate entirely.
	MetadataGateMS int           `yaml:"metadataGateMs"`
	MetadataGate   time.Duration `yaml:"-"`

	// DelayWindowMS holds each operation for a window before it is applied,
	// matching the Java engine's delay.windowMs. The window lets a file settle
	// so it crosses once in its final state, groups a burst into one dispatch,
	// and drops work superseded inside it — most importantly the `._COPYING_`
	// staging files every put and DistCp writes, whose bytes would otherwise
	// cross to a path that never exists on DR.
	//
	// Zero applies each batch as it is read, which is what this daemon did
	// before the buffer existed.
	DelayWindowMS int           `yaml:"delayWindowMs"`
	DelayWindow   time.Duration `yaml:"-"`
}

type SinkConfig struct {
	Name string `yaml:"name"`
	// Filter selects which paths reach this sink. Omitted, the sink takes
	// everything the cluster-wide filter admits.
	//
	// This is what lets one tree go to Azure and another to GCS while both
	// also go to the DR cluster: three sinks, two of them narrowed, one left
	// open. Sinks may overlap freely.
	Filter   FilterConfig       `yaml:"filter"`
	Copy     HDFSCopyConfig     `yaml:"copy"`
	Metadata MetadataSinkConfig `yaml:"metadata"`
}

// HasFilter reports whether this sink narrows what it takes.
func (sink SinkConfig) HasFilter() bool {
	return len(sink.Filter.IncludeGlobs) > 0 || len(sink.Filter.ExcludeGlobs) > 0
}

// CopyConfig is discriminated by Kind. HDFS uses the namenode/KMS fields; the
// object-store kinds use the bucket fields. Keeping one struct matches the
// engine's flat per-sink option bag and keeps the YAML shape identical across
// both tiers.
type HDFSCopyConfig struct {
	// Kind is HDFS, S3, S3COMPAT, GCS or ADLS. S3 and S3COMPAT share one
	// client; GCS can use it too, over the HMAC interoperability endpoint, or
	// its own native JSON-API client; ADLS Gen2 has its own. All of them drive
	// the same sink, so the object layout is identical whichever is chosen.
	Kind       string `yaml:"kind"`
	NameNode   string `yaml:"namenode"`
	TargetRoot string `yaml:"targetRoot"`
	KMSURL     string `yaml:"kmsUrl"`
	KMSSPN     string `yaml:"kmsSpn"`
	// RequireEncryption fails every file the DR NameNode does not place in an
	// encryption zone, encrypted on the primary or not. Off by default; the
	// per-file guard below covers the encrypted-source case without it.
	RequireEncryption bool `yaml:"requireEncryption"`
	// AllowPlaintextCopy turns off the per-file encryption-zone guard. By
	// default a file that is in an encryption zone on the primary is refused
	// (that file's operation fails, with artio_dr_copy_refused_plaintext_total
	// counting it) when the file created for it on the DR cluster is not in
	// one, so a missing DR zone can no longer land data as plaintext. Set true
	// only for a DR site that is meant to hold plaintext.
	AllowPlaintextCopy bool `yaml:"allowPlaintextCopy"`
	// ExpectedEZKey is the DR zone's KMS key name. Set it to prove the target
	// zone is the intended one: requireEncryption only proves a zone exists,
	// so a DR zone rebuilt against the primary's key would otherwise pass as
	// key-disjoint. Matches the Spark sink's expectedEzKey.
	ExpectedEZKey string `yaml:"expectedEzKey"`

	// ── object-store kinds ────────────────────────────────────────────────
	Bucket   string `yaml:"bucket"`
	Prefix   string `yaml:"prefix"`
	Endpoint string `yaml:"endpoint"`
	Region   string `yaml:"region"`
	// PathStyle addresses objects as <endpoint>/<bucket>/<key>. Required by
	// MinIO and most S3-compatible stores; defaulted on for those kinds.
	PathStyle *bool `yaml:"pathStyle"`
	// SourcePrefix is stripped from HDFS paths when building object keys.
	// Defaults to primary.namenode.
	SourcePrefix string `yaml:"sourcePrefix"`

	AccessKeyID     string `yaml:"accessKeyId"`
	SecretAccessKey string `yaml:"secretAccessKey"`
	SessionToken    string `yaml:"sessionToken"`

	// ── ADLS Gen2 ─────────────────────────────────────────────────────────
	// Option names match the engine's Azure sink so one YAML shape describes a
	// target for either tier.
	Account   string `yaml:"account"`
	Container string `yaml:"container"`
	// AuthType is oauth (default), sharedKey or sas.
	AuthType   string `yaml:"authType"`
	AccountKey string `yaml:"accountKey"`
	SASToken   string `yaml:"sasToken"`

	TenantID     string `yaml:"tenantId"`
	ClientID     string `yaml:"clientId"`
	ClientSecret string `yaml:"clientSecret"`

	// ── GCS ───────────────────────────────────────────────────────────────
	// ProjectId is carried for parity with the engine's GCS sink; the data
	// path does not need it, since a bucket already identifies its project.
	ProjectId string `yaml:"projectId"`
	// ServiceAccountKey is a path to a service-account JSON key file, the same
	// option the engine's GCS sink takes.
	ServiceAccountKey string `yaml:"serviceAccountKey"`

	// WriteMode is OVERWRITE (default) or WORM. WORM never overwrites, renames
	// or deletes, which is what an immutability policy requires.
	WriteMode string `yaml:"writeMode"`
	// AtomicRename lets a store that supports server-side rename use it. Only
	// ADLS Gen2 on a hierarchical-namespace account does; everything else
	// ignores it and keeps copy-then-delete.
	AtomicRename bool `yaml:"atomicRename"`
	// WormJournalPrefix is required in WORM mode: deletes and renames cannot
	// touch an object, so the journal is their only record.
	WormJournalPrefix string `yaml:"wormJournalPrefix"`
	// WormJournalSpoolDir, when set, mirrors every journal entry to a local
	// fsynced file as it is recorded, so a hard kill within the flush interval
	// cannot lose the record of deletes and renames.
	WormJournalSpoolDir string `yaml:"wormJournalSpoolDir"`

	// Verify selects how a copy's content is checked once it has landed.
	//
	//	object stores  checksum (default) compares the checksum the store
	//	               reports for the stored object — S3 ETag/MD5, GCS
	//	               crc32c and md5Hash, Azure Content-MD5 — with the one
	//	               computed from the bytes sent. Free: the value is in the
	//	               write's own response.
	//	               sha256 also reads every object back and compares its
	//	               SHA-256 with the source stream's. Costs a full read.
	//	               none skips the response comparison; the store still
	//	               checks the digest sent with each request.
	//	HDFS           length (default) compares the bytes that landed with
	//	               the bytes read. sha256 also reads the target back and
	//	               compares SHA-256 of the plaintext, which works across
	//	               encryption zones with different keys. Costs a full read.
	Verify string `yaml:"verify"`
}

// VerifyMode returns the sink's verification mode, defaulted by kind.
func (c HDFSCopyConfig) VerifyMode() string {
	mode := strings.ToLower(strings.TrimSpace(c.Verify))
	if mode != "" {
		return mode
	}
	if c.IsObjectStore() {
		return "checksum"
	}
	return "length"
}

// IsObjectStore reports whether this sink targets an object store rather than
// a second HDFS cluster.
func (c HDFSCopyConfig) IsObjectStore() bool {
	switch strings.ToUpper(strings.TrimSpace(c.Kind)) {
	case "S3", "S3COMPAT", "GCS", "ADLS":
		return true
	default:
		return false
	}
}

// IsADLS reports whether this sink speaks the Azure Blob API rather than S3.
func (c HDFSCopyConfig) IsADLS() bool {
	return strings.EqualFold(strings.TrimSpace(c.Kind), "ADLS")
}

// IsGCS reports whether this sink targets Google Cloud Storage, by either API.
func (c HDFSCopyConfig) IsGCS() bool {
	return strings.EqualFold(strings.TrimSpace(c.Kind), "GCS")
}

// GCSAuthMode resolves how a GCS sink authenticates, mirroring Google's own
// application-default chain so an existing configuration keeps working without
// being edited:
//
//	explicit authType            wins outright
//	an HMAC access key           the S3 interoperability path, as before
//	a service-account key file   the native JSON API
//	otherwise                    the metadata server, i.e. workload identity
//
// Returns "hmac", "serviceaccount", "metadata" or "none".
func (c HDFSCopyConfig) GCSAuthMode() string {
	if mode := strings.ToLower(strings.TrimSpace(c.AuthType)); mode != "" {
		return mode
	}
	if c.AccessKeyID != "" {
		return "hmac"
	}
	if c.ServiceAccountKey != "" || os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") != "" {
		return "serviceaccount"
	}
	return "metadata"
}

// UsesS3Client reports whether this object-store sink is driven by the S3
// client. GCS is the only kind where that depends on credentials rather than
// on the kind alone.
func (c HDFSCopyConfig) UsesS3Client() bool {
	if !c.IsObjectStore() || c.IsADLS() {
		return false
	}
	if c.IsGCS() {
		return c.GCSAuthMode() == "hmac"
	}
	return true
}

// IsWORM reports whether the sink writes immutably.
func (c HDFSCopyConfig) IsWORM() bool {
	return strings.EqualFold(strings.TrimSpace(c.WriteMode), "WORM")
}

type MetadataSinkConfig struct {
	Kind         string `yaml:"kind"`
	HMS          string `yaml:"hms"`
	SourcePrefix string `yaml:"sourcePrefix"`
	// SourceAliases are the other prefixes the same primary answers to — an HA
	// nameservice alongside a host:port, say. The metastore stores whichever
	// spelling the writing client used, so a location under an unlisted alias
	// is copied to DR still naming the primary.
	SourceAliases    []string `yaml:"sourceAliases"`
	TargetPrefix     string   `yaml:"targetPrefix"`
	LocationMode     string   `yaml:"locationMode"`
	StripAuthorities []string `yaml:"stripAuthorities"`
}

type KerberosConfig struct {
	Principal string `yaml:"principal"`
	Keytab    string `yaml:"keytab"`
	Krb5Conf  string `yaml:"krb5Conf"`
}

type FilterConfig struct {
	IncludeGlobs []string `yaml:"includeGlobs"`
	ExcludeGlobs []string `yaml:"excludeGlobs"`
}

type ZKConfig struct {
	Connect   string `yaml:"connect"`
	Namespace string `yaml:"namespace"`
	// DigestAuth is an optional user:password credential. When set, the
	// session authenticates with ZooKeeper's digest scheme and created nodes
	// carry a digest ACL rather than world-read-all.
	DigestAuth          string        `yaml:"digestAuth"`
	SessionTimeout      time.Duration `yaml:"-"`
	ConnectionTimeout   time.Duration `yaml:"-"`
	SessionTimeoutMS    int           `yaml:"sessionTimeoutMs"`
	ConnectionTimeoutMS int           `yaml:"connectionTimeoutMs"`
}

type AdminConfig struct {
	HTTPPort int `yaml:"httpPort"`
	// BindAddress is what the admin listener binds. Empty (or the yaml
	// omitted) binds loopback: a daemon started with defaults is not
	// reachable from the network. Set it explicitly for a management
	// interface; an address other than loopback needs TLS and
	// authentication (below), or the daemon refuses to start.
	BindAddress string `yaml:"bindAddress"`
	// TokenFile holds the bearer token every admin request must present
	// (Authorization: Bearer <token>). The file must be readable by its
	// owner only. ARTIO_DR_ADMIN_TOKEN_FILE overrides it, as for the Java
	// daemon.
	TokenFile string `yaml:"tokenFile"`
	// TLS serves the admin API over https. With ClientCAFile set, every
	// client must present a certificate signed by that CA (mutual TLS).
	TLS AdminTLSConfig `yaml:"tls"`
}

// AdminTLSConfig is the admin listener's certificate and, for mutual TLS,
// the CA its clients' certificates must chain to.
type AdminTLSConfig struct {
	CertFile     string `yaml:"certFile"`
	KeyFile      string `yaml:"keyFile"`
	ClientCAFile string `yaml:"clientCaFile"`
}

// Enabled reports whether the admin listener serves https.
func (t AdminTLSConfig) Enabled() bool { return t.CertFile != "" || t.KeyFile != "" }

// AdminOnLoopback reports whether the admin listener binds loopback only.
func (a AdminConfig) AdminOnLoopback() bool { return linkpolicy.IsLoopbackHost(a.BindAddress) }

// Load reads, strictly decodes, defaults and validates the daemon config. A
// key the daemon does not know — a misspelt `readiness:` or
// `requireEncryption:`, say — is refused with the key and its line named,
// never ignored: an ignored safety setting is a setting silently off.
func Load(path string) (Config, error) {
	payload, err := os.ReadFile(path) // #nosec G304 -- the path is operator configuration (CLI argument, config file or environment), read with the daemon's own permissions
	if err != nil {
		return Config{}, fmt.Errorf("read daemon config: %w", err)
	}
	config, err := Decode(payload)
	if err != nil {
		return Config{}, err
	}
	config.applyDefaults()
	if err := config.validate(); err != nil {
		return Config{}, err
	}
	if err := config.Validate(); err != nil {
		return Config{}, err
	}
	return config, nil
}

// Decode decodes a daemon config strictly: unknown keys, and more than one
// YAML document, are errors.
func Decode(payload []byte) (Config, error) {
	var config Config
	decoder := yaml.NewDecoder(bytes.NewReader(payload))
	decoder.KnownFields(true)
	if err := decoder.Decode(&config); err != nil {
		if errors.Is(err, io.EOF) {
			return Config{}, errors.New("decode daemon config: the file is empty")
		}
		return Config{}, fmt.Errorf("decode daemon config (unknown keys are refused, not ignored): %w", err)
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return Config{}, errors.New("decode daemon config: the file holds more than one YAML document")
	}
	return config, nil
}

// validateVerify rejects a verification mode the sink's kind cannot honour.
// HDFS has no "checksum" mode on purpose: its block checksums are computed
// over ciphertext and depend on block size, so between encryption zones with
// different keys — the posture this project is built for — they differ for
// identical data.
func validateVerify(name string, copyCfg HDFSCopyConfig) error {
	mode := copyCfg.VerifyMode()
	if copyCfg.IsObjectStore() {
		switch mode {
		case "checksum", "sha256", "none":
			return nil
		}
		return fmt.Errorf("sink %s: verify must be checksum, sha256 or none for an object store, not %q", name, copyCfg.Verify)
	}
	switch mode {
	case "length", "sha256":
		return nil
	}
	return fmt.Errorf("sink %s: verify must be length or sha256 for an HDFS sink, not %q "+
		"(HDFS block checksums differ between encryption zones with different keys, so they are not offered)",
		name, copyCfg.Verify)
}

// validateGCSAuth checks that the credentials for the resolved GCS auth mode
// are present, so a half-configured sink fails at load rather than as a 401
// against a live bucket.
func validateGCSAuth(name string, copyCfg HDFSCopyConfig) error {
	switch copyCfg.GCSAuthMode() {
	case "hmac":
		if copyCfg.AccessKeyID == "" || copyCfg.SecretAccessKey == "" {
			return fmt.Errorf(
				"sink %s: GCS authType hmac requires accessKeyId and secretAccessKey", name)
		}
	case "serviceaccount":
		if copyCfg.ServiceAccountKey == "" && os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") == "" {
			return fmt.Errorf(
				"sink %s: GCS authType serviceAccount requires serviceAccountKey "+
					"(or GOOGLE_APPLICATION_CREDENTIALS)", name)
		}
	case "metadata":
		// Nothing to check: the credential lives in the metadata server, and
		// whether this workload is entitled to it is not knowable from here.
	case "none":
		// Sends no credential at all. Real GCS rejects every request, so this
		// exists only to point the harness at an emulator; it is never a
		// deployable configuration.
	default:
		return fmt.Errorf(
			"sink %s: GCS authType must be serviceAccount, metadata or hmac (got %q)",
			name, copyCfg.AuthType)
	}
	return nil
}

// validateAzureAuth checks that the credentials for the selected Azure auth
// mode are all present. Catching this here rather than on first copy matters:
// a half-configured service principal otherwise surfaces as a 401 against a
// live container, which reads like a permissions problem on the Azure side.
func validateAzureAuth(name string, copyCfg HDFSCopyConfig) error {
	switch strings.ToLower(strings.TrimSpace(copyCfg.AuthType)) {
	case "", "oauth":
		if copyCfg.TenantID == "" || copyCfg.ClientID == "" || copyCfg.ClientSecret == "" {
			return fmt.Errorf(
				"sink %s: ADLS authType oauth requires tenantId, clientId and clientSecret",
				name)
		}
	case "sharedkey":
		if copyCfg.AccountKey == "" {
			return fmt.Errorf("sink %s: ADLS authType sharedKey requires accountKey", name)
		}
	case "sas":
		if copyCfg.SASToken == "" {
			return fmt.Errorf("sink %s: ADLS authType sas requires sasToken", name)
		}
	default:
		return fmt.Errorf("sink %s: ADLS authType must be oauth, sharedKey or sas (got %q)",
			name, copyCfg.AuthType)
	}
	return nil
}

// validate rejects sink configurations that cannot work, rather than letting
// them fail later against a live bucket.
func (config *Config) validate() error {
	for _, sink := range config.Artio.DR.Sinks {
		if err := validateVerify(sink.Name, sink.Copy); err != nil {
			return err
		}
		if !sink.Copy.IsObjectStore() {
			continue
		}
		if sink.Copy.IsADLS() {
			if sink.Copy.Account == "" || sink.Copy.Container == "" {
				return fmt.Errorf("sink %s: ADLS requires account and container", sink.Name)
			}
			if err := validateAzureAuth(sink.Name, sink.Copy); err != nil {
				return err
			}
		} else if sink.Copy.Bucket == "" {
			return fmt.Errorf("sink %s: %s requires a bucket", sink.Name, sink.Copy.Kind)
		}
		if sink.Copy.IsGCS() {
			if err := validateGCSAuth(sink.Name, sink.Copy); err != nil {
				return err
			}
		}
		if sink.Copy.IsWORM() && sink.Copy.WormJournalPrefix == "" {
			return fmt.Errorf(
				"sink %s: writeMode WORM requires wormJournalPrefix — deletes and renames "+
					"cannot modify an object, so the journal is their only record",
				sink.Name)
		}
	}
	return nil
}

func (config *Config) applyDefaults() {
	dr := &config.Artio.DR
	if dr.EventSource.PollIntervalMS == 0 {
		dr.EventSource.PollIntervalMS = 1000
	}
	dr.EventSource.PollInterval = time.Duration(dr.EventSource.PollIntervalMS) * time.Millisecond
	if dr.EventSource.HMSBatchSize == 0 {
		dr.EventSource.HMSBatchSize = 1000
	}
	if dr.EventSource.CopyWorkers == 0 {
		dr.EventSource.CopyWorkers = defaultCopyWorkers
	}
	if dr.EventSource.DelayWindowMS > 0 {
		dr.EventSource.DelayWindow = time.Duration(dr.EventSource.DelayWindowMS) * time.Millisecond
	}
	switch {
	case dr.EventSource.MetadataGateMS > 0:
		dr.EventSource.MetadataGate = time.Duration(dr.EventSource.MetadataGateMS) * time.Millisecond
	case dr.EventSource.MetadataGateMS == 0:
		dr.EventSource.MetadataGate = 3 * dr.EventSource.PollInterval
	default:
		// Negative: the operator disabled the ordering gate.
		dr.EventSource.MetadataGate = -1
	}
	for index := range dr.Sinks {
		copyCfg := &dr.Sinks[index].Copy
		if copyCfg.IsObjectStore() {
			if copyCfg.SourcePrefix == "" {
				copyCfg.SourcePrefix = dr.Primary.NameNode
			}
			if copyCfg.IsADLS() {
				if strings.TrimSpace(copyCfg.AuthType) == "" {
					// Matches the engine's Azure sink, and is what enterprise
					// deployments actually use.
					copyCfg.AuthType = "oauth"
				}
			} else if copyCfg.UsesS3Client() && copyCfg.PathStyle == nil {
				// AWS proper uses virtual-host addressing; everything else in
				// this family needs path style. Only meaningful for sinks that
				// actually go through the S3 client — it is not a concept in
				// either the Azure or the native GCS API.
				pathStyle := !strings.EqualFold(strings.TrimSpace(copyCfg.Kind), "S3")
				copyCfg.PathStyle = &pathStyle
			}
		}
		metadata := &dr.Sinks[index].Metadata
		if strings.EqualFold(strings.TrimSpace(metadata.Kind), "HMS") {
			if strings.TrimSpace(metadata.LocationMode) == "" {
				metadata.LocationMode = "PREFIX"
			}
			if strings.EqualFold(metadata.LocationMode, "PREFIX") {
				if metadata.SourcePrefix == "" {
					metadata.SourcePrefix = dr.Primary.NameNode
				}
				if metadata.TargetPrefix == "" {
					metadata.TargetPrefix = dr.Sinks[index].Copy.NameNode
				}
			}
			// RELATIVE strips only the authorities it is told are the
			// primary's, compared exactly. Unset, that is the primary
			// NameNode's own authority — never "any authority".
			if strings.EqualFold(strings.TrimSpace(metadata.LocationMode), "RELATIVE") && len(metadata.StripAuthorities) == 0 {
				if _, authority, _, qualified := safepath.SplitQualified(dr.Primary.NameNode); qualified && authority != "" {
					metadata.StripAuthorities = []string{authority}
				}
			}
		}
	}
	if dr.Kerberos.Principal != "" && dr.Kerberos.Krb5Conf == "" {
		dr.Kerberos.Krb5Conf = "/etc/krb5.conf"
	}
	// Derive the metastore SPN from the endpoint and the daemon's realm when
	// Kerberos is in play and the operator did not name one. The _HOST wildcard
	// is resolved at connection time against the actual host.
	if dr.Primary.HMSSPN == "" && dr.Kerberos.Principal != "" && strings.TrimSpace(dr.Primary.HMS) != "" {
		host := hostOfEndpoint(dr.Primary.HMS)
		realm := ""
		if idx := strings.LastIndex(dr.Kerberos.Principal, "@"); idx >= 0 {
			realm = dr.Kerberos.Principal[idx+1:]
		}
		if host != "" && realm != "" {
			dr.Primary.HMSSPN = "hive/" + host + "@" + realm
		}
	}
	if dr.Admin.HTTPPort == 0 {
		dr.Admin.HTTPPort = defaultAdminPort
	}
	if dr.Admin.BindAddress == "" {
		// Loopback by default; ARTIO_DR_ADMIN_BIND overrides for a
		// management interface, as the Java daemon's admin does.
		if v := os.Getenv("ARTIO_DR_ADMIN_BIND"); v != "" {
			dr.Admin.BindAddress = v
		} else {
			dr.Admin.BindAddress = "127.0.0.1"
		}
	}
	// The token file from the environment wins over the YAML, as for the
	// Java daemon: a deployment mounts the secret and names it there.
	if v := strings.TrimSpace(os.Getenv("ARTIO_DR_ADMIN_TOKEN_FILE")); v != "" {
		dr.Admin.TokenFile = v
	}
	dr.Readiness.MaxMetadataLag = time.Minute
	if dr.Readiness.MaxMetadataLagMS > 0 {
		dr.Readiness.MaxMetadataLag = time.Duration(dr.Readiness.MaxMetadataLagMS) * time.Millisecond
	}
	if dr.Readiness.ReconcileIntervalMS > 0 {
		dr.Readiness.ReconcileInterval = time.Duration(dr.Readiness.ReconcileIntervalMS) * time.Millisecond
	}
	for index := range dr.Readiness.Datasets {
		dataset := &dr.Readiness.Datasets[index]
		dataset.Database = strings.ToLower(strings.TrimSpace(dataset.Database))
		for typeIndex, eventType := range dataset.Require.ToleratedEventTypes {
			dataset.Require.ToleratedEventTypes[typeIndex] = strings.ToUpper(strings.TrimSpace(eventType))
		}
	}
	zk := &dr.ZK
	zk.SessionTimeout = defaultSessionTimeout
	if zk.SessionTimeoutMS > 0 {
		zk.SessionTimeout = time.Duration(zk.SessionTimeoutMS) * time.Millisecond
	}
	zk.ConnectionTimeout = defaultConnectTimeout
	if zk.ConnectionTimeoutMS > 0 {
		zk.ConnectionTimeout = time.Duration(zk.ConnectionTimeoutMS) * time.Millisecond
	}
}

func (config Config) Validate() error {
	dr := config.Artio.DR
	var missing []string
	if strings.TrimSpace(dr.Primary.NameNode) == "" {
		missing = append(missing, "artio.dr.primary.namenode")
	}
	if strings.TrimSpace(dr.ZK.Connect) == "" {
		missing = append(missing, "artio.dr.zk.connect")
	}
	if strings.TrimSpace(dr.ZK.Namespace) == "" {
		missing = append(missing, "artio.dr.zk.namespace")
	}
	if len(dr.Sinks) == 0 {
		missing = append(missing, "artio.dr.sinks")
	}
	if len(missing) > 0 {
		return fmt.Errorf("daemon config requires %s", strings.Join(missing, ", "))
	}
	if dr.Admin.HTTPPort < 1 || dr.Admin.HTTPPort > 65535 {
		return errors.New("artio.dr.admin.httpPort must be between 1 and 65535")
	}
	if dr.ZK.SessionTimeout <= 0 || dr.ZK.ConnectionTimeout <= 0 {
		return errors.New("ZooKeeper timeouts must be positive")
	}
	if dr.EventSource.PollInterval <= 0 {
		return errors.New("artio.dr.eventSource.pollIntervalMs must be positive")
	}
	if dr.EventSource.HMSBatchSize < 1 || dr.EventSource.HMSBatchSize > 10000 {
		return errors.New("artio.dr.eventSource.hmsBatchSize must be between 1 and 10000")
	}
	if (dr.Kerberos.Principal == "") != (dr.Kerberos.Keytab == "") {
		return errors.New("artio.dr.kerberos principal and keytab must be configured together")
	}
	if (dr.Primary.KMSURL == "") != (dr.Primary.KMSSPN == "") {
		return errors.New("artio.dr.primary kmsUrl and kmsSpn must be configured together")
	}
	if dr.Primary.KMSURL != "" && dr.Kerberos.Principal == "" {
		return errors.New("artio.dr.primary KMS requires artio.dr.kerberos credentials")
	}
	if dr.Primary.KMSURL != "" {
		// The KMS answers with data encryption keys: https only.
		if err := linkpolicy.CheckURL("artio.dr.primary.kmsUrl", dr.Primary.KMSURL); err != nil {
			return err
		}
	}
	if err := validateAdmin(dr.Admin); err != nil {
		return err
	}
	if dr.ZK.DigestAuth != "" && !strings.Contains(dr.ZK.DigestAuth, ":") {
		return errors.New("artio.dr.zk.digestAuth must be user:password")
	}
	if dr.EventSource.CopyWorkers < 0 || dr.EventSource.CopyWorkers > 256 {
		return errors.New("artio.dr.eventSource.copyWorkers must be between 1 and 256")
	}
	if dr.EventSource.MetadataGate == -1 {
		// Disabled deliberately; nothing to check.
	} else if dr.EventSource.MetadataGate <= 0 {
		return errors.New("artio.dr.eventSource.metadataGateMs must be positive, or negative to disable")
	}
	if err := validateReadiness(dr); err != nil {
		return err
	}
	for index, sink := range dr.Sinks {
		prefix := fmt.Sprintf("artio.dr.sinks[%d]", index)
		kind := strings.ToUpper(strings.TrimSpace(sink.Copy.Kind))
		switch kind {
		case "HDFS", "S3", "S3COMPAT", "GCS", "ADLS":
		default:
			return fmt.Errorf("%s.copy.kind must be HDFS, S3, S3COMPAT, GCS or ADLS", prefix)
		}
		if err := validateSinkPaths(prefix, sink.Copy); err != nil {
			return err
		}
		if sink.Copy.IsObjectStore() {
			// Bucket and WORM-journal requirements are checked in validate().
			continue
		}
		if strings.TrimSpace(sink.Copy.NameNode) == "" {
			return fmt.Errorf("%s.copy.namenode is required", prefix)
		}
		if sink.Copy.RequireEncryption && (sink.Copy.KMSURL == "" || sink.Copy.KMSSPN == "") {
			return fmt.Errorf("%s requires kmsUrl and kmsSpn when requireEncryption is true", prefix)
		}
		// Naming the key without requiring a zone leaves the plaintext hole
		// open: with no zone at all there is no key to compare and the write
		// would succeed.
		if strings.TrimSpace(sink.Copy.ExpectedEZKey) != "" && !sink.Copy.RequireEncryption {
			return fmt.Errorf("%s expectedEzKey requires requireEncryption: true", prefix)
		}
		if sink.Copy.AllowPlaintextCopy && sink.Copy.RequireEncryption {
			return fmt.Errorf("%s allowPlaintextCopy contradicts requireEncryption: true; set one", prefix)
		}
		if sink.Copy.KMSURL != "" && dr.Kerberos.Principal == "" {
			return fmt.Errorf("%s KMS requires artio.dr.kerberos credentials", prefix)
		}
		if sink.Copy.KMSURL != "" {
			if err := linkpolicy.CheckURL(prefix+".copy.kmsUrl", sink.Copy.KMSURL); err != nil {
				return err
			}
		}
		metadataKind := strings.ToUpper(strings.TrimSpace(sink.Metadata.Kind))
		if metadataKind == "HMS" {
			if strings.TrimSpace(dr.Primary.HMS) == "" {
				return errors.New("artio.dr.primary.hms is required for HMS metadata replication")
			}
			if strings.TrimSpace(sink.Metadata.HMS) == "" {
				return fmt.Errorf("%s.metadata.hms is required when metadata.kind is HMS", prefix)
			}
			locationMode := strings.ToUpper(strings.TrimSpace(sink.Metadata.LocationMode))
			if locationMode != "PREFIX" && locationMode != "RELATIVE" {
				return fmt.Errorf("%s.metadata.locationMode must be PREFIX or RELATIVE", prefix)
			}
			if locationMode == "PREFIX" && (sink.Metadata.SourcePrefix == "" || sink.Metadata.TargetPrefix == "") {
				return fmt.Errorf("%s.metadata PREFIX mode requires sourcePrefix and targetPrefix", prefix)
			}
			if locationMode == "RELATIVE" && len(sink.Metadata.StripAuthorities) == 0 {
				return fmt.Errorf("%s.metadata RELATIVE mode requires stripAuthorities (the primary's "+
					"authorities exactly as locations spell them); none was set and artio.dr.primary.namenode "+
					"names no authority to default to", prefix)
			}
		}
	}
	return nil
}

// validateAdmin refuses an admin listener reachable from the network without
// TLS and authentication. On loopback the API is open to local processes, as
// it always was; off loopback it needs a certificate, and either a bearer
// token from a file or client certificates (mutual TLS).
// validateSinkPaths refuses a target root, key prefix or source prefix that
// is not a clean segment list. They are Artio's own settings, so a "..", an
// empty or a percent-encoded dot segment is reported at startup rather than
// cleaned into a different place than the one written.
func validateSinkPaths(prefix string, copyCfg HDFSCopyConfig) error {
	if root := strings.TrimSpace(copyCfg.TargetRoot); root != "" {
		if _, err := safepath.Segments(root, true); err != nil {
			return fmt.Errorf("%s.copy.targetRoot: %w", prefix, err)
		}
	}
	if keyPrefix := strings.Trim(copyCfg.Prefix, "/"); keyPrefix != "" {
		if _, err := safepath.Segments("/"+keyPrefix, false); err != nil {
			return fmt.Errorf("%s.copy.prefix: %w", prefix, err)
		}
	}
	if source := copyCfg.SourcePrefix; source != "" {
		rest, ok := safepath.PathPart(source)
		if !ok {
			return fmt.Errorf("%s.copy.sourcePrefix %q is not scheme://authority[/path] or an absolute path", prefix, source)
		}
		if _, err := safepath.Segments(rest, true); err != nil {
			return fmt.Errorf("%s.copy.sourcePrefix: %w", prefix, err)
		}
	}
	return nil
}

func validateAdmin(admin AdminConfig) error {
	tls := admin.TLS
	if tls.Enabled() && (tls.CertFile == "" || tls.KeyFile == "") {
		return errors.New("artio.dr.admin.tls needs both certFile and keyFile")
	}
	if tls.ClientCAFile != "" && !tls.Enabled() {
		return errors.New("artio.dr.admin.tls.clientCaFile needs certFile and keyFile: mutual TLS is TLS first")
	}
	if admin.AdminOnLoopback() {
		return nil
	}
	if !tls.Enabled() || (admin.TokenFile == "" && tls.ClientCAFile == "") {
		return fmt.Errorf("artio.dr.admin.bindAddress %q is not a loopback address, so the admin API would be "+
			"reachable from the network: set artio.dr.admin.tls.certFile and keyFile, and authenticate clients "+
			"with artio.dr.admin.tls.clientCaFile (mutual TLS) or a bearer token in artio.dr.admin.tokenFile "+
			"(or ARTIO_DR_ADMIN_TOKEN_FILE); or bind 127.0.0.1", admin.BindAddress)
	}
	return nil
}

// hostOfEndpoint extracts a hostname from "host:port", "thrift://host:port"
// or a bare host.
func hostOfEndpoint(endpoint string) string {
	value := strings.TrimSpace(endpoint)
	if idx := strings.Index(value, "://"); idx >= 0 {
		value = value[idx+3:]
	}
	value = strings.TrimSuffix(value, "/")
	if host, _, err := net.SplitHostPort(value); err == nil {
		return strings.ToLower(host)
	}
	return strings.ToLower(value)
}

// validateReadiness checks the declared datasets. Readiness reads the metadata
// stream's record and the DR metastore, so declaring a dataset without an HMS
// metadata sink would report on nothing.
func validateReadiness(dr DRConfig) error {
	readiness := dr.Readiness
	if readiness.MaxMetadataLagMS < 0 {
		return errors.New("artio.dr.readiness.maxMetadataLagMs must not be negative")
	}
	if readiness.ReconcileIntervalMS < 0 {
		return errors.New("artio.dr.readiness.reconcileIntervalMs must not be negative")
	}
	if len(readiness.Datasets) == 0 {
		return nil
	}
	hasHMS := false
	for _, sink := range dr.Sinks {
		if strings.EqualFold(strings.TrimSpace(sink.Metadata.Kind), "HMS") && strings.TrimSpace(sink.Metadata.HMS) != "" {
			hasHMS = true
		}
	}
	if !hasHMS {
		return errors.New("artio.dr.readiness.datasets needs a sink with metadata.kind HMS: " +
			"readiness is judged from the metadata stream and the DR metastore")
	}
	seen := map[string]bool{}
	for index, dataset := range readiness.Datasets {
		prefix := fmt.Sprintf("artio.dr.readiness.datasets[%d]", index)
		if !validDatasetName(dataset.Name) {
			return fmt.Errorf("%s.name must be letters, digits, '.', '_' or '-' (got %q)", prefix, dataset.Name)
		}
		if seen[dataset.Name] {
			return fmt.Errorf("%s.name %q is declared twice", prefix, dataset.Name)
		}
		seen[dataset.Name] = true
		if dataset.Database == "" {
			return fmt.Errorf("%s.database is required", prefix)
		}
		for _, glob := range dataset.Tables {
			if strings.TrimSpace(glob) == "" {
				return fmt.Errorf("%s.tables has an empty entry", prefix)
			}
			if _, err := path.Match(glob, ""); err != nil {
				return fmt.Errorf("%s.tables entry %q is not a valid glob: %v", prefix, glob, err)
			}
		}
		if dataset.Require.ReconciliationMaxAgeMS < 0 || dataset.Require.AuthorizationMaxAgeMS < 0 {
			return fmt.Errorf("%s.require max ages must not be negative", prefix)
		}
		if dataset.Require.ReconciliationMaxAgeMS > 0 && !dataset.Require.Reconciliation {
			return fmt.Errorf("%s.require.reconciliationMaxAgeMs requires reconciliation: true", prefix)
		}
		if dataset.Require.AuthorizationMaxAgeMS > 0 && !dataset.Require.AuthorizationAttestation {
			return fmt.Errorf("%s.require.authorizationMaxAgeMs requires authorizationAttestation: true", prefix)
		}
		for _, eventType := range dataset.Require.ToleratedEventTypes {
			if eventType == "" {
				return fmt.Errorf("%s.require.toleratedEventTypes has an empty entry", prefix)
			}
		}
	}
	return nil
}

func validDatasetName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}
