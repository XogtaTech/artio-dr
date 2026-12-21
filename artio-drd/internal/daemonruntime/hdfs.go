package daemonruntime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	krbconfig "github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hdfsclient"
	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
	"github.com/xogtatech/artio-dr/third_party/hdfs"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

type HDFSResources struct {
	Source   *hdfs.Client
	Targets  []*hdfs.Client
	Sinks    []replication.OperationSink
	Kerberos *krbclient.Client

	// ObjectSinks are the object-store sinks, tracked separately so their WORM
	// journals can be flushed — an unflushed journal loses the record of every
	// delete and rename in the batch.
	ObjectSinks []*replication.ObjectSink
}

// FlushJournals writes out any buffered WORM journal entries, returning the
// keys written so the caller can record where the audit trail landed.
func (resources *HDFSResources) FlushJournals(ctx context.Context) ([]string, error) {
	var written []string
	for _, sink := range resources.ObjectSinks {
		key, err := sink.FlushJournal(ctx)
		if err != nil {
			return written, err
		}
		if key != "" {
			written = append(written, key)
		}
	}
	return written, nil
}

// buildObjectStoreSink constructs an object-store sink, picking the backend
// client by kind. Everything downstream of the client — key layout, WORM
// generations, journal — is shared, so this is the only place the two clouds
// differ.
func buildObjectStoreSink(sinkConfig daemonconfig.SinkConfig, source *hdfs.Client,
	observer replication.Observer) (*replication.ObjectSink, error) {
	copyCfg := sinkConfig.Copy

	var store replication.ObjectStore
	var err error
	switch {
	case copyCfg.IsADLS():
		store, err = buildAzureClient(copyCfg)
	case copyCfg.IsGCS() && !copyCfg.UsesS3Client():
		store, err = buildGCSClient(copyCfg)
	default:
		// S3, S3COMPAT, and GCS configured with HMAC interoperability keys.
		store, err = buildS3Client(copyCfg)
	}
	if err != nil {
		return nil, err
	}

	var journalKey []byte
	if copyCfg.IsWORM() {
		if journalKey, err = wormJournalKey(sinkConfig.Name, copyCfg); err != nil {
			return nil, err
		}
	}

	spoolPath := ""
	if copyCfg.IsWORM() && strings.TrimSpace(copyCfg.WormJournalSpoolDir) != "" {
		dir := strings.TrimSpace(copyCfg.WormJournalSpoolDir)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create WORM journal spool directory %s: %w", dir, err)
		}
		spoolPath = filepath.Join(dir,
			sanitizeFilename(sinkConfig.Name)+".jsonl")
	}

	return &replication.ObjectSink{
		Store:         store,
		Name:          sinkConfig.Name,
		Observer:      observer,
		Reader:        replication.HDFSClientAdapter{Client: source},
		SourcePrefix:  copyCfg.SourcePrefix,
		Prefix:        copyCfg.Prefix,
		WORM:          copyCfg.IsWORM(),
		JournalPrefix: copyCfg.WormJournalPrefix,
		JournalKey:    journalKey,
		AtomicRename:  copyCfg.AtomicRename,
		SpoolPath:     spoolPath,
		Verify:        replication.VerifyMode(copyCfg.VerifyMode()),
	}, nil
}

// wormJournalKey reads the key that signs a WORM sink's journal: the secret
// replication.JournalKeySecret, from its _FILE (rendered from the vault) or,
// under -allow-env-secrets, the variable. A WORM sink does not start without
// it, and a key that equals one of the sink's own storage credentials is
// refused: the point of the key is that whoever holds the credentials that
// write the journal cannot also re-sign it.
func wormJournalKey(name string, copyCfg daemonconfig.HDFSCopyConfig) ([]byte, error) {
	key, err := secretenv.Get(replication.JournalKeySecret)
	if err != nil {
		return nil, fmt.Errorf("sink %s: %w", name, err)
	}
	if err := replication.ValidateJournalKey([]byte(key)); err != nil {
		return nil, fmt.Errorf("sink %s: writeMode WORM: %w", name, err)
	}
	for _, credential := range storageCredentials(copyCfg) {
		if credential != "" && credential == key {
			return nil, fmt.Errorf("sink %s: the WORM journal key %s is the same value as one of "+
				"the sink's storage credentials; it must be a separate secret, or whoever can "+
				"write the journal can also re-sign it", name, replication.JournalKeySecret)
		}
	}
	return []byte(key), nil
}

// storageCredentials are the secrets the sink's store client was built with,
// as its builder resolved them (secretenv remembers each value it read).
func storageCredentials(copyCfg daemonconfig.HDFSCopyConfig) []string {
	type source struct{ configured, name string }
	var sources []source
	switch {
	case copyCfg.IsADLS():
		sources = []source{{copyCfg.AccountKey, "AZURE_STORAGE_KEY"},
			{copyCfg.SASToken, "AZURE_STORAGE_SAS_TOKEN"}, {copyCfg.ClientSecret, "AZURE_CLIENT_SECRET"}}
	case copyCfg.IsGCS() && !copyCfg.UsesS3Client():
		return nil
	default:
		sources = []source{{copyCfg.SecretAccessKey, "AWS_SECRET_ACCESS_KEY"},
			{copyCfg.SessionToken, "AWS_SESSION_TOKEN"}}
	}
	var values []string
	for _, s := range sources {
		if v, err := orSecret(s.configured, s.name); err == nil {
			values = append(values, v)
		}
	}
	return values
}

// sanitizeFilename keeps a sink name from escaping the spool directory or
// producing a path the filesystem rejects.
func sanitizeFilename(name string) string {
	cleaned := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			return r
		default:
			return '_'
		}
	}, name)
	if cleaned == "" || cleaned == "." || cleaned == ".." {
		return "sink"
	}
	return cleaned
}

// buildAzureClient resolves ADLS credentials from config or, when absent, the
// standard Azure variables — which is how a Vault-injected secret or a
// pipeline-supplied SAS reaches the process without landing in YAML. The
// tenant and client IDs are configuration; the account key, SAS and client
// secret are credentials, read from their NAME_FILE (or, under
// -allow-env-secrets, the plain variable).
func buildAzureClient(copyCfg daemonconfig.HDFSCopyConfig) (*cloud.AzureClient, error) {
	auth := cloud.AzureAuth(strings.ToUpper(strings.TrimSpace(copyCfg.AuthType)))
	if auth == "" {
		auth = cloud.AzureAuthOAuth
	}
	accountKey, err := orSecret(copyCfg.AccountKey, "AZURE_STORAGE_KEY")
	if err != nil {
		return nil, err
	}
	sasToken, err := orSecret(copyCfg.SASToken, "AZURE_STORAGE_SAS_TOKEN")
	if err != nil {
		return nil, err
	}
	clientSecret, err := orSecret(copyCfg.ClientSecret, "AZURE_CLIENT_SECRET")
	if err != nil {
		return nil, err
	}
	return cloud.NewAzureClient(cloud.AzureConfig{
		Account:      copyCfg.Account,
		Container:    copyCfg.Container,
		Endpoint:     copyCfg.Endpoint,
		Auth:         auth,
		AccountKey:   accountKey,
		SASToken:     sasToken,
		TenantID:     orEnv(copyCfg.TenantID, "AZURE_TENANT_ID"),
		ClientID:     orEnv(copyCfg.ClientID, "AZURE_CLIENT_ID"),
		ClientSecret: clientSecret,

		SkipChecksumVerify: copyCfg.VerifyMode() == "none",
	})
}

// orSecret is orEnv for a credential: the configured value, or the secret
// read through secretenv — NAME_FILE, or NAME under -allow-env-secrets.
func orSecret(configured, name string) (string, error) {
	if configured != "" {
		return configured, nil
	}
	return secretenv.Get(name)
}

func orEnv(configured, envVar string) string {
	if configured != "" {
		return configured
	}
	return os.Getenv(envVar)
}

// buildGCSClient builds the native JSON-API client. The service-account key is
// read from the configured path or from GOOGLE_APPLICATION_CREDENTIALS, which
// is the variable every Google tool already honours — so a key mounted by a
// secret operator needs no Artio-specific configuration at all.
func buildGCSClient(copyCfg daemonconfig.HDFSCopyConfig) (*cloud.GCSClient, error) {
	config := cloud.GCSConfig{
		Bucket:             copyCfg.Bucket,
		Endpoint:           copyCfg.Endpoint,
		SkipChecksumVerify: copyCfg.VerifyMode() == "none",
	}

	switch copyCfg.GCSAuthMode() {
	case "metadata":
		config.Auth = cloud.GCSAuthMetadata
	case "none":
		config.Auth = cloud.GCSAuthNone
	default:
		keyPath := orEnv(copyCfg.ServiceAccountKey, "GOOGLE_APPLICATION_CREDENTIALS")
		key, err := os.ReadFile(keyPath) // #nosec G304 -- the path is operator configuration (CLI argument, config file or environment), read with the daemon's own permissions
		if err != nil {
			return nil, fmt.Errorf("read GCS service account key %s: %w", keyPath, err)
		}
		config.Auth = cloud.GCSAuthServiceAccount
		config.ServiceAccountJSON = key
	}
	return cloud.NewGCSClient(config)
}

// buildS3Client resolves S3 credentials from config or, when absent, the
// standard AWS variables — which is how an ambient IAM role or a
// Vault-injected secret reaches the process. The secret key and session token
// come through secretenv: AWS_SECRET_ACCESS_KEY_FILE and AWS_SESSION_TOKEN_FILE,
// or the plain variables under -allow-env-secrets.
func buildS3Client(copyCfg daemonconfig.HDFSCopyConfig) (*cloud.S3Client, error) {
	accessKey := copyCfg.AccessKeyID
	secretKey := copyCfg.SecretAccessKey
	sessionToken := copyCfg.SessionToken
	if accessKey == "" {
		accessKey = os.Getenv("AWS_ACCESS_KEY_ID")
	}
	var err error
	if secretKey, err = orSecret(secretKey, "AWS_SECRET_ACCESS_KEY"); err != nil {
		return nil, err
	}
	if sessionToken, err = orSecret(sessionToken, "AWS_SESSION_TOKEN"); err != nil {
		return nil, err
	}

	pathStyle := true
	if copyCfg.PathStyle != nil {
		pathStyle = *copyCfg.PathStyle
	}
	return cloud.NewS3Client(cloud.S3Config{
		Endpoint:        copyCfg.Endpoint,
		Region:          copyCfg.Region,
		Bucket:          copyCfg.Bucket,
		AccessKeyID:     accessKey,
		SecretAccessKey: secretKey,
		SessionToken:    sessionToken,
		PathStyle:       pathStyle,

		SkipChecksumVerify: copyCfg.VerifyMode() == "none",
	})
}

// BuildHDFS wires the source, targets and sinks. observer may be nil; it is
// what the sinks report bytes through.
func BuildHDFS(config daemonconfig.DRConfig, observer replication.Observer) (*HDFSResources, error) {
	resources := &HDFSResources{}
	var err error
	if config.Kerberos.Principal != "" {
		resources.Kerberos, err = loginKerberos(config.Kerberos)
		if err != nil {
			return nil, err
		}
	}
	cleanupOnError := func(err error) (*HDFSResources, error) {
		resources.Close()
		return nil, err
	}

	sourceDecryptor, err := buildKMS(config.Primary.KMSURL, config.Primary.KMSSPN, resources.Kerberos)
	if err != nil {
		return cleanupOnError(fmt.Errorf("configure primary KMS: %w", err))
	}
	resources.Source, err = buildClient(config.Primary.NameNode, resources.Kerberos, sourceDecryptor, false, "")
	if err != nil {
		return cleanupOnError(fmt.Errorf("configure primary HDFS: %w", err))
	}

	for _, sinkConfig := range config.Sinks {
		if sinkConfig.Copy.IsObjectStore() {
			sink, err := buildObjectStoreSink(sinkConfig, resources.Source, observer)
			if err != nil {
				return cleanupOnError(fmt.Errorf("configure sink %s: %w", sinkConfig.Name, err))
			}
			resources.Sinks = append(resources.Sinks, sink)
			resources.ObjectSinks = append(resources.ObjectSinks, sink)
			continue
		}
		decryptor, err := buildKMS(sinkConfig.Copy.KMSURL, sinkConfig.Copy.KMSSPN, resources.Kerberos)
		if err != nil {
			return cleanupOnError(fmt.Errorf("configure sink %s KMS: %w", sinkConfig.Name, err))
		}
		target, err := buildClient(sinkConfig.Copy.NameNode, resources.Kerberos, decryptor,
			sinkConfig.Copy.RequireEncryption, sinkConfig.Copy.ExpectedEZKey)
		if err != nil {
			return cleanupOnError(fmt.Errorf("configure sink %s HDFS: %w", sinkConfig.Name, err))
		}
		resources.Targets = append(resources.Targets, target)
		resources.Sinks = append(resources.Sinks, replication.HDFSSink{
			Source:     replication.HDFSClientAdapter{Client: resources.Source},
			Target:     replication.HDFSClientAdapter{Client: target},
			TargetRoot: sinkConfig.Copy.TargetRoot,
			Name:       sinkConfig.Name,
			Observer:   observer,
			Verify:     replication.VerifyMode(sinkConfig.Copy.VerifyMode()),
			// Off unless the operator says so: an encrypted source is refused
			// rather than landed as plaintext when its DR zone is missing.
			AllowPlaintextCopy: sinkConfig.Copy.AllowPlaintextCopy,
		})
	}
	return resources, nil
}

func (resources *HDFSResources) Close() {
	for _, target := range resources.Targets {
		_ = target.Close()
	}
	if resources.Source != nil {
		_ = resources.Source.Close()
	}
	if resources.Kerberos != nil {
		resources.Kerberos.Destroy()
	}
}

func loginKerberos(config daemonconfig.KerberosConfig) (*krbclient.Client, error) {
	configuration, err := krbconfig.Load(config.Krb5Conf)
	if err != nil {
		return nil, fmt.Errorf("load krb5 configuration: %w", err)
	}
	credentials, err := keytab.Load(config.Keytab)
	if err != nil {
		return nil, fmt.Errorf("load Kerberos keytab: %w", err)
	}
	principal, realm, err := splitPrincipal(config.Principal)
	if err != nil {
		return nil, err
	}
	client := krbclient.NewWithKeytab(principal, realm, credentials, configuration, krbclient.DisablePAFXFAST(true))
	if err := client.Login(); err != nil {
		client.Destroy()
		return nil, fmt.Errorf("kerberos login: %w", err)
	}
	return client, nil
}

func buildClient(endpoint string, kerberos *krbclient.Client, decryptor hdfs.EDEKDecryptor,
	requireEncryption bool, expectedEZKey string) (*hdfs.Client, error) {
	address, host, err := parseNameNode(endpoint)
	if err != nil {
		return nil, err
	}
	options := hdfs.ClientOptions{
		Addresses:              []string{address},
		UseDatanodeHostname:    true,
		EDEKDecryptor:          decryptor,
		RequireEncryption:      requireEncryption,
		ExpectedEncryptionKey:  expectedEZKey,
		DataTransferProtection: hdfs.DataTransferProtectionAuthentication,
	}
	if kerberos != nil {
		options.KerberosClient = kerberos
		options.KerberosServicePrincipleName = "hdfs/" + host
	} else {
		currentUser, err := user.Current()
		if err != nil {
			return nil, fmt.Errorf("resolve HDFS user: %w", err)
		}
		options.User = currentUser.Username
		options.DataTransferProtection = ""
	}
	return hdfsclient.New(options)
}

func buildKMS(endpoint, spn string, kerberos *krbclient.Client) (hdfs.EDEKDecryptor, error) {
	if endpoint == "" {
		return nil, nil
	}
	if kerberos == nil {
		return nil, errors.New("kerberos credentials are required")
	}
	return hdfsclient.NewSPNEGOKMSClient(endpoint, kerberos, &http.Client{Timeout: 20 * time.Second, Transport: proxyenv.Transport()}, spn)
}

func parseNameNode(value string) (address string, host string, err error) {
	parsed, err := url.Parse(value)
	if err != nil {
		return "", "", fmt.Errorf("parse NameNode URL: %w", err)
	}
	if parsed.Scheme != "hdfs" || parsed.Host == "" || parsed.Path != "" {
		return "", "", errors.New("NameNode must be an hdfs:// authority without a path")
	}
	host = parsed.Hostname()
	if host == "" {
		return "", "", errors.New("NameNode hostname is required")
	}
	return parsed.Host, host, nil
}

func splitPrincipal(value string) (principal string, realm string, err error) {
	separator := strings.LastIndex(value, "@")
	if separator <= 0 || separator == len(value)-1 {
		return "", "", errors.New("kerberos principal must include @REALM")
	}
	hostname, err := os.Hostname()
	if err != nil {
		return "", "", fmt.Errorf("resolve local hostname: %w", err)
	}
	principal = strings.ReplaceAll(value[:separator], "_HOST", strings.ToLower(hostname))
	return principal, value[separator+1:], nil
}

// ReconcileClients are the HDFS clients recovery-readiness reconciliation
// counts files with: the primary, and the DR cluster behind the sink that
// carries the HMS metadata replay. MetadataTarget is nil when that sink is not
// an HDFS sink, and file counts are then not compared.
type ReconcileClients struct {
	Kerberos       *krbclient.Client
	Source         *hdfs.Client
	MetadataTarget *hdfs.Client
	owned          bool
}

// Close releases clients BuildReconcileClients opened. Clients borrowed from a
// running daemon's HDFSResources are left alone.
func (clients *ReconcileClients) Close() {
	if !clients.owned {
		return
	}
	if clients.MetadataTarget != nil {
		_ = clients.MetadataTarget.Close()
	}
	if clients.Source != nil {
		_ = clients.Source.Close()
	}
	if clients.Kerberos != nil {
		clients.Kerberos.Destroy()
	}
}

// metadataSinkIndex returns the index, among HDFS sinks only, of the first
// sink that replays metadata to an HMS — the order HDFSResources.Targets is
// built in — or -1.
func metadataSinkIndex(config daemonconfig.DRConfig) int {
	hdfsIndex := 0
	for _, sinkConfig := range config.Sinks {
		if sinkConfig.Copy.IsObjectStore() {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(sinkConfig.Metadata.Kind), "HMS") &&
			strings.TrimSpace(sinkConfig.Metadata.HMS) != "" {
			return hdfsIndex
		}
		hdfsIndex++
	}
	return -1
}

// ReconcileClientsFrom borrows a running daemon's clients.
func (resources *HDFSResources) ReconcileClientsFrom(config daemonconfig.DRConfig) *ReconcileClients {
	clients := &ReconcileClients{Kerberos: resources.Kerberos, Source: resources.Source}
	if index := metadataSinkIndex(config); index >= 0 && index < len(resources.Targets) {
		clients.MetadataTarget = resources.Targets[index]
	}
	return clients
}

// LoginKerberos logs in with the configured principal, or returns nil when
// none is configured. The caller destroys the client.
func LoginKerberos(config daemonconfig.DRConfig) (*krbclient.Client, error) {
	if config.Kerberos.Principal == "" {
		return nil, nil
	}
	return loginKerberos(config.Kerberos)
}

// BuildReconcileClients opens only what reconciliation needs — no sinks, no
// object-store clients, no journals — for the command-line reconcile.
// Listing needs no key material, so neither client is given a KMS.
func BuildReconcileClients(config daemonconfig.DRConfig) (*ReconcileClients, error) {
	clients := &ReconcileClients{owned: true}
	var err error
	if config.Kerberos.Principal != "" {
		clients.Kerberos, err = loginKerberos(config.Kerberos)
		if err != nil {
			return nil, err
		}
	}
	clients.Source, err = buildClient(config.Primary.NameNode, clients.Kerberos, nil, false, "")
	if err != nil {
		clients.Close()
		return nil, fmt.Errorf("configure primary HDFS: %w", err)
	}
	hdfsIndex := 0
	for _, sinkConfig := range config.Sinks {
		if sinkConfig.Copy.IsObjectStore() {
			continue
		}
		if hdfsIndex == metadataSinkIndex(config) {
			clients.MetadataTarget, err = buildClient(sinkConfig.Copy.NameNode, clients.Kerberos, nil, false, "")
			if err != nil {
				clients.Close()
				return nil, fmt.Errorf("configure sink %s HDFS: %w", sinkConfig.Name, err)
			}
			break
		}
		hdfsIndex++
	}
	return clients, nil
}

// HDFSFileCounter counts files with one getContentSummary call.
type HDFSFileCounter struct{ Client *hdfs.Client }

func (counter HDFSFileCounter) FileCount(path string) (int64, error) {
	summary, err := counter.Client.GetContentSummary(path)
	if err != nil {
		return 0, err
	}
	return int64(summary.FileCount()), nil
}
