package hdfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/user"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/third_party/hdfs/hadoopconf"
	hadoop "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_common"
	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"github.com/xogtatech/artio-dr/third_party/hdfs/internal/rpc"
	"github.com/xogtatech/artio-dr/third_party/hdfs/internal/security"
	"github.com/xogtatech/artio-dr/third_party/hdfs/internal/transfer"
	krb "github.com/jcmturner/gokrb5/v8/client"
	"google.golang.org/protobuf/proto"
)

type dialContext func(ctx context.Context, network, addr string) (net.Conn, error)

const (
	DataTransferProtectionAuthentication = "authentication"
	DataTransferProtectionIntegrity      = "integrity"
	DataTransferProtectionPrivacy        = "privacy"
)

// Client represents a connection to an HDFS cluster. A Client will
// automatically maintain leases for any open files, preventing other clients
// from modifying them, until Close is called.
type Client struct {
	namenode *rpc.NamenodeConnection
	options  ClientOptions

	cacheMu       sync.RWMutex
	defaults      *hdfs.FsServerDefaultsProto
	encryptionKey *hdfs.DataEncryptionKeyProto

	// http is used for KMS requests (required for HDFS encryption zones).
	http *http.Client

	// delegation token state; token is nil unless the client authenticated
	// using a delegation token.
	token        *Token
	tokenExpiry  time.Time
	tokenMaxDate time.Time
	tokenMaxAge  time.Duration

	renewMu   sync.Mutex
	renewStop chan struct{}
	closeOnce sync.Once
}

// ClientOptions represents the configurable options for a client.
// The NamenodeDialFunc and DatanodeDialFunc options can be used to set
// connection timeouts:
//
//	dialFunc := (&net.Dialer{
//	    Timeout:   30 * time.Second,
//	    KeepAlive: 30 * time.Second,
//	    DualStack: true,
//	}).DialContext
//
//	options := ClientOptions{
//	    Addresses: []string{"nn1:9000"},
//	    NamenodeDialFunc: dialFunc,
//	    DatanodeDialFunc: dialFunc,
//	}
type ClientOptions struct {
	// Addresses specifies the namenode(s) to connect to.
	Addresses []string
	// User specifies which HDFS user the client will act as. It is required
	// unless kerberos authentication is enabled, in which case it is overridden
	// by the username set in KerberosClient.
	User string
	// UseDatanodeHostname specifies whether the client should connect to the
	// datanodes via hostname (which is useful in multi-homed setups) or IP
	// address, which may be required if DNS isn't available.
	UseDatanodeHostname bool
	// DatanodeRecovery enables best-effort write pipeline recovery: if a
	// datanode fails while a file is being written, the client drops it from
	// the write pipeline, reconnects to the remaining datanodes with the
	// recovery stage, replays any unacknowledged packets, and continues.
	// This mirrors (a subset of) what the official java client does. It is
	// off by default, in which case a failed write pipeline makes the
	// FileWriter permanently unusable.
	DatanodeRecovery bool
	// NamenodeDialFunc is used to connect to the namenodes. If nil, then
	// (&net.Dialer{}).DialContext is used.
	NamenodeDialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// NamenodeReadTimeout is the maximum amount of time to wait for a response
	// from the namenode. This includes the initial handshake and every RPC
	// call. A zero value means no timeout.
	NamenodeReadTimeout time.Duration
	// NamenodeWriteTimeout is the maximum amount of time to wait for a request
	// to be written to the namenode. A zero value means no timeout.
	NamenodeWriteTimeout time.Duration
	// DatanodeDialFunc is used to connect to the datanodes. If nil, then
	// (&net.Dialer{}).DialContext is used.
	DatanodeDialFunc func(ctx context.Context, network, addr string) (net.Conn, error)
	// DatanodeReadTimeout is the maximum amount of time to wait for data from
	// a datanode before failing over to another replica. A zero value means
	// no timeout. The timeout is per read, so it does not limit the total
	// time a large file can take to transfer, only the time the client is
	// willing to wait for the next packet. It is set from
	// dfs.client.socket-timeout when ClientOptionsFromConf is used.
	DatanodeReadTimeout time.Duration
	// KerberosClient is used to connect to kerberized HDFS clusters. If provided,
	// the client will always mutually authenticate when connecting to the
	// namenode(s).
	KerberosClient *krb.Client
	// KerberosServicePrincipleName specifies the Service Principle Name
	// (<SERVICE>/<FQDN>) for the namenode(s). Like in the
	// dfs.namenode.kerberos.principal property of core-site.xml, the special
	// string '_HOST' can be substituted for the address of the namenode in a
	// multi-namenode setup (for example: 'nn/_HOST'). It is required if
	// KerberosClient is provided.
	KerberosServicePrincipleName string
	// DataTransferProtection specifies whether or not authentication, data
	// signature integrity checks, and wire encryption is required when
	// communicating the the datanodes. A value of "authentication" implies
	// just authentication, a value of "integrity" implies both authentication
	// and integrity checks, and a value of "privacy" implies all three. The
	// Client may negotiate a higher level of protection if it is requested
	// by the datanode; for example, if the datanode and namenode hdfs-site.xml
	// has dfs.encrypt.data.transfer enabled, this setting is ignored and
	// a level of "privacy" is used.
	DataTransferProtection string
	// SkipSaslForPrivilegedDatanodePorts implements a strange edge case present
	// in the official java client. If data.transfer.protection is set but not
	// dfs.encrypt.data.transfer, and the datanode is running on a privileged
	// port, the client connects without doing a SASL handshake.
	SkipSaslForPrivilegedDatanodePorts bool
	// Token, if provided, is an HDFS delegation token used to authenticate
	// with the namenode (SASL TOKEN / DIGEST-MD5). If set, it takes precedence
	// over KerberosClient, and User is overridden by the token's owner. A
	// token obtained via GetDelegationToken can be used directly; tokens
	// stored in a Hadoop token file (as referenced by the
	// HADOOP_TOKEN_FILE_LOCATION environment variable) can be loaded with
	// LoadDelegationTokenFile, or with LoadCredentialsFile and
	// Credentials.GetToken.
	//
	// If the token's expiry can be determined (which is the case for
	// HDFS_DELEGATION_TOKEN), the client will renew it automatically before
	// it expires, as long as the client is kept open.
	Token *Token
	// EDEKDecryptor, if provided, decrypts the per-file encrypted data
	// encryption keys of files in an HDFS encryption zone, in place of the
	// built-in KMS client. The built-in client finds the KMS through the
	// namenode's key provider URI and authenticates with KerberosClient (or
	// User); a decryptor lets the caller name the KMS, its SPN and its HTTP
	// client itself, which a client talking to two clusters' KMSs needs.
	EDEKDecryptor EDEKDecryptor
	// RequireEncryption fails Create and Append when the namenode does not
	// return encryption-zone metadata for the file, so a missing zone cannot
	// turn a write that was meant to be encrypted into a plaintext one.
	RequireEncryption bool
	// ExpectedEncryptionKey, when set, fails Create and Append unless the
	// file's encryption zone uses this key name. RequireEncryption proves a
	// zone exists; this proves it is the intended one. Empty disables the
	// check.
	ExpectedEncryptionKey string
}

// FileEncryptionInfo is the encryption metadata the namenode returns for a
// file in an HDFS transparent encryption zone: the zone key, the key version
// that encrypted this file's data key, the file's IV and its encrypted data
// encryption key (EDEK).
type FileEncryptionInfo struct {
	KeyName          string
	KeyVersionName   string
	IV               []byte
	EncryptedDataKey []byte
}

// EDEKDecryptor resolves a namenode-provided EDEK to the file's data
// encryption key, normally by calling the KMS's decrypt-EEK operation. See
// ClientOptions.EDEKDecryptor.
type EDEKDecryptor interface {
	DecryptEDEK(info FileEncryptionInfo) ([]byte, error)
}

// ClientOptionsFromConf attempts to load any relevant configuration options
// from the given Hadoop configuration and create a ClientOptions struct
// suitable for creating a Client. Currently this sets the following fields
// on the resulting ClientOptions:
//
//	// Determined by fs.defaultFS (or the deprecated fs.default.name), or
//	// fields beginning with dfs.namenode.rpc-address. In a federated cluster,
//	// fs.defaultFS selects one nameservice; to connect to another one, replace
//	// Addresses with conf.NamenodesForNameservice(ns).
//	Addresses []string
//
//	// Determined by dfs.client.use.datanode.hostname.
//	UseDatanodeHostname bool
//
//	// Set to a non-nil but empty client (without credentials) if the value of
//	// hadoop.security.authentication is 'kerberos'. It must then be replaced
//	// with a credentialed Kerberos client.
//	KerberosClient *krb.Client
//
//	// Determined by dfs.namenode.kerberos.principal, with the realm
//	// (everything after the first '@') chopped off.
//	KerberosServicePrincipleName string
//
//	// Determined by dfs.data.transfer.protection or dfs.encrypt.data.transfer
//	// (in the latter case, it is set to 'privacy').
//	DataTransferProtection string
//
// Because of the way Kerberos can be forced by the Hadoop configuration but not
// actually configured, you should check for whether KerberosClient is set in
// the resulting ClientOptions before proceeding:
//
//	options := ClientOptionsFromConf(conf)
//	if options.KerberosClient != nil {
//	   // Replace with a valid credentialed client.
//	   options.KerberosClient = getKerberosClient()
//	}
func ClientOptionsFromConf(conf hadoopconf.HadoopConf) ClientOptions {
	options := ClientOptions{Addresses: conf.Namenodes()}

	options.UseDatanodeHostname = strings.EqualFold(strings.TrimSpace(conf["dfs.client.use.datanode.hostname"]), "true")

	if strings.EqualFold(strings.TrimSpace(conf["hadoop.security.authentication"]), "kerberos") {
		// Set an empty KerberosClient here so that the user is forced to either
		// unset it (disabling kerberos altogether) or replace it with a valid
		// client. If the user does neither, NewClient will return an error.
		options.KerberosClient = &krb.Client{}
	}

	if conf["dfs.namenode.kerberos.principal"] != "" {
		options.KerberosServicePrincipleName = strings.Split(strings.TrimSpace(conf["dfs.namenode.kerberos.principal"]), "@")[0]
	}

	// Note that we take the highest setting, rather than allowing a range of
	// alternatives. 'authentication', 'integrity', and 'privacy' are
	// alphabetical for our convenience.
	dataTransferProt := strings.Split(
		strings.ToLower(conf["dfs.data.transfer.protection"]), ",")
	for i := range dataTransferProt {
		dataTransferProt[i] = strings.TrimSpace(dataTransferProt[i])
	}
	sort.Strings(dataTransferProt)

	for _, val := range dataTransferProt {
		switch val {
		case "privacy":
			options.DataTransferProtection = "privacy"
		case "integrity":
			options.DataTransferProtection = "integrity"
		case "authentication":
			options.DataTransferProtection = "authentication"
		}
	}

	if strings.EqualFold(strings.TrimSpace(conf["dfs.encrypt.data.transfer"]), "true") {
		options.DataTransferProtection = "privacy"
	} else {
		// See the comment for this property above.
		options.SkipSaslForPrivilegedDatanodePorts = true
	}

	// dfs.client.socket-timeout is in milliseconds in Hadoop's configuration.
	if timeout := strings.TrimSpace(conf["dfs.client.socket-timeout"]); timeout != "" {
		if millis, err := strconv.Atoi(timeout); err == nil && millis > 0 {
			options.DatanodeReadTimeout = time.Duration(millis) * time.Millisecond
		}
	}

	return options
}

// NewClient returns a connected Client for the given options, or an error if
// the client could not be created.
func NewClient(options ClientOptions) (*Client, error) {
	var err error

	// A delegation token takes precedence over kerberos credentials.
	if options.Token != nil {
		options.KerberosClient = nil

		ident, ierr := security.ParseDelegationTokenIdentifier(options.Token.Identifier)
		if ierr != nil && options.User == "" {
			return nil, fmt.Errorf("could not parse delegation token and no user provided: %s", ierr)
		}

		if ierr == nil && ident.Owner != "" {
			// The effective user is the owner of the token.
			options.User = ident.Owner
		}
	}

	if options.KerberosClient != nil && options.KerberosClient.Credentials == nil {
		return nil, errors.New("kerberos enabled, but kerberos client is missing credentials")
	}

	if options.KerberosClient != nil && options.KerberosServicePrincipleName == "" {
		return nil, errors.New("kerberos enabled, but kerberos namenode SPN is not provided")
	}

	if options.Token == nil {
		// On Windows, os/user.Current().Username is "DOMAIN\user", but HDFS
		// expects the bare account name. Kerberos supplies its own username.
		if options.KerberosClient == nil {
			options.User = normalizeUser(options.User)
		}
	} else if options.User == "" {
		return nil, errors.New("delegation token provided, but the token owner could not be determined")
	}

	namenode, err := rpc.NewNamenodeConnection(
		rpc.NamenodeConnectionOptions{
			Addresses:                    options.Addresses,
			User:                         options.User,
			DialFunc:                     options.NamenodeDialFunc,
			ReadTimeout:                  options.NamenodeReadTimeout,
			WriteTimeout:                 options.NamenodeWriteTimeout,
			KerberosClient:               options.KerberosClient,
			KerberosServicePrincipleName: options.KerberosServicePrincipleName,
			Token:                        tokenToProto(options.Token),
		},
	)

	if err != nil {
		return nil, err
	}

	// We need cookies to access KMS (required for HDFS encrypted zone).
	jar, err := cookiejar.New(nil)
	if err != nil {
		namenode.Close()
		return nil, errors.New("cant create cookie jar")
	}

	// Configure a reasonable HTTP timeout so a blackholed KMS endpoint fails
	// over to the next configured KMS URL instead of hanging forever.
	httpClient := &http.Client{
		Jar:     jar,
		Timeout: defaultKMSHTTPTimeout,
	}

	c := &Client{namenode: namenode, options: options, http: httpClient, token: options.Token}

	if options.Token != nil {
		if err := c.startTokenRenewal(); err != nil {
			namenode.Close()
			return nil, err
		}
	}

	return c, nil
}

// normalizeUser converts a local username into the form HDFS expects. On
// Windows, os/user.Current().Username is "DOMAIN\user"; HDFS wants just the
// account name.
func normalizeUser(name string) string {
	if runtime.GOOS == "windows" {
		if i := strings.LastIndexByte(name, '\\'); i >= 0 {
			return name[i+1:]
		}
	}

	return name
}

// New returns Client connected to the namenode(s) specified by address, or an
// error if it can't connect. Multiple namenodes can be specified by separating
// them with commas, for example "nn1:9000,nn2:9000".
//
// The user will be the current system user, or the value of the
// HADOOP_USER_NAME environment variable if set (like the official Java
// client, this takes effect under simple authentication). Any other relevant
// options
// (including the address(es) of the namenode(s), if an empty string is passed)
// will be loaded from the Hadoop configuration present at HADOOP_CONF_DIR or
// HADOOP_HOME, as specified by hadoopconf.LoadFromEnvironment and
// ClientOptionsFromConf.
//
// If the HADOOP_TOKEN_FILE_LOCATION environment variable is set, it is treated
// like the official java client treats it: the file is expected to be a
// Hadoop token storage file (as written by e.g. `hdfs fetchdt`), and the
// HDFS_DELEGATION_TOKEN found within is used to authenticate, taking
// precedence over kerberos. The effective user becomes the token's owner, and
// the token is renewed automatically for as long as the client is open.
//
// Note, however, that New will not attempt any Kerberos authentication; use
// NewClient if you need that.
func New(address string) (*Client, error) {
	conf, err := hadoopconf.LoadFromEnvironment()
	if err != nil {
		return nil, err
	}

	options := ClientOptionsFromConf(conf)
	if address != "" {
		options.Addresses = strings.Split(address, ",")
	}

	u, err := user.Current()
	if err != nil {
		return nil, err
	}

	options.User = u.Username

	// Like the Java client, HADOOP_USER_NAME overrides the OS user under
	// simple authentication. This makes it possible to act as another user
	// (e.g. the superuser) without changing the local account.
	if envUser := os.Getenv("HADOOP_USER_NAME"); envUser != "" {
		options.User = envUser
	}

	if tokenFile := os.Getenv("HADOOP_TOKEN_FILE_LOCATION"); tokenFile != "" {
		token, err := LoadDelegationTokenFile(tokenFile)
		if err != nil {
			return nil, fmt.Errorf("HADOOP_TOKEN_FILE_LOCATION is set, but %s", err)
		}

		options.Token = token
	}

	return NewClient(options)
}

// User returns the user that the Client is acting under. This is either the
// current system user or the kerberos principal.
func (c *Client) User() string {
	return c.namenode.User
}

// Name returns the unique name that the Client uses in communication
// with namenodes and datanodes.
func (c *Client) Name() string {
	return c.namenode.ClientName
}

// Namenodes returns the namenode addresses the client was configured with,
// in the order it will try them. The returned slice is a copy.
func (c *Client) Namenodes() []string {
	addresses := make([]string, len(c.options.Addresses))
	copy(addresses, c.options.Addresses)
	return addresses
}

// ReadFile reads the file named by filename and returns the contents.
func (c *Client) ReadFile(filename string) ([]byte, error) {
	f, err := c.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	// Pre-size the slice from Stat().Size() (matching os.ReadFile) to avoid
	// repeated buffer growth and copies for large files, while still reading
	// to EOF for under-construction files whose visible length may exceed Stat.
	size := int(f.Stat().Size()) + 1
	if size < 512 || int64(size-1) != f.Stat().Size() {
		size = 512
	}
	// Cap initial pre-allocation so a corrupt/huge stat size doesn't panic.
	const maxPrealloc = 64 << 20
	if size > maxPrealloc {
		size = maxPrealloc
	}

	data := make([]byte, 0, size)
	for {
		if len(data) >= cap(data) {
			d := append(data[:cap(data)], 0)
			data = d[:len(data)]
		}
		n, err := f.Read(data[len(data):cap(data)])
		data = data[:len(data)+n]
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return data, err
		}
	}
}

// CopyToLocal copies the HDFS file specified by src to the local file at dst.
// If dst already exists, it will be overwritten.
func (c *Client) CopyToLocal(src string, dst string) error {
	remote, err := c.Open(src)
	if err != nil {
		return err
	}
	defer remote.Close()

	local, err := os.Create(dst)
	if err != nil {
		return err
	}

	_, copyErr := io.Copy(local, remote)
	closeErr := local.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

// CopyToRemote copies the local file specified by src to the HDFS file at dst.
func (c *Client) CopyToRemote(src string, dst string) error {
	local, err := os.Open(src)
	if err != nil {
		return err
	}
	defer local.Close()

	remote, err := c.Create(dst)
	if err != nil {
		return err
	}

	_, err = io.Copy(remote, local)
	if err != nil {
		remote.Close()
		return err
	}

	return remote.Close()
}

// dataEncryptionKeyRefreshMargin refreshes cached data encryption keys shortly
// before their expiry date so in-flight datanode dials do not fail with an
// expired key on long-lived clients.
const dataEncryptionKeyRefreshMargin = time.Minute

func isEncryptionKeyValid(key *hdfs.DataEncryptionKeyProto, now time.Time) bool {
	if key == nil {
		return false
	}
	expiry := key.GetExpiryDate()
	if expiry == 0 {
		return true
	}
	return now.Add(dataEncryptionKeyRefreshMargin).UnixMilli() < int64(expiry)
}

func (c *Client) fetchDataEncryptionKey() (*hdfs.DataEncryptionKeyProto, error) {
	now := time.Now()
	c.cacheMu.RLock()
	if isEncryptionKeyValid(c.encryptionKey, now) {
		key := c.encryptionKey
		c.cacheMu.RUnlock()
		return key, nil
	}
	c.cacheMu.RUnlock()

	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()

	if isEncryptionKeyValid(c.encryptionKey, time.Now()) {
		return c.encryptionKey, nil
	}

	req := &hdfs.GetDataEncryptionKeyRequestProto{}
	resp := &hdfs.GetDataEncryptionKeyResponseProto{}

	err := c.namenode.Execute("getDataEncryptionKey", req, resp)
	if err != nil {
		return nil, err
	}

	c.encryptionKey = resp.GetDataEncryptionKey()
	return c.encryptionKey, nil
}

func (c *Client) wrapDatanodeDial(dc dialContext, token *hadoop.TokenProto) (dialContext, error) {
	wrap := false
	if c.options.DataTransferProtection != "" {
		wrap = true
	} else {
		defaults, err := c.fetchDefaults()
		if err != nil {
			return nil, err
		}

		wrap = defaults.GetEncryptDataTransfer()
	}

	if wrap {
		key, err := c.fetchDataEncryptionKey()
		if err != nil {
			return nil, err
		}

		return (&transfer.SaslDialer{
			DialFunc:                  dc,
			Key:                       key,
			Token:                     token,
			EnforceQop:                c.options.DataTransferProtection,
			SkipSaslOnPrivilegedPorts: c.options.SkipSaslForPrivilegedDatanodePorts,
		}).DialContext, nil
	}

	return dc, nil
}

// tokenToProto converts a Token into the protobuf representation
// used on the wire.
func tokenToProto(t *Token) *hadoop.TokenProto {
	if t == nil {
		return nil
	}

	kind, service := t.Kind, t.Service
	return &hadoop.TokenProto{
		Identifier: t.Identifier,
		Password:   t.Password,
		Kind:       &kind,
		Service:    &service,
	}
}

// GetDelegationToken requests a new delegation token from the namenode. If
// renewer is non-empty, the given user becomes the token's renewer (the only
// one allowed to renew it besides the owner). The returned token can be
// passed to another Client via ClientOptions.Token.
func (c *Client) GetDelegationToken(renewer string) (*Token, error) {
	req := &hadoop.GetDelegationTokenRequestProto{Renewer: proto.String(renewer)}
	resp := &hadoop.GetDelegationTokenResponseProto{}

	err := c.namenode.Execute("getDelegationToken", req, resp)
	if err != nil {
		return nil, err
	}

	token := resp.GetToken()
	if token == nil {
		return nil, errors.New("namenode returned no delegation token")
	}

	return &Token{
		Identifier: token.GetIdentifier(),
		Password:   token.GetPassword(),
		Kind:       token.GetKind(),
		Service:    token.GetService(),
	}, nil
}

// RenewDelegationToken renews the given delegation token, extending its
// expiry, and returns the new expiry time. Only the token's owner or its
// renewer may renew it; the client must be authenticated as one of them
// (which is the case when it authenticated using the same token, or with
// kerberos credentials of the owner).
func (c *Client) RenewDelegationToken(t *Token) (time.Time, error) {
	req := &hadoop.RenewDelegationTokenRequestProto{Token: tokenToProto(t)}
	resp := &hadoop.RenewDelegationTokenResponseProto{}

	err := c.namenode.Execute("renewDelegationToken", req, resp)
	if err != nil {
		return time.Time{}, err
	}

	return time.UnixMilli(int64(resp.GetNewExpiryTime())), nil
}

// CancelDelegationToken cancels the given delegation token, invalidating it
// immediately. Only the token's owner or its renewer may cancel it.
func (c *Client) CancelDelegationToken(t *Token) error {
	req := &hadoop.CancelDelegationTokenRequestProto{Token: tokenToProto(t)}
	resp := &hadoop.CancelDelegationTokenResponseProto{}

	return c.namenode.Execute("cancelDelegationToken", req, resp)
}

// startTokenRenewal parses the delegation token's expiry and starts a
// background goroutine that renews the token before it expires. Renewal
// stops when the client is closed, or when the namenode refuses to renew
// (e.g. because the token was cancelled or exceeded its max lifetime).
func (c *Client) startTokenRenewal() error {
	ident, err := security.ParseDelegationTokenIdentifier(c.token.Identifier)
	if err != nil {
		// The token is still usable; we just can't renew it.
		return nil
	}

	// In Hadoop's AbstractDelegationTokenIdentifier, MaxDate is the token's
	// maximum lifetime (default 7 days), whereas the current server-side
	// expiry before renewal defaults to IssueDate + 24 hours. Start with the
	// shorter of MaxDate and IssueDate + defaultTokenLifetime so a standard
	// 24h token is renewed before it expires instead of waiting 3.5 days.
	maxDate := time.UnixMilli(ident.MaxDate)
	issueDate := time.UnixMilli(ident.IssueDate)
	initialExpiry := maxDate
	lifetime := maxDate.Sub(issueDate)
	if ident.IssueDate > 0 && lifetime > defaultTokenLifetime {
		initialExpiry = issueDate.Add(defaultTokenLifetime)
		lifetime = defaultTokenLifetime
	} else if ident.IssueDate <= 0 || lifetime <= 0 {
		lifetime = defaultTokenLifetime
		if initialExpiry.IsZero() {
			initialExpiry = time.Now().Add(defaultTokenLifetime)
		}
	}

	c.tokenMaxDate = maxDate
	c.tokenExpiry = initialExpiry
	c.tokenMaxAge = lifetime
	stop := make(chan struct{})
	c.renewStop = stop

	go c.renewTokenLoop(stop)
	return nil
}

// renewTokenInterval is how often the renewal goroutine checks whether the
// token is due for renewal.
const renewTokenInterval = time.Minute

// defaultTokenLifetime is the assumed delegation token renewal interval when
// the identifier only carries issue/max dates. Matches Hadoop's default of 24h.
const defaultTokenLifetime = 24 * time.Hour

// renewTokenLoop renews the delegation token once half of its current renewal
// window has elapsed, mirroring how the java client schedules renewals.
func (c *Client) renewTokenLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(renewTokenInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			c.renewMu.Lock()

			now := time.Now()
			if !c.tokenMaxDate.IsZero() && !now.Before(c.tokenMaxDate) {
				c.renewMu.Unlock()
				return
			}

			remaining := c.tokenExpiry.Sub(now)
			if remaining > c.tokenMaxAge/2 {
				c.renewMu.Unlock()
				continue
			}

			expiry, err := c.RenewDelegationToken(c.token)
			if err != nil {
				// Stop permanently only on a namenode rejection (e.g. token
				// cancelled/expired/unauthorized); transient network errors
				// will be retried on the next tick while still before MaxDate.
				var nnErr Error
				if errors.As(err, &nnErr) {
					c.renewMu.Unlock()
					return
				}
				c.renewMu.Unlock()
				continue
			}

			c.tokenExpiry = expiry
			if interval := expiry.Sub(time.Now()); interval > 0 {
				c.tokenMaxAge = interval
			}
			c.renewMu.Unlock()
		}
	}
}

// Close terminates all underlying socket connections to remote server.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		if c.renewStop != nil {
			close(c.renewStop)
		}
		if c.http != nil {
			c.http.CloseIdleConnections()
		}
		if c.namenode != nil {
			err = c.namenode.Close()
		}
	})

	return err
}
