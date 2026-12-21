package icebergrepl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// The two sides of a replication, abstract: a catalog and a store each.
// Glue over S3 and BigLake (any Iceberg REST) over GCS are what exist; the
// replicator itself sees only these interfaces, in either direction.

// TableRef is a table the source has.
type TableRef struct {
	Namespace        string
	Name             string
	MetadataLocation string
}

// SourceCatalog lists a namespace's Iceberg tables with their metadata
// locations.
type SourceCatalog interface {
	Tables(ctx context.Context, namespace string) ([]TableRef, error)
}

// TargetCatalog is what a replica is committed to.
type TargetCatalog interface {
	// Load returns the replica's current metadata, or ErrNotFound.
	Load(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error)
	EnsureNamespace(ctx context.Context, namespace string) error
	// Commit makes the replica current: registered from the rewritten
	// metadata when it is new, else moved on by the pending snapshots.
	Commit(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, metadataLocation, tableLocation string, isNew bool) error
}

// CatalogConfig names one side's catalog.
type CatalogConfig struct {
	Kind              string `yaml:"kind"` // glue | rest | biglake | databricks | snowflake
	Region            string `yaml:"region"`
	URI               string `yaml:"uri"`
	Warehouse         string `yaml:"warehouse"`
	Project           string `yaml:"project"`
	ServiceAccountKey string `yaml:"serviceAccountKey"`
	// OAuth client credentials, for the REST catalogs that authenticate
	// with the client-credentials grant: Databricks Unity Catalog, Snowflake,
	// Polaris. TokenURL may be omitted for databricks and snowflake — it is
	// derived from the host.
	ClientID     string `yaml:"clientId"`
	ClientSecret string `yaml:"clientSecret"`
	TokenURL     string `yaml:"tokenUrl"`
	Scope        string `yaml:"scope"`
	// AccessToken is a pre-minted bearer token, when the deployment mints
	// them out of band and the replicator should hold no client secret.
	AccessToken string `yaml:"accessToken"`
	// Auth "none" is a REST catalog that takes no credentials: Nessie or the
	// Iceberg REST fixture on a private network. It must be said, because a
	// rest catalog given no credentials otherwise authenticates with Google's
	// (BigLake reached through its REST endpoint), and an on-premises
	// catalog then failed on a metadata server it has never heard of.
	Auth string `yaml:"auth"`
	// Location is where this catalog keeps tables, and TableLayout how a
	// table's directory is named under it: "{ns}/{table}" for BigLake's
	// warehouse, "{ns}.db/{table}" for the demo's Glue convention. A target
	// needs both; a source needs neither.
	Location    string `yaml:"location"`
	TableLayout string `yaml:"tableLayout"`
}

// StoreConfig names one side's object store.
type StoreConfig struct {
	Kind              string `yaml:"kind"` // s3 | gcs | azure | local
	Bucket            string `yaml:"bucket"`
	Region            string `yaml:"region"`
	Endpoint          string `yaml:"endpoint"`
	AccessKeyID       string `yaml:"accessKeyId"`
	SecretAccessKey   string `yaml:"secretAccessKey"`
	SessionToken      string `yaml:"sessionToken"`
	PathStyle         bool   `yaml:"pathStyle"`
	ServiceAccountKey string `yaml:"serviceAccountKey"`
	// Azure: the storage account and container (ADLS filesystem). Auth is
	// a shared key, a SAS token, or a service principal.
	Account      string `yaml:"account"`
	Container    string `yaml:"container"`
	AccountKey   string `yaml:"accountKey"`
	SASToken     string `yaml:"sasToken"`
	TenantID     string `yaml:"tenantId"`
	ClientID     string `yaml:"clientId"`
	ClientSecret string `yaml:"clientSecret"`
	// Local is the root directory of an on-premises store — a lake on a
	// mounted filesystem, for on-prem to cloud and back.
	Local string `yaml:"local"`
	// Kind "catalog" is the absence of a store of our own: the catalog owns
	// the tables' storage and hands out the credentials for it with each
	// table, which is the only way into Unity Catalog's managed container.
	// Prefix is where a target keeps files that belong to no table
	// directory — the landed data files — beneath its bucket.
	Prefix string `yaml:"prefix"`
}

// normalized fills in what one field implies about another. An Azure
// store's locations are abfss://<container>@<account>.dfs.core.windows.net/...,
// and the replicator's prefix rewrite and key checks work on Bucket; a config
// that names account and container need not spell that host out. A Bucket
// given explicitly is kept, for a sovereign cloud or an emulator whose host
// differs.
func (c StoreConfig) normalized() StoreConfig {
	if strings.EqualFold(c.Kind, "azure") && c.Bucket == "" && c.Account != "" && c.Container != "" {
		c.Bucket = c.Container + "@" + c.Account + ".dfs.core.windows.net"
	}
	return c
}

// Scheme is the URL scheme of the store's locations.
func (c StoreConfig) Scheme() string {
	switch strings.ToLower(c.Kind) {
	case "gcs":
		return "gs"
	case "azure":
		return "abfss"
	case "local":
		return "file"
	}
	return "s3"
}

// TableDir is where a target catalog keeps a table's directory.
func (c CatalogConfig) TableDir(namespace, table string) string {
	layout := c.TableLayout
	if layout == "" {
		layout = "{ns}/{table}"
	}
	rel := strings.NewReplacer("{ns}", namespace, "{table}", table).Replace(layout)
	return strings.TrimSuffix(c.Location, "/") + "/" + rel
}

// awsCredentials are the store's keys, or the process's — the environment
// or the pod's identity — when the config names none.
func (c StoreConfig) awsCredentials() (cloud.AWSCredentials, error) {
	if c.AccessKeyID != "" {
		return cloud.AWSCredentials{AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken}, nil
	}
	return cloud.AWSCredentialsFromEnvironment(context.Background())
}

func openStore(c StoreConfig) (Store, error) {
	switch strings.ToLower(c.Kind) {
	case "s3", "":
		creds, err := c.awsCredentials()
		if err != nil {
			return nil, err
		}
		return cloud.NewS3Client(cloud.S3Config{Endpoint: c.Endpoint, Region: c.Region, Bucket: c.Bucket,
			AccessKeyID: creds.AccessKeyID, SecretAccessKey: creds.SecretAccessKey, SessionToken: creds.SessionToken, PathStyle: c.PathStyle})
	case "gcs":
		cfg := cloud.GCSConfig{Bucket: c.Bucket, Endpoint: c.Endpoint, Auth: cloud.GCSAuthMetadata}
		if c.ServiceAccountKey != "" {
			key, err := os.ReadFile(c.ServiceAccountKey)
			if err != nil {
				return nil, fmt.Errorf("gcs key: %w", err)
			}
			cfg.Auth, cfg.ServiceAccountJSON = cloud.GCSAuthServiceAccount, key
		}
		return cloud.NewGCSClient(cfg)
	case "azure":
		cfg := cloud.AzureConfig{Account: c.Account, Container: c.Container, Endpoint: c.Endpoint}
		switch {
		case c.AccountKey != "":
			cfg.Auth = cloud.AzureAuthSharedKey
			cfg.AccountKey = c.AccountKey
		case c.SASToken != "":
			cfg.Auth = cloud.AzureAuthSAS
			cfg.SASToken = c.SASToken
		case c.TenantID != "" && c.ClientID != "":
			cfg.Auth = cloud.AzureAuthOAuth
			cfg.TenantID, cfg.ClientID, cfg.ClientSecret = c.TenantID, c.ClientID, c.ClientSecret
		default:
			return nil, fmt.Errorf("azure store %s/%s: one of accountKey, sasToken, or tenantId+clientId+clientSecret", c.Account, c.Container)
		}
		return cloud.NewAzureClient(cfg)
	case "local":
		if c.Local == "" {
			return nil, fmt.Errorf("local store: local (the root directory) is required")
		}
		return newLocalStore(c.Local)
	case "catalog":
		// No store: the catalog hands out the credentials for its tables'
		// storage, per table, and the replicator asks it for each one.
		return nil, nil
	}
	return nil, fmt.Errorf("store kind %q: s3, gcs, azure, local or catalog", c.Kind)
}

func googleTokens(keyPath string) (*cloud.GoogleTokenSource, error) {
	ts := &cloud.GoogleTokenSource{Scope: "https://www.googleapis.com/auth/cloud-platform"}
	if keyPath != "" {
		key, err := os.ReadFile(keyPath) // #nosec G304 -- the path is operator configuration (CLI argument, config file or environment), read with the daemon's own permissions
		if err != nil {
			return nil, fmt.Errorf("catalog key: %w", err)
		}
		ts.ServiceAccountJSON = key
	}
	return ts, nil
}

// ---- Glue as a source and as a target

type glueSide struct{ cat *iceberg.GlueCatalog }

func openGlue(c CatalogConfig, store StoreConfig) (*glueSide, error) {
	creds, err := store.awsCredentials()
	if err != nil {
		return nil, err
	}
	return &glueSide{cat: &iceberg.GlueCatalog{Region: c.Region, Credentials: creds}}, nil
}

func (g *glueSide) Tables(ctx context.Context, namespace string) ([]TableRef, error) {
	tables, err := g.cat.Tables(ctx, namespace)
	if err != nil {
		return nil, err
	}
	out := make([]TableRef, 0, len(tables))
	for _, t := range tables {
		out = append(out, TableRef{Namespace: t.Database, Name: t.Name, MetadataLocation: t.MetadataLocation})
	}
	return out, nil
}

func (g *glueSide) Load(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error) {
	t, err := g.cat.Table(ctx, namespace, table)
	if err != nil {
		return nil, err
	}
	if t.MetadataLocation == "" {
		return nil, fmt.Errorf("%w: %s.%s is not an Iceberg table", iceberg.ErrNotFound, namespace, table)
	}
	return &iceberg.TableMetadata{Location: t.MetadataLocation}, errLoadFromStore
}

// errLoadFromStore tells the replicator the metadata has to be read from
// the store at the returned Location: Glue holds the pointer, not the file.
var errLoadFromStore = errors.New("read the metadata from the store")

func (g *glueSide) EnsureNamespace(ctx context.Context, namespace string) error {
	return g.cat.EnsureDatabase(ctx, namespace)
}

func (g *glueSide) Commit(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, metadataLocation, tableLocation string, isNew bool) error {
	previous := ""
	if !isNew {
		t, err := g.cat.Table(ctx, namespace, table)
		if err != nil {
			return err
		}
		previous = t.MetadataLocation
	}
	return g.cat.SetMetadataLocation(ctx, namespace, table, metadataLocation, previous, tableLocation)
}

// ---- an Iceberg REST catalog as a source and as a target
//
// One client, many servers: BigLake, Databricks Unity Catalog, Snowflake's
// Iceberg REST endpoint, Polaris, Nessie — everything that serves the
// specification. The kind picks the authentication and the defaults; the
// protocol work is shared.

type restSide struct{ cat *iceberg.RESTCatalog }

// openREST builds the REST side. c.Kind selects the vendor defaults:
//
//	rest        — the URI as given, Google tokens when a key is named
//	biglake     — Google tokens, the billing-project header
//	databricks  — UC's REST endpoint and OIDC token URL from the host
//	snowflake   — the account's token URL from the host, a role scope
func openREST(c CatalogConfig) (*restSide, error) {
	uri, tokens, headers, err := restAuth(c)
	if err != nil {
		return nil, err
	}
	return &restSide{cat: &iceberg.RESTCatalog{URI: uri, Warehouse: c.Warehouse, Tokens: tokens, Headers: headers}}, nil
}

// restAuth resolves a catalog config into the REST endpoint, the token
// source and the extra headers its kind wants.
func restAuth(c CatalogConfig) (string, iceberg.TokenSource, map[string]string, error) {
	headers := map[string]string{}
	switch strings.ToLower(c.Kind) {
	case "databricks":
		// The endpoint under .../unity-catalog/iceberg is deprecated and
		// answers 400 with a note to use .../iceberg-rest instead. The
		// catalog's name is not in this path: the server returns it as a
		// prefix override in its config response, and the client follows it.
		host := strings.TrimSuffix(strings.TrimPrefix(c.URI, "https://"), "/")
		if host == "" {
			return "", nil, nil, fmt.Errorf("databricks catalog: uri (the workspace host, https://<host>) is required")
		}
		tokenURL := c.TokenURL
		if tokenURL == "" {
			tokenURL = "https://" + host + "/oidc/v1/token"
		}
		if c.AccessToken != "" {
			return "https://" + host + "/api/2.1/unity-catalog/iceberg-rest", iceberg.NewStaticTokenSource(c.AccessToken), headers, nil
		}
		if c.ClientID == "" || c.ClientSecret == "" {
			return "", nil, nil, fmt.Errorf("databricks catalog: clientId and clientSecret (a service principal with an OAuth secret), or accessToken")
		}
		scope := c.Scope
		if scope == "" {
			scope = "all-apis"
		}
		return "https://" + host + "/api/2.1/unity-catalog/iceberg-rest",
			iceberg.NewOAuthTokenSource(tokenURL, c.ClientID, c.ClientSecret, scope), headers, nil

	case "snowflake":
		host := c.URI
		if i := strings.Index(host, "://"); i >= 0 {
			host = host[i+3:]
		}
		host = strings.TrimSuffix(host, "/")
		if host == "" {
			return "", nil, nil, fmt.Errorf("snowflake catalog: uri (the account, https://<account>.snowflakecomputing.com) is required")
		}
		tokenURL := c.TokenURL
		if tokenURL == "" {
			tokenURL = "https://" + host + "/oauth/token"
		}
		if c.AccessToken != "" {
			return "https://" + host + "/api/iceberg/v1", iceberg.NewStaticTokenSource(c.AccessToken), headers, nil
		}
		if c.ClientID == "" || c.ClientSecret == "" {
			return "", nil, nil, fmt.Errorf("snowflake catalog: clientId and clientSecret (a security integration with OAuth), or accessToken")
		}
		scope := c.Scope
		if scope == "" && c.Warehouse != "" {
			// Snowflake scopes a token to a role, not a warehouse; the
			// config's warehouse is the catalog warehouse. A role named
			// as scope is how a token is narrowed.
			scope = c.Project // project doubles as the role for snowflake
		}
		return "https://" + host + "/api/iceberg/v1",
			iceberg.NewOAuthTokenSource(tokenURL, c.ClientID, c.ClientSecret, scope), headers, nil

	default: // rest, biglake
		switch strings.ToLower(c.Auth) {
		case "":
		case "none":
			if !strings.EqualFold(c.Kind, "rest") {
				return "", nil, nil, fmt.Errorf("%s catalog: auth none is for a rest catalog only", c.Kind)
			}
			if c.AccessToken != "" || c.ClientID != "" || c.ClientSecret != "" || c.ServiceAccountKey != "" {
				return "", nil, nil, fmt.Errorf("rest catalog %s: auth none, but credentials are given too", c.URI)
			}
			return c.URI, nil, headers, nil
		default:
			return "", nil, nil, fmt.Errorf("catalog %s: auth %q is not none (leave it out for the kind's own)", c.URI, c.Auth)
		}
		if strings.EqualFold(c.Kind, "rest") && c.AccessToken != "" {
			// A pre-minted bearer token: the deployment mints it out of
			// band and the replicator holds no client secret.
			return c.URI, iceberg.NewStaticTokenSource(c.AccessToken), headers, nil
		}
		if strings.EqualFold(c.Kind, "rest") && (c.ClientID != "") != (c.ClientSecret != "") {
			// Half a client credential is a typo or a secret that failed to
			// mount, not a request for Google tokens; falling through to
			// those surfaced as a 401 from a catalog that never saw the id.
			missing, given := "clientSecret", "clientId"
			if c.ClientID == "" {
				missing, given = given, missing
			}
			return "", nil, nil, fmt.Errorf("rest catalog %s: %s is required with %s", c.URI, missing, given)
		}
		if strings.EqualFold(c.Kind, "rest") && c.ClientID != "" && c.ClientSecret != "" {
			// A self-hosted REST catalog with the client-credentials grant:
			// Polaris, and any server that speaks RFC 6749 §4.4. The token
			// URL is the server's own, so it cannot be derived from a host.
			if c.TokenURL == "" {
				return "", nil, nil, fmt.Errorf("rest catalog %s: tokenUrl is required with clientId and clientSecret", c.URI)
			}
			return c.URI, iceberg.NewOAuthTokenSource(c.TokenURL, c.ClientID, c.ClientSecret, c.Scope), headers, nil
		}
		tokens, err := googleTokens(c.ServiceAccountKey)
		if err != nil {
			return "", nil, nil, err
		}
		if c.Project != "" {
			headers["x-goog-user-project"] = c.Project
		}
		uri := c.URI
		if uri == "" && strings.EqualFold(c.Kind, "biglake") {
			uri = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
		}
		return uri, tokens, headers, nil
	}
}

func (r *restSide) Tables(ctx context.Context, namespace string) ([]TableRef, error) {
	names, err := r.cat.ListTables(ctx, namespace)
	if err != nil {
		return nil, err
	}
	out := make([]TableRef, 0, len(names))
	for _, n := range names {
		loaded, err := r.cat.LoadTable(ctx, namespace, n)
		if err != nil {
			return nil, err
		}
		out = append(out, TableRef{Namespace: namespace, Name: n, MetadataLocation: loaded.MetadataLocation})
	}
	return out, nil
}

func (r *restSide) Load(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error) {
	loaded, err := r.cat.LoadTable(ctx, namespace, table)
	if err != nil {
		return nil, err
	}
	return loaded.Metadata, nil
}

func (r *restSide) EnsureNamespace(ctx context.Context, namespace string) error {
	return r.cat.EnsureNamespace(ctx, namespace)
}

func (r *restSide) Commit(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, metadataLocation, tableLocation string, isNew bool) error {
	if isNew {
		return r.cat.RegisterTable(ctx, namespace, table, metadataLocation)
	}
	if len(pending) == 0 {
		return nil
	}
	target, err := r.Load(ctx, namespace, table)
	if err != nil {
		return err
	}
	known := map[int]bool{}
	for _, raw := range target.Schemas {
		var probe struct {
			SchemaID int `json:"schema-id"`
		}
		if json.Unmarshal(raw, &probe) == nil {
			known[probe.SchemaID] = true
		}
	}
	updates := []map[string]any{}
	for _, s := range pending {
		if s.SchemaID != nil && !known[*s.SchemaID] {
			schema, err := src.SchemaByID(s.SchemaID)
			if err != nil {
				return err
			}
			rewritten, err := rw.RewriteJSON(schema)
			if err != nil {
				return err
			}
			var schemaDoc any
			if err := json.Unmarshal(rewritten, &schemaDoc); err != nil {
				return fmt.Errorf("schema %d: %w", *s.SchemaID, err)
			}
			updates = append(updates, map[string]any{"action": "add-schema", "schema": schemaDoc})
			updates = append(updates, map[string]any{"action": "set-current-schema", "schema-id": -1})
			known[*s.SchemaID] = true
		}
		manifestList, err := rw.Apply(s.ManifestList)
		if err != nil {
			return err
		}
		snapDoc := map[string]any{
			"snapshot-id": s.ID, "sequence-number": s.SequenceNumber, "timestamp-ms": s.TimestampMS,
			"manifest-list": manifestList, "summary": s.Summary,
		}
		if s.ParentID != nil {
			snapDoc["parent-snapshot-id"] = *s.ParentID
		}
		if s.SchemaID != nil {
			snapDoc["schema-id"] = *s.SchemaID
		}
		updates = append(updates, map[string]any{"action": "add-snapshot", "snapshot": snapDoc})
	}
	updates = append(updates, map[string]any{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": src.CurrentSnapshotID})
	_, err = r.cat.CommitUpdates(ctx, namespace, table, nil, updates)
	return err
}
