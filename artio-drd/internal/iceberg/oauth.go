package iceberg

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// oauthTokenSource mints bearer tokens with the client-credentials grant,
// RFC 6749 §4.4, and refreshes them before they expire. It is the
// authentication Databricks Unity Catalog, Snowflake's Iceberg REST
// endpoint, and Polaris all accept, so one source serves the three instead
// of one per vendor. The client secret travels only in the token request
// body, never a URL, and is never logged.
type oauthTokenSource struct {
	// TokenURL is the provider's token endpoint:
	// https://<databricks-host>/oidc/v1/token,
	// https://<account>.snowflakecomputing.com/oauth/token,
	// or a Polaris deployment's /api/catalog/v1/oauth/tokens.
	TokenURL     string
	ClientID     string
	ClientSecret string
	// Scope is optional; Databricks wants "all-apis" (or "sql" for
	// warehouse-only), Snowflake a role scope like
	// "snowflake:role:<role>", Polaris PRINCIPAL_ROLE:<role>.
	Scope string

	HTTP *http.Client

	mu      sync.Mutex
	token   string
	expires time.Time
}

// NewOAuthTokenSource builds the client-credentials source.
func NewOAuthTokenSource(tokenURL, clientID, clientSecret, scope string) TokenSource {
	return &oauthTokenSource{
		TokenURL: tokenURL, ClientID: clientID, ClientSecret: clientSecret, Scope: scope,
	}
}

func (s *oauthTokenSource) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Refresh a minute early: a token that expires mid-request is harder to
	// diagnose than one refreshed slightly often.
	if s.token != "" && time.Now().Before(s.expires.Add(-time.Minute)) {
		return s.token, nil
	}
	form := url.Values{
		"grant_type":    []string{"client_credentials"},
		"client_id":     []string{s.ClientID},
		"client_secret": []string{s.ClientSecret},
	}
	if s.Scope != "" {
		form.Set("scope", s.Scope)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.TokenURL,
		strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("oauth token: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	client := s.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second, Transport: proxyenv.Transport()}
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("oauth token: %w", err)
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		// The error body may echo a malformed request, but never the
		// secret: the form went out, nothing of it comes back.
		return "", fmt.Errorf("oauth token: %s: %s", resp.Status,
			strings.TrimSpace(string(payload)))
	}
	var doc struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
		TokenType   string `json:"token_type"`
	}
	if err := json.Unmarshal(payload, &doc); err != nil {
		return "", fmt.Errorf("oauth token: response: %w", err)
	}
	if doc.AccessToken == "" {
		return "", fmt.Errorf("oauth token: response carries no access_token")
	}
	s.token = doc.AccessToken
	s.expires = time.Now().Add(time.Duration(doc.ExpiresIn) * time.Second)
	if s.expires.IsZero() {
		// No expiry advertised: re-mint every ten minutes rather than
		// trusting it forever.
		s.expires = time.Now().Add(10 * time.Minute)
	}
	return s.token, nil
}

// staticTokenSource answers one token for every request: an access token an
// operator minted out of band, for catalogs whose client-credentials flow
// the deployment does not want the replicator to hold.
type staticTokenSource struct{ token string }

// NewStaticTokenSource wraps a pre-minted bearer token.
func NewStaticTokenSource(token string) TokenSource {
	return &staticTokenSource{token: token}
}

func (s *staticTokenSource) Token(context.Context) (string, error) {
	return s.token, nil
}
