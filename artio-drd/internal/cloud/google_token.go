package cloud

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// GoogleTokenSource mints OAuth2 access tokens for a Google API from a
// service account's key, for any scope — the GCS client's own tokens are
// scoped to storage; a catalog (BigLake) wants the platform scope. Tokens
// are cached until a minute before they expire. With no key, the metadata
// server's token is used (a pod under Workload Identity, a VM).
type GoogleTokenSource struct {
	ServiceAccountJSON []byte
	Scope              string
	TokenEndpoint      string
	MetadataEndpoint   string
	HTTPClient         *http.Client

	once    sync.Once
	account *gcsServiceAccount
	initErr error

	mu     sync.Mutex
	token  string
	expiry time.Time
}

// Token returns a bearer token, minting one when the cached one is spent.
func (s *GoogleTokenSource) Token(ctx context.Context) (string, error) {
	s.once.Do(func() {
		if len(s.ServiceAccountJSON) > 0 {
			s.account, s.initErr = parseServiceAccount(s.ServiceAccountJSON)
		}
	})
	if s.initErr != nil {
		return "", s.initErr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token != "" && time.Now().Before(s.expiry) {
		return s.token, nil
	}
	client := s.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: time.Minute, Transport: proxyenv.Transport()}
	}
	var req *http.Request
	var err error
	if s.account != nil {
		endpoint := s.TokenEndpoint
		if endpoint == "" {
			endpoint = s.account.TokenURI
		}
		if endpoint == "" {
			endpoint = "https://oauth2.googleapis.com/token"
		}
		assertion, err := s.assertion(endpoint)
		if err != nil {
			return "", err
		}
		form := url.Values{
			"grant_type": []string{"urn:ietf:params:oauth:grant-type:jwt-bearer"},
			"assertion":  []string{assertion},
		}
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return "", fmt.Errorf("cloud: google token request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		endpoint := s.MetadataEndpoint
		if endpoint == "" {
			endpoint = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
		}
		req, err = http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return "", fmt.Errorf("cloud: google metadata token: %w", err)
		}
		req.Header.Set("Metadata-Flavor", "Google")
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("cloud: google token: %w", err)
	}
	defer resp.Body.Close()
	var parsed gcsTokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", fmt.Errorf("cloud: google token: %w", err)
	}
	if parsed.Error != "" {
		return "", fmt.Errorf("cloud: google token refused: %s: %s", parsed.Error, parsed.Description)
	}
	if parsed.AccessToken == "" {
		return "", fmt.Errorf("cloud: google token: none returned (%s)", resp.Status)
	}
	lifetime := time.Duration(parsed.ExpiresIn) * time.Second
	if lifetime > 2*time.Minute {
		lifetime -= time.Minute
	}
	s.token, s.expiry = parsed.AccessToken, time.Now().Add(lifetime)
	return s.token, nil
}

func (s *GoogleTokenSource) assertion(audience string) (string, error) {
	now := time.Now()
	scope := s.Scope
	if scope == "" {
		scope = "https://www.googleapis.com/auth/cloud-platform"
	}
	header := base64URL([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, err := json.Marshal(map[string]any{
		"iss": s.account.ClientEmail, "scope": scope, "aud": audience,
		"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(),
	})
	if err != nil {
		return "", fmt.Errorf("cloud: google assertion: %w", err)
	}
	signingInput := header + "." + base64URL(claims)
	sum := sha256.Sum256([]byte(signingInput))
	signature, err := rsa.SignPKCS1v15(rand.Reader, s.account.parsedKey, crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("cloud: google assertion: sign: %w", err)
	}
	return signingInput + "." + base64URL(signature), nil
}
