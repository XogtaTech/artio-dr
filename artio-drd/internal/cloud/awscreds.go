package cloud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// AWSCredentialsFromEnvironment resolves credentials for the two cases a
// static binary meets: keys given to the process, or the container credentials
// a pod is given — EKS Pod Identity sets AWS_CONTAINER_CREDENTIALS_FULL_URI
// with a token file, ECS sets the relative URI. No key in the cluster either
// way. IRSA is not covered: it sets AWS_WEB_IDENTITY_TOKEN_FILE and
// AWS_ROLE_ARN for an STS AssumeRoleWithWebIdentity call, which this does not
// make.
//
// The key ID is configuration and is read from AWS_ACCESS_KEY_ID. The secret
// key and session token are read through secretenv: from
// AWS_SECRET_ACCESS_KEY_FILE and AWS_SESSION_TOKEN_FILE, or from the plain
// variables only under -allow-env-secrets.
func AWSCredentialsFromEnvironment(ctx context.Context) (AWSCredentials, error) {
	if id := os.Getenv("AWS_ACCESS_KEY_ID"); id != "" {
		secret, err := secretenv.Get("AWS_SECRET_ACCESS_KEY")
		if err != nil {
			return AWSCredentials{}, fmt.Errorf("cloud: %w", err)
		}
		session, err := secretenv.Get("AWS_SESSION_TOKEN")
		if err != nil {
			return AWSCredentials{}, fmt.Errorf("cloud: %w", err)
		}
		return AWSCredentials{AccessKeyID: id, SecretAccessKey: secret, SessionToken: session}, nil
	}
	uri := os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI")
	if uri == "" {
		if rel := os.Getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"); rel != "" {
			uri = "http://169.254.170.2" + rel
		}
	}
	if uri == "" {
		return AWSCredentials{}, errors.New("cloud: no AWS credentials: set AWS_ACCESS_KEY_ID or run where a pod identity is attached")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil) // #nosec G704 -- the container-credentials endpoint the platform sets in the environment (ECS/EKS Pod Identity)
	if err != nil {
		return AWSCredentials{}, err
	}
	// EKS Pod Identity hands the token as AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE,
	// which is the file form secretenv reads; the plain variable is the
	// environment form and needs the opt-in.
	tok, err := secretenv.Get("AWS_CONTAINER_AUTHORIZATION_TOKEN")
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("cloud: container credentials token: %w", err)
	}
	if tok != "" {
		req.Header.Set("Authorization", strings.TrimSpace(tok))
	}
	// proxyenv keeps 169.254.170.2 (and Pod Identity's 169.254.170.23 and
	// fd00:ec2::23, and a loopback agent) direct whatever HTTPS_PROXY says:
	// the endpoint is on the node, and the token must not travel through a
	// proxy.
	resp, err := (&http.Client{Timeout: 10 * time.Second, Transport: proxyenv.Transport()}).Do(req) // #nosec G704 -- the container-credentials endpoint the platform sets in the environment (ECS/EKS Pod Identity)
	if err != nil {
		return AWSCredentials{}, fmt.Errorf("cloud: container credentials: %w", err)
	}
	defer resp.Body.Close()
	var parsed struct {
		AccessKeyID     string `json:"AccessKeyId"`
		SecretAccessKey string `json:"SecretAccessKey"`
		Token           string `json:"Token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil || parsed.AccessKeyID == "" {
		return AWSCredentials{}, fmt.Errorf("cloud: container credentials: %s", resp.Status)
	}
	return AWSCredentials{AccessKeyID: parsed.AccessKeyID, SecretAccessKey: parsed.SecretAccessKey, SessionToken: parsed.Token}, nil
}
