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
)

// AWSCredentialsFromEnvironment resolves credentials for the two cases a
// static binary meets: keys in the environment, or the container credentials
// a pod is given — EKS Pod Identity sets AWS_CONTAINER_CREDENTIALS_FULL_URI
// with a token file, ECS sets the relative URI. No key in the cluster either
// way. IRSA is not covered: it sets AWS_WEB_IDENTITY_TOKEN_FILE and
// AWS_ROLE_ARN for an STS AssumeRoleWithWebIdentity call, which this does not
// make.
func AWSCredentialsFromEnvironment(ctx context.Context) (AWSCredentials, error) {
	if id := os.Getenv("AWS_ACCESS_KEY_ID"); id != "" {
		return AWSCredentials{AccessKeyID: id, SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), SessionToken: os.Getenv("AWS_SESSION_TOKEN")}, nil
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
	if err != nil {
		return AWSCredentials{}, err
	}
	if file := os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"); file != "" {
		tok, err := os.ReadFile(file)
		if err != nil {
			return AWSCredentials{}, fmt.Errorf("cloud: container credentials token: %w", err)
		}
		req.Header.Set("Authorization", strings.TrimSpace(string(tok)))
	} else if tok := os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN"); tok != "" {
		req.Header.Set("Authorization", tok)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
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
