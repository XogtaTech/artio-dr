package governance

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

type HTTPDoer interface {
	Do(request *http.Request) (*http.Response, error)
}

type ProbeResult struct {
	Endpoint   string          `json:"endpoint"`
	StatusCode int             `json:"status_code"`
	Healthy    bool            `json:"healthy"`
	Response   json.RawMessage `json:"response,omitempty"`
	Error      string          `json:"error,omitempty"`
	Active     bool            `json:"-"`
}

type Result struct {
	CheckedAt time.Time     `json:"checked_at"`
	Healthy   bool          `json:"healthy"`
	Reason    string        `json:"reason"`
	Checks    []ProbeResult `json:"checks"`
	// Proxy is the proxy the checks went through, as scheme://host:port
	// with any credentials replaced by REDACTED, or null for direct
	// connections.
	Proxy *string `json:"proxy"`
}

type healthResponse struct {
	HARole      string `json:"haRole"`
	Phase       string `json:"phase"`
	ZKConnected bool   `json:"zkConnected"`
}

func Check(ctx context.Context, client HTTPDoer, endpoints []string, now time.Time) Result {
	checks := make([]ProbeResult, 0, len(endpoints))
	for _, endpoint := range endpoints {
		checks = append(checks, probe(ctx, client, endpoint))
	}

	everyInstanceHealthy := len(checks) > 0
	activeInstancePresent := false
	for _, check := range checks {
		everyInstanceHealthy = everyInstanceHealthy && check.Healthy
		activeInstancePresent = activeInstancePresent || check.Active
	}
	healthy := everyInstanceHealthy && activeInstancePresent
	reason := "all instances healthy; active leader present"
	if !everyInstanceHealthy {
		reason = "one or more daemon instances are unhealthy"
	} else if !activeInstancePresent {
		reason = "no active daemon leader reported"
	}
	return Result{CheckedAt: now.UTC(), Healthy: healthy, Reason: reason, Checks: checks}
}

func probe(ctx context.Context, client HTTPDoer, endpoint string) ProbeResult {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return failedProbe("<invalid>", "health endpoint must be an HTTP(S) URL")
	}
	if parsed.User != nil {
		parsed.User = nil
		return failedProbe(parsed.String(), "health endpoint must not contain credentials")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		parsed.RawQuery = ""
		parsed.Fragment = ""
		return failedProbe(parsed.String(), "health endpoint must not contain a query or fragment")
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return failedProbe(endpoint, err.Error())
	}
	response, err := client.Do(request)
	if err != nil {
		return failedProbe(endpoint, err.Error())
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return failedProbe(endpoint, fmt.Sprintf("read health response: %v", err))
	}

	var health healthResponse
	if err := json.Unmarshal(payload, &health); err != nil {
		return failedProbe(endpoint, fmt.Sprintf("parse health response: %v", err))
	}
	healthy := response.StatusCode == http.StatusOK && health.ZKConnected && health.Phase != "STOPPING"
	return ProbeResult{
		Endpoint: endpoint, StatusCode: response.StatusCode, Healthy: healthy,
		Response: json.RawMessage(payload), Active: healthy && health.HARole == "ACTIVE",
	}
}

func failedProbe(endpoint, message string) ProbeResult {
	return ProbeResult{Endpoint: endpoint, Error: message}
}
