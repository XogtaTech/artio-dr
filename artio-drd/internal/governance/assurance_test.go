package governance

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (function roundTripFunc) Do(request *http.Request) (*http.Response, error) {
	return function(request)
}

func TestCheckRequiresHealthyFleetAndActiveLeader(t *testing.T) {
	client := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		role := "PASSIVE"
		if strings.Contains(request.URL.Host, "active") {
			role = "ACTIVE"
		}
		body := `{"haRole":"` + role + `","phase":"LIVE","zkConnected":true}`
		return response(http.StatusOK, body), nil
	})

	result := Check(context.Background(), client,
		[]string{"http://active:8080/health", "http://passive:8080/health"},
		time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC))

	if !result.Healthy {
		t.Fatalf("healthy fleet failed assurance: %s", result.Reason)
	}
	if len(result.Checks) != 2 {
		t.Fatalf("checks = %d, want 2", len(result.Checks))
	}
}

func TestCheckFailsWhenNoActiveLeaderExists(t *testing.T) {
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return response(http.StatusOK,
			`{"haRole":"PASSIVE","phase":"LIVE","zkConnected":true}`), nil
	})

	result := Check(context.Background(), client, []string{"http://passive:8080/health"}, time.Now())

	if result.Healthy || result.Reason != "no active daemon leader reported" {
		t.Fatalf("result = %+v", result)
	}
}

func TestCredentialBearingEndpointIsRejectedAndRedacted(t *testing.T) {
	result := Check(context.Background(), roundTripFunc(nil),
		[]string{"https://user:secret@active.example/health"}, time.Now())

	if result.Healthy {
		t.Fatal("credential-bearing endpoint passed assurance")
	}
	if strings.Contains(result.Checks[0].Endpoint, "secret") {
		t.Fatalf("credential leaked in endpoint: %s", result.Checks[0].Endpoint)
	}
}

func response(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
	}
}
