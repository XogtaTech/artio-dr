package admin

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"
)

type staticProvider struct {
	health     Health
	watermarks Watermarks
}

func (provider staticProvider) Health() Health { return provider.health }
func (provider staticProvider) Watermarks() (Watermarks, error) {
	return provider.watermarks, nil
}

func TestServerExposesArtioOrchestraHealthAndHandoffWatermarks(t *testing.T) {
	updatedAt := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	server, err := Start("127.0.0.1:0", staticProvider{
		health:     Health{HARole: "ACTIVE", Phase: "LIVE", ZKConnected: true},
		watermarks: Watermarks{LastHDFSTxID: 41, LastHMSEventID: 17, UpdatedAt: updatedAt},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	healthResponse, err := http.Get("http://" + server.Address() + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer healthResponse.Body.Close()
	if healthResponse.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", healthResponse.StatusCode)
	}
	var health Health
	if err := json.NewDecoder(healthResponse.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	if health.HARole != "ACTIVE" || !health.ZKConnected {
		t.Fatalf("unexpected health: %#v", health)
	}

	watermarkResponse, err := http.Get("http://" + server.Address() + "/admin/watermark")
	if err != nil {
		t.Fatal(err)
	}
	defer watermarkResponse.Body.Close()
	var watermarks Watermarks
	if err := json.NewDecoder(watermarkResponse.Body).Decode(&watermarks); err != nil {
		t.Fatal(err)
	}
	if watermarks.LastHDFSTxID != 41 || watermarks.LastHMSEventID != 17 || !watermarks.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("unexpected watermarks: %#v", watermarks)
	}
}

func TestHealthIsUnavailableBeforeStateConnection(t *testing.T) {
	server, err := Start("127.0.0.1:0", staticProvider{health: Health{HARole: "PASSIVE", Phase: "STARTING"}})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	response, err := http.Get("http://" + server.Address() + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("health status = %d, want 503", response.StatusCode)
	}
}

type readinessProvider struct {
	staticProvider
	ready bool
	err   error
}

func (provider readinessProvider) Readiness() (any, bool, error) {
	return map[string]any{"ready": provider.ready}, provider.ready, provider.err
}

func TestReadinessStatusFollowsTheVerdict(t *testing.T) {
	for _, c := range []struct {
		provider SnapshotProvider
		want     int
	}{
		{readinessProvider{ready: true}, http.StatusOK},
		{readinessProvider{ready: false}, http.StatusServiceUnavailable},
		{readinessProvider{err: errors.New("ZooKeeper unavailable")}, http.StatusServiceUnavailable},
		{staticProvider{}, http.StatusNotFound}, // a provider without readiness has no endpoint
	} {
		server, err := Start("127.0.0.1:0", c.provider)
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.Get("http://" + server.Address() + "/admin/readiness")
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		_ = json.NewDecoder(response.Body).Decode(&body)
		response.Body.Close()
		server.Close()
		if response.StatusCode != c.want {
			t.Errorf("%T: status %d, want %d (%v)", c.provider, response.StatusCode, c.want, body)
		}
	}
}
