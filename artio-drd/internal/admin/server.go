package admin

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

type Health struct {
	HARole      string `json:"haRole"`
	Phase       string `json:"phase"`
	ZKConnected bool   `json:"zkConnected"`
	// ACIDExcludedTables names the Hive transactional tables this daemon has
	// withheld from replication since it started, as db.table.
	ACIDExcludedTables []string `json:"acidExcludedTables,omitempty"`
}

type Watermarks struct {
	LastHDFSTxID   int64     `json:"hdfsTxId"`
	LastHMSEventID int64     `json:"hmsEventId"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

type SnapshotProvider interface {
	Health() Health
	Watermarks() (Watermarks, error)
}

// ReadinessSource is the optional per-dataset recovery-readiness report. A
// provider that implements it gets GET /admin/readiness: 200 when the stream
// is caught up and every critical dataset is ready, 503 otherwise — so a load
// balancer or a promotion script can gate on the status alone — with the full
// report, blockers and their actions, as the body either way.
type ReadinessSource interface {
	// Readiness returns the report (JSON-encodable) and its overall verdict.
	Readiness() (report any, ready bool, err error)
}

// MetricsSource renders Prometheus exposition text. Optional: when nil, no
// /metrics endpoint is registered at all, so a scrape fails loudly with 404
// rather than reporting an empty — and therefore healthy-looking — target.
type MetricsSource interface {
	Write(*strings.Builder)
}

type Server struct {
	httpServer *http.Server
	listener   net.Listener
	closeOnce  sync.Once
}

func Start(address string, provider SnapshotProvider) (*Server, error) {
	return StartWithMetrics(address, provider, nil)
}

func StartWithMetrics(address string, provider SnapshotProvider, metrics MetricsSource) (*Server, error) {
	if provider == nil {
		return nil, errors.New("admin snapshot provider is required")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	if metrics != nil {
		mux.HandleFunc("/metrics", func(writer http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodGet {
				writer.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			var body strings.Builder
			metrics.Write(&body)
			writer.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			writer.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(writer, body.String()) // nosemgrep: go.lang.security.audit.xss.no-io-writestring-to-responsewriter.no-io-writestring-to-responsewriter -- Prometheus text exposition served as text/plain, not HTML
		})
	}

	mux.HandleFunc("/health", func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet {
			writeJSON(writer, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		health := provider.Health()
		status := http.StatusOK
		if !health.ZKConnected || health.Phase != "LIVE" {
			status = http.StatusServiceUnavailable
		}
		writeJSON(writer, status, health)
	})
	mux.HandleFunc("/admin/watermark", func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet {
			writeJSON(writer, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
			return
		}
		watermarks, err := provider.Watermarks()
		if err != nil {
			writeJSON(writer, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(writer, http.StatusOK, watermarks)
	})

	if readiness, ok := provider.(ReadinessSource); ok {
		mux.HandleFunc("/admin/readiness", func(writer http.ResponseWriter, request *http.Request) {
			if request.Method != http.MethodGet {
				writeJSON(writer, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
				return
			}
			report, ready, err := readiness.Readiness()
			if err != nil {
				writeJSON(writer, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
				return
			}
			status := http.StatusOK
			if !ready {
				status = http.StatusServiceUnavailable
			}
			writeJSON(writer, status, report)
		})
	}

	server := &Server{
		httpServer: &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second},
		listener:   listener,
	}
	go func() {
		_ = server.httpServer.Serve(listener)
	}()
	return server, nil
}

func (server *Server) Address() string {
	return server.listener.Addr().String()
}

func (server *Server) Close() error {
	var err error
	server.closeOnce.Do(func() {
		err = server.httpServer.Close()
	})
	return err
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}
