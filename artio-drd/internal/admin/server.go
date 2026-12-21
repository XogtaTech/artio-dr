package admin

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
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
// is caught up and every declared dataset is ready, 503 otherwise — so a load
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
	scheme     string
}

// Options secure the listener. On loopback both may be left empty: the API
// is open to local processes. Off loopback, TLS is required, and so is client
// authentication — a bearer token, or a TLS config that requires and verifies
// client certificates — or Start refuses to listen.
type Options struct {
	// TLS, when set, serves https. ClientAuth RequireAndVerifyClientCert
	// makes it mutual TLS.
	TLS *tls.Config
	// Token, when set, is the bearer token every request must present.
	Token []byte
}

func (options Options) mutualTLS() bool {
	return options.TLS != nil && options.TLS.ClientAuth == tls.RequireAndVerifyClientCert
}

func Start(address string, provider SnapshotProvider) (*Server, error) {
	return StartWithOptions(address, provider, nil, Options{})
}

func StartWithMetrics(address string, provider SnapshotProvider, metrics MetricsSource) (*Server, error) {
	return StartWithOptions(address, provider, metrics, Options{})
}

// exposed reports whether address listens beyond loopback: an empty host,
// an unspecified address, or anything but localhost and 127.0.0.0/8 or ::1.
func exposed(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return true
	}
	return !linkpolicy.IsLoopbackHost(host)
}

// StartWithOptions starts the admin API with the given security.
func StartWithOptions(address string, provider SnapshotProvider, metrics MetricsSource, options Options) (*Server, error) {
	if provider == nil {
		return nil, errors.New("admin snapshot provider is required")
	}
	if exposed(address) && (options.TLS == nil || (len(options.Token) == 0 && !options.mutualTLS())) {
		return nil, fmt.Errorf("refusing to serve the admin API on %s without TLS and client authentication: "+
			"configure a certificate and a bearer token file or mutual TLS, or bind loopback", address)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	scheme := "http"
	if options.TLS != nil {
		config := options.TLS.Clone()
		if config.MinVersion < tls.VersionTLS12 {
			config.MinVersion = tls.VersionTLS12
		}
		listener = tls.NewListener(listener, config)
		scheme = "https"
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

	var handler http.Handler = mux
	if len(options.Token) > 0 {
		handler = requireToken(options.Token, mux)
	}
	server := &Server{
		httpServer: &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second},
		listener:   listener,
		scheme:     scheme,
	}
	go func() {
		_ = server.httpServer.Serve(listener)
	}()
	return server, nil
}

func (server *Server) Address() string {
	return server.listener.Addr().String()
}

// URL is the listener's base URL, http or https.
func (server *Server) URL() string {
	return server.scheme + "://" + server.Address()
}

// requireToken answers 401 to any request without the bearer token. The
// comparison is of SHA-256 digests in constant time, so neither the token's
// length nor its prefix leaks through timing.
func requireToken(token []byte, next http.Handler) http.Handler {
	want := sha256.Sum256(token)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		presented, ok := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
		got := sha256.Sum256([]byte(strings.TrimSpace(presented)))
		if !ok || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			writer.Header().Set("WWW-Authenticate", `Bearer realm="artio-drd"`)
			writeJSON(writer, http.StatusUnauthorized, map[string]string{"error": "admin token required"})
			return
		}
		next.ServeHTTP(writer, request)
	})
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
