package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/xogtatech/artio-dr/artio-drd/internal/admin"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
)

// adminSecurity turns artio.dr.admin into the listener's TLS and bearer
// token. The token file must be readable by its owner only.
func adminSecurity(config daemonconfig.AdminConfig) (admin.Options, error) {
	var options admin.Options
	if config.TokenFile != "" {
		token, err := secretenv.ReadFile(config.TokenFile)
		if err != nil {
			return admin.Options{}, fmt.Errorf("admin token: %w", err)
		}
		if len(token) == 0 {
			return admin.Options{}, fmt.Errorf("admin token file %s is empty", config.TokenFile)
		}
		options.Token = token
	}
	if !config.TLS.Enabled() {
		return options, nil
	}
	certificate, err := tls.LoadX509KeyPair(config.TLS.CertFile, config.TLS.KeyFile)
	if err != nil {
		return admin.Options{}, fmt.Errorf("admin TLS certificate: %w", err)
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}}
	if config.TLS.ClientCAFile != "" {
		pem, err := os.ReadFile(config.TLS.ClientCAFile) // #nosec G304 -- operator configuration
		if err != nil {
			return admin.Options{}, fmt.Errorf("admin client CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return admin.Options{}, fmt.Errorf("admin client CA %s holds no PEM certificate", config.TLS.ClientCAFile)
		}
		tlsConfig.ClientCAs = pool
		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
	}
	options.TLS = tlsConfig
	return options, nil
}
