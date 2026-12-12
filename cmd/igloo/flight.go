package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"

	"github.com/akkio-inc/igloo/internal/flightsql"
	"github.com/akkio-inc/igloo/internal/pgwire"
)

// addFlight configures Arrow Flight SQL with the SQL port's certificate.
func (s *servers) addFlight(addr string, srv *pgwire.Server, tlsConfig *tls.Config, log *slog.Logger) error {
	fs, err := flightsql.New(flightsql.Options{SQL: srv, TLS: tlsConfig, Version: version, Log: log})
	if err != nil {
		return err
	}
	if tlsConfig == nil {
		log.Warn("Arrow Flight SQL is served without TLS; it accepts clients only at localhost until IGLOO_TLS_CERT_FILE and IGLOO_TLS_KEY_FILE are set")
	}
	s.add("flight sql", addr, fs.Serve)
	s.drains = append(s.drains, func(ctx context.Context) error {
		if err := fs.Shutdown(ctx); err != nil {
			// The deadline stops gRPC but can leave session cleanup in flight.
			return errors.Join(err, fs.Shutdown(context.Background()))
		}
		return nil
	})
	return nil
}
