package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/akkio-inc/igloo/internal/gateway"
)

// serveGateway runs the scale-to-zero gateway in front of Igloo.
func serveGateway() error {
	cfg, err := gateway.LoadConfig(os.LookupEnv)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(os.Getenv("IGLOO_LOG_LEVEL"))); err != nil && os.Getenv("IGLOO_LOG_LEVEL") != "" {
		return fmt.Errorf("IGLOO_LOG_LEVEL: %w", err)
	}
	log := logTo(os.Getenv("IGLOO_LOG_FORMAT"), level)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	compute, err := gateway.NewCompute(ctx, cfg)
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), logDropped())
	gw := gateway.New(gateway.Options{
		Backend:          cfg.Backend,
		ConsoleBackend:   cfg.ConsoleBackend,
		FlightBackend:    cfg.FlightBackend,
		IcebergBackend:   cfg.IcebergBackend,
		ActivityURL:      cfg.ActivityURL,
		SuspendAfter:     cfg.SuspendAfter,
		ResumeTimeout:    cfg.ResumeTimeout,
		FirstByteTimeout: cfg.FirstByteTimeout,
		MaxWaiting:       cfg.MaxWaiting,
		Compute:          compute,
		Metrics:          gateway.NewMetrics(reg),
		Log:              log,
	})

	frontends := newServers()
	add := func(name, addr string, serve func(context.Context, net.Listener) error) *endpoint {
		return frontends.add(name, addr, func(ln net.Listener) error { return serve(ctx, ln) })
	}
	sql := add("sql", cfg.ListenAddr, gw.Serve)
	if cfg.ConsoleBackend != "" {
		add("console", cfg.ConsoleListenAddr, gw.ServeConsole)
	}
	if cfg.FlightBackend != "" {
		add("flight sql", cfg.FlightListenAddr, gw.ServeFlight)
	}
	if cfg.IcebergBackend != "" {
		add("iceberg", cfg.IcebergListenAddr, gw.ServeIceberg)
	}
	if cfg.HTTPAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprintln(w, "ok") })
		mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		frontends.addHTTP("http", newHealthHTTPServer(cfg.HTTPAddr, mux))
	}
	if err = frontends.start(); err == nil {
		log.Info("igloo gateway is ready", "sql", sql.addr, "backend", cfg.Backend,
			"console_backend", cfg.ConsoleBackend, "flight_backend", cfg.FlightBackend, "iceberg_backend", cfg.IcebergBackend,
			"compute", cfg.Compute, "suspend_after", cfg.SuspendAfter, "activity", cfg.ActivityURL)
		select {
		case err = <-frontends.errc:
		case <-ctx.Done():
		}
	}
	// Every gateway listener needs cancellation, even if only one failed.
	stop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, frontends.shutdown(shutdownCtx))
}
