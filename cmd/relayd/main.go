// Command relayd runs the phase-0 relay: a WebSocket gateway in front of the
// in-memory log. No auth, no persistence, no TLS by default — loopback only.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Advaith04/McSpidey-1610/internal/relay"
	"github.com/Advaith04/McSpidey-1610/internal/wsapi"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "relayd:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		addr       = flag.String("addr", "127.0.0.1:8080", "listen address (loopback by default; no auth)")
		retention  = flag.Duration("retention", 7*24*time.Hour, "how long messages stay readable")
		maxFrame   = flag.Int64("max-frame", 1<<20, "max WebSocket frame size in bytes")
		maxPayload = flag.Int("max-payload", 64<<10, "max envelope payload in bytes")
		rate       = flag.Float64("rate", 20, "sustained sends per second per device")
		burst      = flag.Float64("burst", 50, "send burst per device")
		serverID   = flag.String("server-id", "", "server id reported in Welcome")
		certFile   = flag.String("tls-cert", "", "TLS certificate (both cert and key enable TLS)")
		keyFile    = flag.String("tls-key", "", "TLS private key")
		logLevel   = flag.String("log-level", "info", "debug|info|warn|error")
	)
	flag.Parse()

	level, err := parseLevel(*logLevel)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	id := *serverID
	if id == "" {
		host, _ := os.Hostname()
		id = "relayd@" + host
	}

	srv := wsapi.New(wsapi.Config{
		Relay: relay.New(relay.Config{
			Retention:  *retention,
			MaxPayload: *maxPayload,
		}),
		ServerID:   id,
		Logger:     logger,
		MaxFrame:   *maxFrame,
		RatePerSec: *rate,
		RateBurst:  *burst,
	})

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("listening", "addr", *addr, "retention", retention.String(), "server_id", id)
		if *certFile != "" && *keyFile != "" {
			errCh <- httpSrv.ListenAndServeTLS(*certFile, *keyFile)
			return
		}
		errCh <- httpSrv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func parseLevel(s string) (slog.Level, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(s)); err != nil {
		return 0, fmt.Errorf("invalid log level %q: %w", s, err)
	}
	return l, nil
}
