package main

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"tkalus.dev/paperstraw/internal/server"
)

var errGRPCMaxStreams = errors.New("grpc-max-streams must be between 1 and 256")

const (
	defaultSessionTTL      = 10 * time.Minute
	defaultRequestTimeout  = 90 * time.Second
	defaultBodyLimit       = 10 << 20
	defaultPingInterval    = 25 * time.Second
	defaultPongTimeout     = 10 * time.Second
	defaultAuthWindow      = 30 * time.Second
	defaultAuthSkewWindows = 1
	defaultGRPCMaxStreams  = 128
)

func newServerCommand() *cobra.Command {
	settings := newSettings()
	cmd := newCommand()
	cmd.Use = "server"
	cmd.Short = "Run the public tunnel server"
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return runServer(cmd, settings, args)
	}

	flags := cmd.Flags()
	flags.String("public-url", "", "public URL")
	flags.String("auth-seed", "", "auth seed literal or file:<path>")
	flags.String("listen", "127.0.0.1:3000", "listen address")
	flags.Duration("session-ttl", defaultSessionTTL, "session ttl")
	flags.Duration("request-timeout", defaultRequestTimeout, "request timeout")
	flags.Int("grpc-max-streams", defaultGRPCMaxStreams, "maximum concurrent gRPC streams (1-256)")
	flags.Duration("grpc-stream-timeout", 0, "maximum gRPC stream lifetime, 0 disables")
	flags.Duration("grpc-idle-timeout", 0, "maximum gRPC stream idle time, 0 disables")
	flags.Int64("max-request-body-bytes", defaultBodyLimit, "max request body bytes")
	flags.Int64("max-response-body-bytes", defaultBodyLimit, "max response body bytes")
	flags.Duration("ws-ping-interval", defaultPingInterval, "websocket ping interval")
	flags.Duration("ws-pong-timeout", defaultPongTimeout, "websocket pong timeout")
	flags.Duration("auth-window", defaultAuthWindow, "auth window")
	flags.Int("auth-skew-windows", defaultAuthSkewWindows, "auth skew windows")
	flags.Bool("auto-https", false, "automatic HTTPS")
	flags.String("acme-cache-dir", "./acme-cache", "ACME cache dir")
	flags.String("acme-email", "", "ACME email")
	flags.String("log-level", "info", "log level")

	serverFlagKeys := []string{
		"public-url",
		"auth-seed",
		"listen",
		"session-ttl",
		"request-timeout",
		"grpc-max-streams",
		"grpc-stream-timeout",
		"grpc-idle-timeout",
		"max-request-body-bytes",
		"max-response-body-bytes",
		"ws-ping-interval",
		"ws-pong-timeout",
		"auth-window",
		"auth-skew-windows",
		"auto-https",
		"acme-cache-dir",
		"acme-email",
		"log-level",
	}
	for _, key := range serverFlagKeys {
		err := bindFlag(settings, cmd, key)
		if err != nil {
			panic(fmt.Sprintf("bind server flag %s: %v", key, err))
		}
	}

	return cmd
}

func newSettings() *viper.Viper {
	settings := viper.New()
	settings.SetEnvPrefix("PAPERSTRAW")
	settings.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
	settings.AutomaticEnv()

	return settings
}

func runServer(cmd *cobra.Command, settings *viper.Viper, _ []string) error {
	if settings.GetBool("auto-https") {
		return errAutoHTTPSUnimplemented
	}

	if settings.GetInt("grpc-max-streams") < 1 || settings.GetInt("grpc-max-streams") > 256 {
		return errGRPCMaxStreams
	}

	cfg := server.Config{
		Listen:               settings.GetString("listen"),
		PublicURL:            settings.GetString("public-url"),
		AuthSeed:             settings.GetString("auth-seed"),
		SessionTTL:           settings.GetDuration("session-ttl"),
		RequestTimeout:       settings.GetDuration("request-timeout"),
		GRPCMaxStreams:       settings.GetInt("grpc-max-streams"),
		GRPCStreamTimeout:    settings.GetDuration("grpc-stream-timeout"),
		GRPCIdleTimeout:      settings.GetDuration("grpc-idle-timeout"),
		MaxRequestBodyBytes:  settings.GetInt64("max-request-body-bytes"),
		MaxResponseBodyBytes: settings.GetInt64("max-response-body-bytes"),
		WSPingInterval:       settings.GetDuration("ws-ping-interval"),
		WSPongTimeout:        settings.GetDuration("ws-pong-timeout"),
		AuthWindow:           settings.GetDuration("auth-window"),
		AuthSkewWindows:      settings.GetInt("auth-skew-windows"),
		Log:                  nil,
	}
	if cfg.PublicURL == "" || cfg.AuthSeed == "" {
		return errServerFlagsRequired
	}

	tunnel, err := server.New(cfg)
	if err != nil {
		return fmt.Errorf("create server: %w", err)
	}

	err = tunnel.Run(cmd.Context())
	if err != nil {
		return fmt.Errorf("run server: %w", err)
	}

	return nil
}
