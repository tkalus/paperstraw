package main

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"tkalus.dev/paperstraw/internal/client"
)

const (
	defaultConnectTimeout     = 10 * time.Second
	defaultReconnectMinDelay  = time.Second
	defaultReconnectMaxDelay  = 30 * time.Second
	defaultConflictRetryDelay = time.Minute
)

func newClientCommand() *cobra.Command {
	settings := newSettings()
	cmd := newCommand()
	cmd.Use = "client"
	cmd.Short = "Run the local tunnel client"
	cmd.Args = cobra.NoArgs
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return runClient(cmd, settings, args)
	}

	flags := cmd.Flags()
	flags.String("server", "", "server URL")
	flags.String("port", "", "local HTTP origin port on 127.0.0.1")
	flags.String("upstream-url", "", "explicit upstream URL for non-localhost origins")
	flags.String("auth-seed", "", "auth seed literal or file:<path>")
	flags.Duration("connect-timeout", defaultConnectTimeout, "connect timeout")
	flags.Duration("request-timeout", defaultRequestTimeout, "request timeout")
	flags.Int("grpc-max-streams", defaultGRPCMaxStreams, "maximum concurrent gRPC streams (1-256)")
	flags.Duration("grpc-stream-timeout", 0, "maximum gRPC stream lifetime, 0 disables")
	flags.Duration("grpc-idle-timeout", 0, "maximum gRPC stream idle time, 0 disables")
	flags.Int64("max-response-body-bytes", defaultBodyLimit, "max response body bytes")
	flags.Duration("reconnect-min-delay", defaultReconnectMinDelay, "reconnect min delay")
	flags.Duration("reconnect-max-delay", defaultReconnectMaxDelay, "reconnect max delay")
	flags.Duration("conflict-retry-delay", defaultConflictRetryDelay, "conflict retry delay")
	flags.Bool("preserve-host", false, "preserve public Host header")
	flags.Duration("ws-ping-interval", defaultPingInterval, "websocket ping interval")
	flags.Int("telemetry-port", 0, "local telemetry web page port, disabled when 0")
	flags.String("log-level", "info", "log level")

	clientFlagKeys := []string{
		"server",
		"port",
		"upstream-url",
		"auth-seed",
		"connect-timeout",
		"request-timeout",
		"grpc-max-streams",
		"grpc-stream-timeout",
		"grpc-idle-timeout",
		"max-response-body-bytes",
		"reconnect-min-delay",
		"reconnect-max-delay",
		"conflict-retry-delay",
		"preserve-host",
		"ws-ping-interval",
		"telemetry-port",
		"log-level",
	}
	for _, key := range clientFlagKeys {
		err := bindFlag(settings, cmd, key)
		if err != nil {
			panic(fmt.Sprintf("bind client flag %s: %v", key, err))
		}
	}

	return cmd
}

func runClient(cmd *cobra.Command, settings *viper.Viper, _ []string) error {
	if settings.GetInt("grpc-max-streams") < 1 || settings.GetInt("grpc-max-streams") > 256 {
		return errGRPCMaxStreams
	}

	cfg := client.Config{
		Server:               settings.GetString("server"),
		Port:                 settings.GetString("port"),
		UpstreamURL:          settings.GetString("upstream-url"),
		AuthSeed:             settings.GetString("auth-seed"),
		ConnectTimeout:       settings.GetDuration("connect-timeout"),
		RequestTimeout:       settings.GetDuration("request-timeout"),
		GRPCMaxStreams:       settings.GetInt("grpc-max-streams"),
		GRPCStreamTimeout:    settings.GetDuration("grpc-stream-timeout"),
		GRPCIdleTimeout:      settings.GetDuration("grpc-idle-timeout"),
		GRPCRootCAs:          nil,
		HTTPClient:           nil,
		MaxResponseBodyBytes: settings.GetInt64("max-response-body-bytes"),
		ReconnectMinDelay:    settings.GetDuration("reconnect-min-delay"),
		ReconnectMaxDelay:    settings.GetDuration("reconnect-max-delay"),
		ConflictRetryDelay:   settings.GetDuration("conflict-retry-delay"),
		WSPingInterval:       settings.GetDuration("ws-ping-interval"),
		TelemetryPort:        settings.GetInt("telemetry-port"),
		PreserveHost:         settings.GetBool("preserve-host"),
		Log:                  nil,
	}
	if cfg.Server == "" || (cfg.Port == "" && cfg.UpstreamURL == "") || cfg.AuthSeed == "" {
		return errClientFlagsRequired
	}

	tunnel, err := client.New(cfg)
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}

	err = tunnel.Run(cmd.Context())
	if err != nil {
		return fmt.Errorf("run client: %w", err)
	}

	return nil
}
