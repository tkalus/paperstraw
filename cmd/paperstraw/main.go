package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	cmd := newRootCommand()

	err := cmd.ExecuteContext(ctx)
	if err != nil {
		stop()
		slog.ErrorContext(ctx, "failed", "error", err)
		os.Exit(1)
	}

	stop()
}
