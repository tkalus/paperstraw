package main

import (
	"fmt"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func newRootCommand() *cobra.Command {
	cmd := newCommand()
	cmd.Use = "paperstraw"
	cmd.Short = "Single-binary HTTP tunnel"
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.AddCommand(newServerCommand(), newClientCommand())

	return cmd
}

func newCommand() *cobra.Command {
	cmd := new(cobra.Command)

	return cmd
}

func bindFlag(settings *viper.Viper, cmd *cobra.Command, key string) error {
	err := settings.BindPFlag(key, cmd.Flags().Lookup(key))
	if err != nil {
		return fmt.Errorf("bind flag %s: %w", key, err)
	}

	return nil
}
