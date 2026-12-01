//go:build !unix

package main

import (
	"log/slog"
	"os"

	"github.com/spf13/pflag"
)

func addServiceFlags(*pflag.FlagSet, *options)                {}
func daemonize([]string, options, *slog.Logger) (bool, error) { return false, nil }
func shutdownSignals() []os.Signal                            { return []os.Signal{os.Interrupt} }
func notifyService(string) error                              { return nil }
