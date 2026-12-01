//go:build unix

package main

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"

	"github.com/spf13/pflag"
)

func addServiceFlags(fs *pflag.FlagSet, opt *options) {
	fs.StringVarP(&opt.daemon, "daemon", "d", "", "Daemonize with optional priority (--daemon=-3)")
	fs.Lookup("daemon").NoOptDefVal = "-3"
	fs.StringVar(&opt.user, "user", "", "Compatibility option for the daemon user")
}

func daemonize(args []string, opt options, logger *slog.Logger) (bool, error) {
	if opt.daemon == "" {
		return false, nil
	}
	priority, err := strconv.Atoi(opt.daemon)
	if err != nil {
		return false, fmt.Errorf("invalid daemon priority")
	}
	if os.Getenv("SNAPCLIENT_GO_DAEMON") == "1" {
		if err := syscall.Setpriority(syscall.PRIO_PROCESS, 0, min(19, max(-20, priority))); err != nil {
			logger.Warn("Setting daemon priority", "error", err)
		}
		return false, nil
	}
	return true, startDaemon(args)
}

func startDaemon(args []string) error {
	path, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(path, args...)
	cmd.Env = append(os.Environ(), "SNAPCLIENT_GO_DAEMON=1")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	return cmd.Process.Release()
}

func shutdownSignals() []os.Signal {
	return []os.Signal{os.Interrupt, syscall.SIGTERM, syscall.SIGHUP}
}

func notifyService(message string) (err error) {
	path := os.Getenv("NOTIFY_SOCKET")
	if path == "" {
		return nil
	}
	deadline := time.Now().Add(100 * time.Millisecond)
	dialer := net.Dialer{Deadline: deadline}
	conn, err := dialer.Dial("unixgram", path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := conn.Close(); err == nil {
			err = closeErr
		}
	}()
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err = conn.Write([]byte(message))
	return err
}
