package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"

	"github.com/spf13/pflag"
)

const version = "0.99.20"

type options struct {
	hostID, soundcard, player, sampleformat, mixer, logsink, logfilter, user, daemon string
	metadataURL                                                                      string
	instance                                                                         uint32
	latency                                                                          int32
	list, version, headless                                                          bool
}

func cliFlags(opt *options) *pflag.FlagSet {
	fs := pflag.NewFlagSet("snapclient-go", pflag.ContinueOnError)
	fs.Usage = func() {
		if _, err := fmt.Fprintln(fs.Output(), "Usage: snapclient-go [options] tcp://host[:port] | ws://host[:port]"); err == nil {
			fs.PrintDefaults()
		}
	}
	fs.BoolVarP(&opt.version, "version", "v", false, "Print version")
	fs.Uint32VarP(&opt.instance, "instance", "i", 1, "Instance ID")
	fs.StringVar(&opt.hostID, "hostID", "", "Unique host ID (defaults to MAC address)")
	fs.BoolVarP(&opt.list, "list", "l", false, "List playback devices")
	fs.StringVarP(&opt.soundcard, "soundcard", "s", "default", "Playback device index or name")
	fs.Int32Var(&opt.latency, "latency", 0, "Additional output latency in milliseconds")
	fs.StringVar(&opt.sampleformat, "sampleformat", "", "Compatibility option for rate:bits:channels")
	fs.StringVar(&opt.player, "player", "", "Compatibility option for player name and parameters")
	fs.StringVar(&opt.mixer, "mixer", "software", "Mixer (software[:poly|exp[:parameter]], hardware[:control], script, none)")
	fs.StringVar(&opt.logsink, "logsink", "stdout", "Log sink (stdout, stderr, system, null, file:path)")
	fs.StringVar(&opt.logfilter, "logfilter", "*:info", "Log filter (tag:level[,tag:level])")
	addOutputFlags(fs, opt)
	return fs
}

func addOutputFlags(fs *pflag.FlagSet, opt *options) {
	fs.BoolVar(&opt.headless, "headless", false, "Use a silent output device to verify streaming")
	fs.StringVar(&opt.metadataURL, "metadata-url", "", "Track metadata HTTP URL (defaults to the server's /jsonrpc, or off)")
}

func parseOptions(args []string) (options, endpoint, error) {
	var opt options
	fs := cliFlags(&opt)
	addServiceFlags(fs, &opt)
	if err := fs.Parse(args); err != nil {
		return opt, endpoint{}, err
	}
	if opt.list || opt.version {
		return opt, endpoint{}, nil
	}
	if fs.NArg() != 1 {
		return opt, endpoint{}, errors.New("specify one server URL (see --help)")
	}
	target, err := parseClientEndpoint(opt, fs.Arg(0))
	return opt, target, err
}

func parseClientEndpoint(opt options, raw string) (endpoint, error) {
	if err := validateSampleFormat(opt.sampleformat); err != nil {
		return endpoint{}, err
	}
	target, err := parseEndpoint(raw)
	if err != nil {
		return endpoint{}, err
	}
	target.metadata, err = metadataAddress(target, opt.metadataURL)
	return target, err
}

func validateSampleFormat(format string) error {
	if format == "" {
		return nil
	}
	parts := strings.Split(format, ":")
	if len(parts) != 3 {
		return fmt.Errorf("invalid sample format %q", format)
	}
	for i, part := range parts {
		if part == "*" {
			continue
		}
		if _, err := strconv.ParseUint(part, 10, 32-min(i, 1)*16); err != nil {
			return fmt.Errorf("invalid sample format %q", format)
		}
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, pflag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	opt, target, err := parseOptions(args)
	if err != nil {
		return err
	}
	if opt.version {
		return printVersion()
	}
	logs, closeLog, err := setupLogs(opt)
	if err != nil {
		return err
	}
	defer closeLog()
	audio := audioDevice{options: opt, play: &playout{buffer: 1_000_000, gain: 1}}
	if opt.list {
		defer audio.close()
		return listAudio(&audio)
	}
	return runClient(args, opt, target, audio, logs)
}

func printVersion() error {
	_, err := fmt.Println("snapclient-go", version)
	return err
}

func listAudio(audio *audioDevice) error {
	if err := audio.open(); err != nil {
		return err
	}
	return audio.list()
}

func runClient(args []string, opt options, target endpoint, audio audioDevice, logs clientLogs) error {
	ctx, cancel := signal.NotifyContext(context.Background(), shutdownSignals()...)
	defer cancel()
	mix, err := chooseMixer(ctx, opt, logs.mixer)
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	parent, err := daemonize(args, opt, logs.controller)
	if parent || err != nil {
		return err
	}
	warnCompatibility(opt, logs)
	c := client{opt: opt, target: target, output: audio, mix: mix, logs: logs}
	defer c.output.close()
	err = c.run(ctx)
	c.notifyService("STOPPING=1")
	logs.controller.Info("Stopped", "rendered_frames", c.output.play.renderedFrames())
	return err
}

func warnCompatibility(opt options, logs clientLogs) {
	if opt.player != "" {
		logs.player.Warn("The output backend is selected automatically", "player", opt.player)
	}
	if opt.sampleformat != "" {
		logs.player.Warn("Playback uses the stream sample format", "sampleformat", opt.sampleformat)
	}
	if opt.user != "" {
		logs.controller.Warn("Daemon uses the current user", "requested_user", opt.user)
	}
}

func logWriter(sink string) (io.Writer, func(), error) {
	nop := func() {}
	switch sink {
	case "", "stdout":
		return os.Stdout, nop, nil
	case "stderr", "system":
		return os.Stderr, nop, nil
	case "null":
		return io.Discard, nop, nil
	}
	if path, ok := strings.CutPrefix(sink, "file:"); ok {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return nil, nop, err
		}
		return f, func() { _ = f.Close() }, nil
	}
	return nil, nop, fmt.Errorf("invalid log sink %q", sink)
}
