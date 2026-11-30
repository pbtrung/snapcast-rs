package main

import (
	"io"
	"log/slog"
	"strings"
)

var logs struct {
	controller, connection, stream, clock, player, mixer *slog.Logger
}

func setupLogs(opt options) (func(), error) {
	writer, closeLog, err := logWriter(opt.logsink)
	if err != nil {
		return closeLog, err
	}
	levels, valid := parseLogFilter(opt.logfilter)
	logs.controller = componentLog(writer, levels, "controller")
	logs.connection = componentLog(writer, levels, "connection")
	logs.stream = componentLog(writer, levels, "stream")
	logs.clock = componentLog(writer, levels, "timeprovider")
	logs.player = componentLog(writer, levels, "player")
	logs.mixer = componentLog(writer, levels, "mixer")
	if !valid {
		logs.controller.Warn("Invalid log filter, using *:info", "filter", opt.logfilter)
	}
	return closeLog, nil
}

func componentLog(w io.Writer, levels map[string]slog.Level, component string) *slog.Logger {
	level, ok := levels[component]
	if !ok {
		level = levels["*"]
	}
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level})).With("component", component)
}

func parseLogFilter(filter string) (map[string]slog.Level, bool) {
	levels := map[string]slog.Level{}
	for part := range strings.SplitSeq(filter, ",") {
		tag, name, ok := strings.Cut(part, ":")
		if !ok {
			tag, name = "*", tag
		}
		level, ok := logLevel(name)
		if !ok {
			return nil, false
		}
		levels[strings.ToLower(tag)] = level
	}
	return levels, true
}

func logLevel(name string) (slog.Level, bool) {
	switch name {
	case "trace":
		return slog.LevelDebug - 4, true
	case "debug":
		return slog.LevelDebug, true
	case "info", "notice":
		return slog.LevelInfo, true
	case "warn", "warning":
		return slog.LevelWarn, true
	case "error", "fatal":
		return slog.LevelError, true
	case "off":
		return slog.LevelError + 100, true
	}
	return 0, false
}
