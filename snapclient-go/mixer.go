package main

import (
	"context"
	"fmt"
	"math"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type mixer struct {
	mode, control, curve string
	parameter            float64
	gain                 float32
}

func chooseMixer(opt options) (mixer, error) {
	mode, param, _ := strings.Cut(opt.mixer, ":")
	switch mode {
	case "none":
		return mixer{mode: mode, gain: 1}, nil
	case "hardware":
		if runtime.GOOS == "linux" && !opt.headless {
			return hardwareMixer(param)
		}
		logs.mixer.Warn("Using software mixer on this output")
	case "script":
		logs.mixer.Warn("Using software mixer for script mode")
	case "software":
		return softwareMixer(param), nil
	default:
		return mixer{}, fmt.Errorf("unknown mixer mode %q", mode)
	}
	return softwareMixer(""), nil
}

func softwareMixer(arg string) mixer {
	curve, raw, _ := strings.Cut(arg, ":")
	if curve != "poly" && curve != "exp" {
		curve = "exp"
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil || value <= 0 || math.IsInf(value, 0) || math.IsNaN(value) || (curve == "exp" && value == 1) {
		value = 10
		if curve == "poly" {
			value = 3
		}
	}
	return mixer{mode: "software", curve: curve, parameter: value, gain: 1}
}

func (m *mixer) apply(volume uint16, mute bool) {
	volume = min(volume, 100)
	switch m.mode {
	case "hardware":
		m.setHardware(volume, mute)
	case "software":
		value := float64(volume) / 100
		switch {
		case mute:
			m.gain = 0
		case m.curve == "poly":
			m.gain = float32(math.Pow(value, m.parameter))
		default:
			logBase := math.Log(m.parameter)
			m.gain = float32(math.Expm1(value*logBase) / math.Expm1(logBase))
		}
	}
}

func hardwareMixer(control string) (mixer, error) {
	if _, err := exec.LookPath("amixer"); err != nil {
		return mixer{}, fmt.Errorf("hardware mixer requires amixer: %w", err)
	}
	if control == "" {
		control = "Master"
		if _, err := amixer("sget", control); err != nil {
			out, _ := amixer("scontrols")
			if _, rest, ok := strings.Cut(string(out), "'"); ok {
				control, _, _ = strings.Cut(rest, "'")
			}
		}
	}
	return mixer{mode: "hardware", control: control, gain: 1}, nil
}

func (m *mixer) setHardware(volume uint16, mute bool) {
	out, err := amixer("sget", m.control)
	if err != nil {
		logs.mixer.Warn("Reading hardware mixer", "control", m.control, "error", err)
		return
	}
	level := fmt.Sprintf("%d%%", volume)
	args := []string{"-M", "sset", m.control}
	if strings.Contains(string(out), "pswitch") {
		args = append(args, level, switchState(mute))
	} else if mute {
		args = append(args, "0%")
	} else {
		args = append(args, level)
	}
	m.reportHardwareError(args)
}

func switchState(mute bool) string {
	if mute {
		return "mute"
	}
	return "unmute"
}

func (m *mixer) reportHardwareError(args []string) {
	if _, err := amixer(args...); err != nil {
		logs.mixer.Warn("Setting hardware mixer", "control", m.control, "error", err)
	}
}

func amixer(args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "amixer", args...).Output()
}
