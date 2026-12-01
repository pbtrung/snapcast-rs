package main

import (
	"fmt"
	"runtime"
	"strconv"
	"unsafe"

	"github.com/gen2brain/malgo"
)

type audioDevice struct {
	options options
	play    *playout
	context *malgo.AllocatedContext
	device  *malgo.Device
}

func (a *audioDevice) open() error {
	backends := []malgo.Backend{
		malgo.BackendWasapi, malgo.BackendDsound, malgo.BackendWinmm,
		malgo.BackendCoreaudio, malgo.BackendSndio, malgo.BackendAudio4,
		malgo.BackendOss, malgo.BackendPulseaudio, malgo.BackendAlsa,
		malgo.BackendJack, malgo.BackendAaudio, malgo.BackendOpensl,
	}
	if a.options.headless {
		backends = []malgo.Backend{malgo.BackendNull}
	}
	ctx, err := malgo.InitContext(backends, malgo.ContextConfig{}, nil)
	if err == nil {
		a.context = ctx
	}
	return err
}

func (a *audioDevice) list() error {
	devices, err := a.context.Devices(malgo.Playback)
	if err != nil {
		return err
	}
	for i, device := range devices {
		if _, err := fmt.Printf("%d: %s\n", i, device.Name()); err != nil {
			return err
		}
	}
	return nil
}

func (a *audioDevice) stop() {
	if a.device != nil {
		a.device.Uninit()
		a.device = nil
	}
	a.play.reset(sampleFormat{})
}

func (a *audioDevice) close() {
	a.stop()
	if a.context != nil {
		_ = a.context.Uninit()
		a.context.Free()
		a.context = nil
	}
}

func (a *audioDevice) start(format sampleFormat) error {
	a.stop()
	a.play.reset(format)
	if a.context == nil {
		if err := a.open(); err != nil {
			return err
		}
	}
	return a.startDevice(format)
}

func (a *audioDevice) startDevice(format sampleFormat) error {
	var pin runtime.Pinner
	defer pin.Unpin()
	cfg, err := a.deviceConfig(format, &pin)
	if err != nil {
		return err
	}
	dev, err := malgo.InitDevice(a.context.Context, cfg, malgo.DeviceCallbacks{Data: a.render})
	if err != nil {
		return err
	}
	if err := dev.Start(); err != nil {
		dev.Uninit()
		return err
	}
	a.device = dev
	return nil
}

const periodMS = 10

func (a *audioDevice) deviceConfig(format sampleFormat, pin *runtime.Pinner) (malgo.DeviceConfig, error) {
	cfg := malgo.DefaultDeviceConfig(malgo.Playback)
	cfg.SampleRate = uint32(format.rate)
	cfg.Playback.Format = malgo.FormatF32
	cfg.Playback.Channels = uint32(format.channels)
	cfg.PeriodSizeInMilliseconds, cfg.Periods = periodMS, 2
	if name := a.options.soundcard; name != "" && name != "default" && !a.options.headless {
		dev, err := a.findDevice(name)
		if err != nil {
			return cfg, err
		}
		// miniaudio copies the device ID during initialization.
		pin.Pin(&dev.ID)
		cfg.Playback.DeviceID = unsafe.Pointer(&dev.ID)
	}
	return cfg, nil
}

func (a *audioDevice) findDevice(name string) (malgo.DeviceInfo, error) {
	devices, err := a.context.Devices(malgo.Playback)
	if err != nil {
		return malgo.DeviceInfo{}, err
	}
	for i, dev := range devices {
		if strconv.Itoa(i) == name || dev.Name() == name {
			return dev, nil
		}
	}
	return malgo.DeviceInfo{}, fmt.Errorf("playback device %q was not found", name)
}

func (a *audioDevice) render(out, _ []byte, frames uint32) {
	if frames > 0 {
		// miniaudio does not expose a device timestamp. Estimate one queued
		// period of output latency; --latency adds a device-specific correction.
		a.play.render(out, int(frames), nowMicros()+periodMS*1000)
	}
}
