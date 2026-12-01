package main

import (
	"context"
	"fmt"
	"io"
	"time"
)

func (s *session) applySettings(ctx context.Context, body []byte) error {
	settings := serverSettings{Volume: 100}
	if err := decodeJSON(body, &settings); err != nil {
		return err
	}
	if s.settings == nil || s.settings.Volume != settings.Volume || s.settings.Muted != settings.Muted {
		s.mix.apply(ctx, s.logs.mixer, settings.Volume, settings.Muted)
		s.logs.mixer.Info("Volume changed", "volume", settings.Volume, "muted", settings.Muted)
		s.notifyService(fmt.Sprintf("STATUS=Volume: %d%% (muted: %t)", settings.Volume, settings.Muted))
	}
	if s.settings == nil || *s.settings != settings {
		s.logs.controller.Info("Server settings", "buffer_ms", settings.BufferMS, "latency_ms", settings.Latency)
	}
	s.settings = &settings
	buffer := max(0, int64(settings.BufferMS)-int64(settings.Latency)-int64(s.opt.latency))
	s.output.play.configure(buffer*1000, s.mix.gain)
	return nil
}

func (s *session) applyCodec(body []byte) error {
	codec, rest, err := takeField(body)
	if err != nil {
		return err
	}
	header, err := singleField(rest)
	if err != nil {
		return err
	}
	format, decode, err := newDecoder(string(codec), header)
	if err != nil {
		return fmt.Errorf("initialize %s: %w", codec, err)
	}
	s.decode, s.seenAudio = decode, false
	s.codec, s.format = string(codec), format
	s.logs.stream.Info("Codec initialized", "codec", s.codec, "format", s.format)
	s.startAudio()
	return nil
}

func (s *session) startAudio() {
	if err := s.output.start(s.format); err != nil {
		s.output.close()
		s.retryOutput = time.Now().Add(2 * time.Second)
		s.logs.player.Warn("Audio output unavailable", "error", err)
		s.notifyService("STATUS=Audio output unavailable")
		return
	}
	s.retryOutput = time.Time{}
	s.notifyService(fmt.Sprintf("STATUS=Playing %s (%s)", s.codec, s.format))
	s.notifyReady()
}

func (s *session) checkAudio() {
	if s.format.rate == 0 || time.Now().Before(s.retryOutput) {
		return
	}
	if s.output.device == nil || !s.output.device.IsStarted() {
		s.output.close()
		s.startAudio()
	}
}

func (s *session) handleChunk(body []byte) error {
	if len(body) < 8 {
		return io.ErrUnexpectedEOF
	}
	data, err := singleField(body[8:])
	if err != nil || s.decode == nil {
		return err
	}
	samples, err := s.decode(data)
	if err != nil {
		s.logs.stream.Debug("Audio chunk could not be decoded", "error", err)
		return nil
	}
	if len(samples) > 0 && !s.seenAudio {
		s.seenAudio = true
		s.logs.stream.Info("Decoded audio", "samples", len(samples))
	}
	s.output.play.push(readTime(body), samples)
	return nil
}

func (s *session) handleServerError(body []byte) error {
	if len(body) < 4 {
		return io.ErrUnexpectedEOF
	}
	name, rest, err := takeField(body[4:])
	if err != nil {
		return err
	}
	message, err := singleField(rest)
	if err != nil {
		return err
	}
	if s.settings == nil {
		return fmt.Errorf("server rejected Hello: %s: %s (code %d)", name, message, le.Uint32(body))
	}
	s.logs.controller.Error("Server error", "name", string(name), "message", string(message), "code", le.Uint32(body))
	return nil
}
