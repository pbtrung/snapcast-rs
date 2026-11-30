package main

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestPlayoutUsesTimestampAndGain(t *testing.T) {
	p := &playout{format: sampleFormat{1000, 16, 1}}
	p.configure(10_000, .5)
	p.setClock(clockLine{offset: 100_000}, true)
	p.push(91_000, []float32{1, -1})
	var out [16]byte
	p.render(out[:], 4, 0)
	for i, want := range []float32{0, .5, -.5, 0} {
		if got := math.Float32frombits(binary.NativeEndian.Uint32(out[i*4:])); got != want {
			t.Fatalf("at frame %d got %g, want %g", i, got, want)
		}
	}
	if frames := p.renderedFrames(); frames != 2 {
		t.Fatalf("rendered %d frames, want 2", frames)
	}
}

func TestClockRejectsQueuedReplyAndRecoversAfterJump(t *testing.T) {
	var c clockSync
	for i := range 12 {
		c.add(int64(i)*100_000, 3200, -3000)
	}
	c.add(1_200_000, 3200, 11_000)
	if !c.ready() || c.line.offset != 3100 {
		t.Fatalf("queued reply changed established clock: %+v", c.line)
	}
	for i := range 3 {
		c.add(1_300_000+int64(i)*100_000, 15_200, -15_000)
	}
	if c.ready() || c.line.offset != 15_100 {
		t.Fatalf("clock jump failed to reset estimates: %+v", c.line)
	}
}

func TestClockEstimatesSkewAcrossLowRTTReplies(t *testing.T) {
	var c clockSync
	for i := range 120 {
		local := int64(i) * 1_000_000
		offset := int64(1000 + i*40)
		c.add(local, offset+100, -offset+100)
	}
	last := int64(119_000_000)
	if !c.ready() || math.Abs(c.line.skew-40e-6) > 1e-8 || math.Abs(c.line.at(last)-5760) > 10 {
		t.Fatalf("clock did not converge on 40 ppm skew: %+v", c.line)
	}
}

func TestSelectedDeviceStarts(t *testing.T) {
	a := audioDevice{options: options{headless: true, soundcard: "0"}, play: &playout{}}
	defer a.close()
	if err := a.open(); err != nil {
		t.Fatal(err)
	}
	// Use the null backend but select its enumerated device explicitly.
	a.options.headless = false
	if err := a.start(sampleFormat{48000, 16, 2}); err != nil {
		t.Fatal(err)
	}
}

func TestPlayoutKeepsQueuedAudioOnLateOrDuplicateChunks(t *testing.T) {
	p := &playout{format: sampleFormat{1000, 16, 1}, gain: 1}
	p.setClock(clockLine{}, true)
	p.push(2000, []float32{.5})
	p.push(0, []float32{.25})
	p.push(2000, []float32{-.75})
	var out [12]byte
	p.render(out[:], 3, 0)
	for i, want := range []float32{.25, 0, .5} {
		if got := math.Float32frombits(binary.NativeEndian.Uint32(out[i*4:])); got != want {
			t.Fatalf("frame %d: got %g, want %g", i, got, want)
		}
	}
}

func TestPlayoutDropsOldTimelineAfterClockJump(t *testing.T) {
	p := &playout{format: sampleFormat{1000, 16, 2}}
	p.push(1000, []float32{.5, .5, .5})
	if p.queued != 2 {
		t.Fatalf("partial stereo frame queued, got %d samples", p.queued)
	}
	p.setClock(clockLine{offset: 1000}, true)
	p.setClock(clockLine{offset: 50_000}, false)
	if p.queued != 0 || len(p.chunks) != 0 {
		t.Fatal("old timeline retained after loss of sync")
	}
	p.push(50_000, []float32{.75, .25})
	p.setClock(clockLine{offset: 50_000}, true)
	p.render(make([]byte, 8), 2, 0)
	if got := p.renderedFrames(); got != 1 {
		t.Fatalf("rendered %d frames with a one-frame output buffer", got)
	}
}

func TestClockRejectsInvalidRoundTrip(t *testing.T) {
	var c clockSync
	for _, rtt := range []int64{-1, 10_000_001} {
		if c.add(1, 1000, rtt-1000) || len(c.samples) != 0 {
			t.Fatalf("accepted impossible round trip %d", rtt)
		}
	}
	if !c.add(10, 1000, -900) || c.add(9, 1000, -900) {
		t.Fatal("clock accepted an arrival before the last accepted reply")
	}
}
