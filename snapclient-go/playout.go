package main

import (
	"encoding/binary"
	"math"
	"sync"
)

const (
	maxQueuedSamples = 8 << 20
	maxQueuedChunks  = 16 << 10
)

type audioChunk struct {
	start   float64 // server clock in microseconds
	samples []float32
}

type playout struct {
	mu       sync.Mutex
	format   sampleFormat
	chunks   []audioChunk
	queued   int
	clock    clockLine
	synced   bool
	buffer   int64
	gain     float32
	next     float64
	primed   bool
	rendered uint64
}

func (p *playout) reset(format sampleFormat) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.format, p.chunks, p.queued, p.primed = format, nil, 0, false
}

func (p *playout) configure(buffer int64, gain float32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.buffer, p.gain = buffer, gain
}

func (p *playout) setClock(clock clockLine, ready bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.clock, p.synced = clock, ready
	if !ready {
		p.primed = false
	}
}

func (p *playout) push(stamp int64, samples []float32) {
	if len(samples) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	chunk := p.alignChunk(audioChunk{float64(stamp), samples})
	p.chunks = append(p.chunks, chunk)
	p.queued += len(samples)
	for p.queued > maxQueuedSamples || len(p.chunks) > maxQueuedChunks || chunk.start-p.chunks[0].start > float64(p.buffer+5_000_000) {
		p.drop()
	}
}

func (p *playout) alignChunk(chunk audioChunk) audioChunk {
	step := 1_000_000 / float64(p.format.rate)
	if n := len(p.chunks); n > 0 {
		last := p.chunks[n-1]
		if end := last.end(step, p.format.channels); math.Abs(end-chunk.start) <= step {
			chunk.start = end
		} else if chunk.start < last.start {
			p.chunks, p.queued, p.primed = nil, 0, false
		}
	}
	return chunk
}

func (p *playout) drop() {
	p.queued -= len(p.chunks[0].samples)
	p.chunks[0] = audioChunk{}
	p.chunks = p.chunks[1:]
}

func (c audioChunk) end(step float64, channels int) float64 {
	return c.start + float64(len(c.samples)/channels)*step
}

func (p *playout) render(out []byte, frames int, dacTime int64) {
	clear(out)
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.synced || p.format.rate == 0 {
		return
	}
	target := float64(dacTime-p.buffer) + p.clock.at(dacTime)
	start, step := p.blockTiming(target, frames)
	for i := range frames {
		p.renderFrame(out[4*i*p.format.channels:], start+float64(i)*step)
	}
}

func (p *playout) blockTiming(target float64, frames int) (float64, float64) {
	nominal := 1_000_000 / float64(p.format.rate)
	if !p.primed || math.Abs(target-p.next) > 10_000 {
		p.next, p.primed = target, true
	}
	start := p.next
	// Slew small errors to avoid callback jitter repeating or skipping audio.
	correction := (target - start) / float64(frames)
	step := nominal + min(max(correction, -nominal*0.001), nominal*0.001)
	p.next += float64(frames) * step
	return start, step
}

func (p *playout) renderFrame(out []byte, stamp float64) {
	channels := p.format.channels
	step := 1_000_000 / float64(p.format.rate)
	for len(p.chunks) > 0 && stamp >= p.chunks[0].end(step, channels) {
		p.drop()
	}
	if len(p.chunks) == 0 || stamp < p.chunks[0].start {
		return
	}
	first := p.chunks[0]
	position := (stamp - first.start) / step
	index := min(int(position), len(first.samples)/channels-1) * channels
	next := p.followingSample(first, index, step)
	fraction := float32(position - math.Floor(position))
	for ch := range channels {
		value := first.samples[index+ch]*(1-fraction) + next[ch]*fraction
		binary.NativeEndian.PutUint32(out[ch*4:], math.Float32bits(value*p.gain))
	}
	p.rendered++
}

func (p *playout) followingSample(first audioChunk, index int, step float64) []float32 {
	channels := p.format.channels
	if index+channels < len(first.samples) {
		return first.samples[index+channels:]
	}
	if len(p.chunks) > 1 && first.end(step, channels) == p.chunks[1].start {
		return p.chunks[1].samples
	}
	return first.samples[index:]
}

func (p *playout) renderedFrames() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rendered
}
