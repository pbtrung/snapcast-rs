package main

import (
	"cmp"
	"math"
	"slices"
)

const syncSamples = 10

type clockSample struct {
	local, rtt int64
	offset     float64
}

type clockLine struct {
	anchor       int64
	offset, skew float64
}

func (l clockLine) at(local int64) float64 {
	return l.offset + l.skew*float64(local-l.anchor)
}

type clockSync struct {
	samples, pending []clockSample
	last             int64
	line             clockLine
	probation        bool
}

func (s *clockSync) reconnect() {
	s.pending = s.pending[:0]
	s.probation = len(s.samples) > 0
}

func (s *clockSync) ready() bool { return !s.probation && len(s.samples) >= syncSamples }

func (s *clockSync) add(local, outbound, inbound int64) bool {
	sample := clockSample{local, outbound + inbound, float64(outbound-inbound) / 2}
	if sample.rtt < 0 || sample.rtt > 10_000_000 || local < s.last {
		return false
	}
	elapsed := local - s.last
	s.last = local
	if elapsed > 60_000_000 {
		s.samples, s.pending, s.probation = nil, nil, false
	}
	if s.probation {
		s.checkReconnect(sample, elapsed)
	} else {
		s.accept(sample, elapsed)
	}
	return true
}

func (s *clockSync) accept(sample clockSample, elapsed int64) {
	if len(s.samples) > 0 && s.disagrees(sample) {
		s.pending = append(s.pending, sample)
		if len(s.pending) == 3 {
			s.restart()
		}
		return
	}
	s.pending = s.pending[:0]
	s.record([]clockSample{sample}, elapsed)
}

func (s *clockSync) disagrees(sample clockSample) bool {
	return math.Abs(sample.offset-s.line.at(sample.local)) > 5000+float64(max(0, sample.rtt))/2
}

func (s *clockSync) checkReconnect(sample clockSample, elapsed int64) {
	s.pending = append(s.pending, sample)
	if len(s.pending) < 5 {
		return
	}
	diffs, rtts := make([]float64, 0, 5), make([]float64, 0, 5)
	for _, p := range s.pending {
		diffs = append(diffs, p.offset)
		rtts = append(rtts, float64(p.rtt))
	}
	s.probation = false
	median := clockSample{sample.local, int64(midpoint(rtts)), midpoint(diffs)}
	if s.disagrees(median) {
		s.restart()
		return
	}
	s.record(s.pending, elapsed)
	s.pending = s.pending[:0]
}

func (s *clockSync) restart() {
	s.samples = append(s.samples[:0], s.pending...)
	s.pending = s.pending[:0]
	s.line = fitClock(s.samples, s.last)
}

func (s *clockSync) record(samples []clockSample, elapsed int64) {
	s.samples = append(s.samples, samples...)
	if excess := len(s.samples) - 1200; excess > 0 {
		s.samples = append(s.samples[:0], s.samples[excess:]...)
	}
	fit := fitClock(s.samples, s.last)
	current := s.line.at(s.last)
	if delta := fit.offset - current; len(s.samples) >= 50 && math.Abs(delta) <= 5000 {
		step := 50 + 250e-6*float64(elapsed)
		fit.offset = current + min(max(delta, -step), step)
	}
	s.line = fit
}

func fitClock(samples []clockSample, now int64) clockLine {
	ordered := slices.Clone(samples)
	slices.SortFunc(ordered, func(a, b clockSample) int {
		if order := cmp.Compare(a.rtt, b.rtt); order != 0 {
			return order
		}
		return cmp.Compare(b.local, a.local)
	})
	low := ordered[:(len(ordered)+4)/5]
	slices.SortFunc(low, func(a, b clockSample) int { return cmp.Compare(a.local, b.local) })
	skew := estimateSkew(low)
	recent := samples[max(0, len(samples)-200):]
	return clockLine{now, estimateOffset(recent, now, skew), skew}
}

type weightedOffset struct{ offset, weight float64 }

func estimateOffset(samples []clockSample, now int64, skew float64) float64 {
	rtts := make([]int64, len(samples))
	for i, s := range samples {
		rtts[i] = s.rtt
	}
	slices.Sort(rtts)
	floor := float64(max(1, rtts[(len(rtts)-1)/5]-rtts[0]))
	offsets := make([]weightedOffset, len(samples))
	for i, s := range samples {
		excess := float64(s.rtt - rtts[0])
		offsets[i] = weightedOffset{s.offset - skew*float64(s.local-now), 1 / (excess*excess + floor*floor)}
	}
	return weightedMedian(offsets)
}

func weightedMedian(offsets []weightedOffset) float64 {
	slices.SortFunc(offsets, func(a, b weightedOffset) int { return cmp.Compare(a.offset, b.offset) })
	var half float64
	for _, p := range offsets {
		half += p.weight / 2
	}
	for _, p := range offsets {
		half -= p.weight
		if half < 0 {
			return p.offset
		}
	}
	return offsets[len(offsets)-1].offset
}

func estimateSkew(samples []clockSample) float64 {
	if len(samples) < 16 || samples[len(samples)-1].local-samples[0].local < 20_000_000 {
		return 0
	}
	points := clockPoints(samples)
	var slopes []float64
	for i, a := range points {
		for _, b := range points[i+1:] {
			if span := b.local - a.local; span >= 5_000_000 {
				slopes = append(slopes, (b.offset-a.offset)/float64(span))
			}
		}
	}
	if len(slopes) == 0 {
		return 0
	}
	slope := midpoint(slopes)
	return shrinkSlope(samples, slope)
}

func clockPoints(samples []clockSample) []clockSample {
	var points []clockSample
	for group := range slices.Chunk(samples, (len(samples)+15)/16) {
		offsets := make([]float64, len(group))
		for i, s := range group {
			offsets[i] = s.offset
		}
		points = append(points, clockSample{local: group[len(group)/2].local, offset: midpoint(offsets)})
	}
	return points
}

func shrinkSlope(samples []clockSample, slope float64) float64 {
	if slope == 0 {
		return 0
	}
	var sum, sumSquares float64
	residuals := make([]float64, len(samples))
	for i, sample := range samples {
		x := float64(sample.local - samples[0].local)
		sum += x
		sumSquares += x * x
		residuals[i] = sample.offset - slope*x
	}
	center := midpoint(residuals)
	for i, r := range residuals {
		residuals[i] = math.Abs(r - center)
	}
	sigma := 1.4826 * midpoint(residuals)
	variance := sigma * sigma / (sumSquares - sum*sum/float64(len(samples)))
	return min(500e-6, max(-500e-6, slope*slope*slope/(slope*slope+16*variance)))
}

func midpoint(values []float64) float64 {
	slices.Sort(values)
	return values[len(values)/2]
}
