package main

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"

	"github.com/mewkiz/flac"
	"github.com/mewkiz/flac/frame"
	"github.com/pion/opus"
)

type sampleFormat struct {
	rate, bits, channels int
}

func (f sampleFormat) String() string {
	return fmt.Sprintf("%d:%d:%d", f.rate, f.bits, f.channels)
}

func (f sampleFormat) sampleBytes() int {
	if f.bits == 16 {
		return 2
	}
	return 4 // Snapcast pads 24-bit PCM to four bytes per sample.
}

func (f sampleFormat) validate() error {
	if f.rate < 1 || f.rate > 768000 || f.channels < 1 || f.channels > 256 ||
		(f.bits != 16 && f.bits != 24 && f.bits != 32) {
		return fmt.Errorf("unsupported audio format %s", f)
	}
	return nil
}

type decodeAudio func([]byte) ([]float32, error)

func newDecoder(codec string, header []byte) (sampleFormat, decodeAudio, error) {
	switch codec {
	case "pcm":
		f, err := parseWave(header)
		if err != nil {
			return f, nil, err
		}
		return f, f.decodePCM, nil
	case "flac":
		return newFLACDecoder(header)
	case "opus":
		return newOpusDecoder(header)
	default:
		return sampleFormat{}, nil, fmt.Errorf("unsupported codec %q", codec)
	}
}

func newFLACDecoder(header []byte) (sampleFormat, decodeAudio, error) {
	stream, err := flac.New(bytes.NewReader(header))
	if err != nil {
		return sampleFormat{}, nil, err
	}
	f := sampleFormat{int(stream.Info.SampleRate), int(stream.Info.BitsPerSample), int(stream.Info.NChannels)}
	if f.rate < 1 || f.rate > 768000 || f.channels < 1 || f.channels > 8 || f.bits < 4 || f.bits > 31 {
		return f, nil, fmt.Errorf("unsupported FLAC format %s", f)
	}
	return f, f.decodeFLAC, nil
}

func parseWave(header []byte) (sampleFormat, error) {
	if len(header) < 12 || string(header[:4]) != "RIFF" || string(header[8:12]) != "WAVE" {
		return sampleFormat{}, fmt.Errorf("invalid RIFF/WAVE header")
	}
	for rest := header[12:]; len(rest) >= 8; {
		kind, size := string(rest[:4]), le.Uint32(rest[4:])
		rest = rest[8:]
		if kind == "data" {
			return sampleFormat{}, fmt.Errorf("missing WAVE format chunk")
		}
		if size > uint32(len(rest)) {
			return sampleFormat{}, io.ErrUnexpectedEOF
		}
		if kind == "fmt " {
			return waveFormat(rest[:size])
		}
		rest = rest[min(int(size+size%2), len(rest)):]
	}
	return sampleFormat{}, fmt.Errorf("missing WAVE format chunk")
}

func waveFormat(rest []byte) (sampleFormat, error) {
	if len(rest) < 16 {
		return sampleFormat{}, fmt.Errorf("truncated WAVE format")
	}
	tag := le.Uint16(rest)
	if tag == 0xfffe && len(rest) >= 40 {
		pcmGUID := []byte{1, 0, 0, 0, 0, 0, 0x10, 0, 0x80, 0, 0, 0xaa, 0, 0x38, 0x9b, 0x71}
		if bytes.Equal(rest[24:40], pcmGUID) {
			tag = 1
		}
	}
	f := sampleFormat{int(le.Uint32(rest[4:])), int(le.Uint16(rest[14:])), int(le.Uint16(rest[2:]))}
	if err := f.validate(); err != nil {
		return f, err
	}
	if tag != 1 || int(le.Uint16(rest[12:])) != f.channels*f.sampleBytes() {
		return f, fmt.Errorf("unsupported WAVE encoding or block alignment")
	}
	return f, nil
}

func (f sampleFormat) decodePCM(data []byte) ([]float32, error) {
	width := f.sampleBytes()
	out := make([]float32, len(data)/(f.channels*width)*f.channels)
	switch f.bits {
	case 16:
		for i := range out {
			out[i] = float32(int16(le.Uint16(data[2*i:]))) / 32768
		}
	case 24:
		for i := range out {
			// The lowest 24 bits contain a signed 24-bit value.
			out[i] = float32(int32(le.Uint32(data[4*i:])<<8)>>8) / 8388608
		}
	case 32:
		for i := range out {
			out[i] = float32(int32(le.Uint32(data[4*i:]))) / 2147483648
		}
	}
	return out, nil
}

func (f sampleFormat) decodeFLAC(data []byte) ([]float32, error) {
	r := bytes.NewReader(data)
	scale := float32(math.Ldexp(1, -(f.bits - 1)))
	var out []float32
	for r.Len() > 0 {
		fr, err := f.readFLACFrame(r, 2*maxPayload-len(out))
		if err != nil {
			return nil, err
		}
		out = interleaveFLAC(out, fr, f.channels, scale)
	}
	return out, nil
}

func (f sampleFormat) readFLACFrame(r *bytes.Reader, remaining int) (*frame.Frame, error) {
	fr, err := frame.New(r)
	if err != nil {
		return nil, err
	}
	if fr.BitsPerSample == 0 {
		fr.BitsPerSample = uint8(f.bits)
	}
	if fr.BitsPerSample != uint8(f.bits) || fr.Channels.Count() != f.channels ||
		(fr.SampleRate != 0 && int(fr.SampleRate) != f.rate) {
		return nil, fmt.Errorf("unexpected FLAC frame format")
	}
	if fr.BlockSize == 0 || int(fr.BlockSize)*f.channels > remaining {
		return nil, fmt.Errorf("decoded FLAC chunk is too large")
	}
	return fr, parseFLACSamples(fr)
}

func parseFLACSamples(fr *frame.Frame) (err error) {
	// The decoder can index unequal channel lengths during reconstruction.
	defer func() {
		if fault := recover(); fault != nil {
			if _, ok := fault.(runtime.Error); !ok {
				panic(fault)
			}
			err = fmt.Errorf("invalid FLAC subframes")
		}
	}()
	if err := fr.Parse(); err != nil {
		return err
	}
	for _, sub := range fr.Subframes {
		if len(sub.Samples) != int(fr.BlockSize) {
			return fmt.Errorf("invalid FLAC subframe length")
		}
	}
	return nil
}

func interleaveFLAC(out []float32, fr *frame.Frame, channels int, scale float32) []float32 {
	base := len(out)
	out = append(out, make([]float32, int(fr.BlockSize)*channels)...)
	for ch, sub := range fr.Subframes {
		for i, sample := range sub.Samples {
			out[base+i*channels+ch] = float32(sample) * scale
		}
	}
	return out
}

func newOpusDecoder(header []byte) (sampleFormat, decodeAudio, error) {
	f, err := parseOpusHeader(header)
	if err != nil {
		return f, nil, err
	}
	dec, err := opus.NewDecoderWithOutput(f.rate, f.channels)
	if err != nil {
		return f, nil, err
	}
	return f, opusDecodeFunc(f, &dec), nil
}

func opusDecodeFunc(f sampleFormat, dec *opus.Decoder) decodeAudio {
	out := make([]float32, f.rate*120/1000*f.channels)
	return func(data []byte) ([]float32, error) {
		if len(data) == 0 {
			return nil, nil
		}
		count, err := dec.DecodeToFloat32(data, out)
		if err != nil {
			return nil, err
		}
		return slices.Clone(out[:count*f.channels]), nil
	}
}

func parseOpusHeader(header []byte) (sampleFormat, error) {
	f := sampleFormat{bits: 16}
	switch {
	case len(header) >= 19 && string(header[:8]) == "OpusHead" && header[18] == 0:
		// OpusHead describes the original input rate, so use the standard 48 kHz output.
		f.rate, f.channels = 48000, int(header[9])
	case len(header) >= 12 && le.Uint32(header) == 0x4f505553:
		f.rate, f.channels = int(le.Uint32(header[4:])), int(le.Uint16(header[10:]))
	default:
		return f, fmt.Errorf("invalid Opus header")
	}
	return f, nil
}
