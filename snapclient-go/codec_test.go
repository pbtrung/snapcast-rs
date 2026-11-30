package main

import (
	"bytes"
	"slices"
	"testing"

	"github.com/mewkiz/flac"
	"github.com/mewkiz/flac/frame"
	"github.com/mewkiz/flac/meta"
)

func waveHeader(f sampleFormat) []byte {
	p := make([]byte, 44)
	copy(p, "RIFF")
	copy(p[8:], "WAVEfmt ")
	le.PutUint32(p[16:], 16)
	le.PutUint16(p[20:], 1)
	le.PutUint16(p[22:], uint16(f.channels))
	le.PutUint32(p[24:], uint32(f.rate))
	le.PutUint16(p[32:], uint16(f.channels*f.sampleBytes()))
	le.PutUint16(p[34:], uint16(f.bits))
	copy(p[36:], "data")
	return p
}

func TestPCMDepths(t *testing.T) {
	for _, bits := range []int{16, 24, 32} {
		f := sampleFormat{48000, bits, 2}
		got, decode, err := newDecoder("pcm", waveHeader(f))
		if err != nil || got != f {
			t.Fatalf("PCM header %v: got %v, %v", f, got, err)
		}
		data := make([]byte, 2*f.sampleBytes()+1)
		data[(bits-1)/8] = 0x80
		data[f.sampleBytes()+(bits-1)/8] = 0x40
		samples, err := decode(data)
		if err != nil || !slices.Equal(samples, []float32{-1, .5}) {
			t.Fatalf("PCM decode %v: %v, %v", f, samples, err)
		}
	}
}

func TestWavePaddedChunksAndBadBlockAlign(t *testing.T) {
	p := waveHeader(sampleFormat{48000, 24, 2})
	wave := append(bytes.Clone(p[:12]), []byte{'J', 'U', 'N', 'K', 1, 0, 0, 0, 3, 0}...)
	wave = append(wave, p[12:]...)
	if got, err := parseWave(wave); err != nil || got.bits != 24 {
		t.Fatalf("padded RIFF chunk: %v, %v", got, err)
	}
	le.PutUint16(p[32:], 6)
	if _, err := parseWave(p); err == nil {
		t.Fatal("accepted packed 24-bit PCM")
	}
}

func TestFLACMultipleFrames(t *testing.T) {
	header, data := flacFixture(t)
	format, decode, err := newDecoder("flac", header)
	if err != nil || format != (sampleFormat{48000, 24, 2}) {
		t.Fatalf("FLAC header: %v, %v", format, err)
	}
	pcm, err := decode(data)
	if err != nil || len(pcm) != 64 {
		t.Fatalf("FLAC decode: got %d samples, %v", len(pcm), err)
	}
	for i := 0; i < len(pcm); i += 2 {
		want := float32(.25)
		if i >= 32 {
			want = .5
		}
		if pcm[i] != want || pcm[i+1] != -want {
			t.Fatalf("frame %d: got %v, expected %g and %g", i/2, pcm[i:i+2], want, -want)
		}
	}
}

func flacFixture(t testing.TB) ([]byte, []byte) {
	t.Helper()
	var out bytes.Buffer
	info := &meta.StreamInfo{BlockSizeMin: 16, BlockSizeMax: 16, SampleRate: 48000, NChannels: 2, BitsPerSample: 24}
	encoder, err := flac.NewEncoder(&out, info)
	if err != nil {
		t.Fatal(err)
	}
	headerSize := out.Len()
	for _, amplitude := range []int32{1 << 21, 1 << 22} {
		if err := encoder.WriteFrame(flacStereo(amplitude)); err != nil {
			t.Fatal(err)
		}
	}
	if err := encoder.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()[:headerSize], out.Bytes()[headerSize:]
}

func flacStereo(amplitude int32) *frame.Frame {
	f := &frame.Frame{}
	f.Header = frame.Header{HasFixedBlockSize: true, BlockSize: 16, SampleRate: 48000, Channels: frame.ChannelsLR, BitsPerSample: 24}
	for _, value := range []int32{amplitude, -amplitude} {
		samples := make([]int32, 16)
		for i := range samples {
			samples[i] = value
		}
		f.Subframes = append(f.Subframes, &frame.Subframe{SubHeader: frame.SubHeader{Pred: frame.PredConstant}, Samples: samples, NSamples: 16})
	}
	return f
}

func TestOpusDecode(t *testing.T) {
	header := le.AppendUint32(nil, 0x4f505553)
	header = le.AppendUint32(header, 48000)
	header = le.AppendUint16(le.AppendUint16(header, 16), 2)
	f, decode, err := newDecoder("opus", header)
	if err != nil || f != (sampleFormat{48000, 16, 2}) {
		t.Fatalf("Opus header: %v, %v", f, err)
	}
	// 20 ms CELT silence packet.
	samples, err := decode([]byte{0xf8, 0xff, 0xfe})
	if err != nil || len(samples) != 1920 {
		t.Fatalf("Opus decode: got %d samples, %v", len(samples), err)
	}
	for _, sample := range samples {
		if sample < -0.001 || sample > 0.001 {
			t.Fatalf("expected quiet audio, got sample %g", sample)
		}
	}
}

func TestOpusHeadUsesPlaybackRate(t *testing.T) {
	header := make([]byte, 19)
	copy(header, "OpusHead")
	header[8], header[9] = 1, 2
	le.PutUint32(header[12:], 44100)
	format, decode, err := newDecoder("opus", header)
	if err != nil || format.rate != 48000 {
		t.Fatalf("OpusHead: got %v, %v", format, err)
	}
	first, err := decode([]byte{0xf8, 0xff, 0xfe})
	if err != nil || len(first) != 1920 {
		t.Fatalf("Opus decode: %d samples, %v", len(first), err)
	}
	second, err := decode([]byte{0xf8, 0xff, 0xfe})
	if err != nil || len(second) != 1920 || &first[0] == &second[0] {
		t.Fatalf("queued packets must own independent samples: %d, %v", len(second), err)
	}
}

func TestFLACStreamInfoDepth(t *testing.T) {
	header, _ := flacFixture(t)
	for _, depth := range []int{8, 20, 24, 32} {
		info := bytes.Clone(header)
		bits := byte(depth - 1)
		info[20] = info[20]&0xfe | bits>>4
		info[21] = info[21]&0x0f | bits<<4
		format, _, err := newDecoder("flac", info)
		if depth == 32 {
			if err == nil {
				t.Fatal("accepted a FLAC depth the decoder cannot reliably decode")
			}
		} else if err != nil || format.bits != depth {
			t.Fatalf("FLAC %d-bit header: %v, %v", depth, format, err)
		}
	}
}

func FuzzFLACChunk(f *testing.F) {
	header, data := flacFixture(f)
	_, decode, err := newDecoder("flac", header)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Add(data[:len(data)/2+1])
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			t.Skip()
		}
		samples, err := decode(data)
		if err == nil && len(samples)%2 != 0 {
			t.Fatalf("incomplete stereo output with %d samples", len(samples))
		}
	})
}
