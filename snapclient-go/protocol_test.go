package main

import (
	"bytes"
	"encoding/hex"
	"slices"
	"testing"
)

func TestSnapcastPacketFixture(t *testing.T) {
	wire, err := hex.DecodeString("050001000000e803000020a10700000000000000000003000000010203")
	if err != nil {
		t.Fatal(err)
	}
	p, err := readPacket(bytes.NewReader(wire))
	if err != nil || p.kind != msgHello || p.sent != 1_000_500_000 || !slices.Equal(p.body, []byte{1, 2, 3}) {
		t.Fatalf("wrong wire decode: %+v, %v", p, err)
	}
	encoded := encodePacket(msgHello, 1, []byte{1, 2, 3})
	copy(encoded[6:14], wire[6:14]) // The sent timestamp is supplied by the local clock.
	if !bytes.Equal(encoded, wire) {
		t.Fatalf("wire frame %x, expected %x", encoded, wire)
	}
}

func TestProtocolRejectsMismatchedLengths(t *testing.T) {
	for _, size := range []uint32{0, 2, maxPayload + 1} {
		wire := encodePacket(msgTime, 7, []byte{1})
		le.PutUint32(wire[22:], size)
		if _, err := readPacket(bytes.NewReader(wire)); err == nil {
			t.Fatalf("accepted frame with declared size %d for a one-byte payload", size)
		}
	}
	if _, err := singleField([]byte{2, 0, 0, 0, 1}); err == nil {
		t.Fatal("accepted a truncated length-prefixed field")
	}
}

func TestWireTimeNormalizesNegativeMicros(t *testing.T) {
	var field [8]byte
	writeTime(field[:], -1)
	if got := readTime(field[:]); got != -1 || le.Uint32(field[4:]) != 999999 {
		t.Fatalf("negative timestamp %d encoded as %x", got, field)
	}
}

func TestEndpointAndCLI(t *testing.T) {
	opt, endpoint, err := parseOptions([]string{"ws://user:p%40ss@[::1]/other", "-i", "2", "--latency", "-10"})
	if err != nil || endpoint.address != "[::1]:1780" || opt.instance != 2 || opt.latency != -10 {
		t.Fatalf("CLI parsing: %+v, %+v, %v", opt, endpoint, err)
	}
	if auth := clientHello(opt, endpoint).Auth; auth == nil || auth.Param != "dXNlcjpwQHNz" {
		t.Fatalf("wrong Hello authentication: %+v", auth)
	}
	tcp, err := parseEndpoint("tcp://::1")
	if err != nil || tcp.address != "[::1]:1704" {
		t.Fatalf("TCP endpoint: %+v, %v", tcp, err)
	}
	for _, raw := range []string{"wss://localhost", "tcp://", "ws://host:", "ws://host:65536", "tcp://::1:99999"} {
		if _, err := parseEndpoint(raw); err == nil {
			t.Errorf("accepted invalid URL %q", raw)
		}
	}
}
