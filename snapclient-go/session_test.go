package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

const mockClockOffset = 20_000_000

func TestClientStopsAfterFiveRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// An out-of-range port fails immediately without a network connection.
		c := client{
			target: endpoint{scheme: "tcp", address: "127.0.0.1:65536"},
			logs:   clientLogs{controller: componentLog(io.Discard, nil, "controller")},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 151*time.Second)
		defer cancel()
		start := time.Now()
		if err := c.run(ctx); err == nil {
			t.Fatal("expected the client to report retry exhaustion")
		}
		if elapsed := time.Since(start); elapsed != 150*time.Second {
			t.Errorf("client stopped after %v, want 150s for five 30s waits", elapsed)
		}
	})
}

func TestSessionStreamsPCMOverTCP(t *testing.T) {
	s, peer, ctx, stop := testSession(t)
	serverResult, clientResult := make(chan error, 1), make(chan error, 1)
	go func() { serverResult <- servePCM(peer) }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		clientResult <- s.run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
			s.output.close()
		case <-time.After(time.Second):
			t.Error("client did not stop")
		}
	})
	waitForPlayout(t, ctx, s.output.play, serverResult, clientResult)
}

func testSession(t *testing.T) (*session, net.Conn, context.Context, context.CancelFunc) {
	t.Helper()
	opt := options{headless: true, instance: 2, hostID: "go-test", logsink: "null", logfilter: "*:off"}
	logs, closeLog, err := setupLogs(opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeLog)
	a, b := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	stop := func() {
		cancel()
		_ = a.Close()
		_ = b.Close()
	}
	c := &client{opt: opt, output: audioDevice{options: opt, play: &playout{}}, mix: softwareMixer(""), logs: logs}
	return &session{client: c, transport: transport{tcp: a}}, b, ctx, stop
}

func waitForPlayout(t *testing.T, ctx context.Context, p *playout, server, client <-chan error) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for p.renderedFrames() < 480 {
		select {
		case err := <-server:
			t.Fatalf("mock TCP peer: %v", err)
		case err := <-client:
			t.Fatalf("client stopped before rendering: %v", err)
		case <-ctx.Done():
			t.Fatalf("timed out after rendering %d frames", p.renderedFrames())
		case <-ticker.C:
		}
	}
}

func servePCM(conn net.Conn) error {
	if err := exchangeHello(conn); err != nil {
		return err
	}
	for i := range 20 {
		if err := replyTime(conn); err != nil {
			return err
		}
		if i < syncSamples-1 {
			continue
		}
		if err := sendPCM(conn); err != nil {
			return err
		}
	}
	return fmt.Errorf("client did not finish after receiving audio")
}

func exchangeHello(conn net.Conn) error {
	p, err := readPacket(conn)
	if err != nil {
		return err
	}
	var hello helloMessage
	if err := decodeJSON(p.body, &hello); err != nil {
		return err
	}
	if p.kind != msgHello || hello.ID != "go-test" || hello.Instance != 2 || hello.SnapStreamProtocolVersion != 2 {
		return fmt.Errorf("unexpected Hello: %+v", hello)
	}
	settings, _ := encodeJSON(serverSettings{BufferMS: 75, Volume: 80})
	if err := writeMockPacket(conn, msgConfig, 0, settings); err != nil {
		return err
	}
	header := wireField(nil, []byte("pcm"))
	header = wireField(header, waveHeader(sampleFormat{48000, 16, 1}))
	return writeMockPacket(conn, msgCodec, 0, header)
}

func replyTime(conn net.Conn) error {
	var header [headerSize]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return err
	}
	if le.Uint16(header[:]) != msgTime || le.Uint32(header[22:]) != 8 {
		return fmt.Errorf("expected an eight-byte Time request, got %x", header)
	}
	body := make([]byte, 8)
	if _, err := io.ReadFull(conn, body); err != nil {
		return err
	}
	local := nowMicros()
	writeTime(body, local+mockClockOffset-readTime(header[6:]))
	return writeMockPacket(conn, msgTime, le.Uint16(header[2:]), body)
}

func writeMockPacket(conn net.Conn, kind, refers uint16, body []byte) error {
	frame := encodePacket(kind, 0, body)
	le.PutUint16(frame[4:], refers)
	writeTime(frame[6:], nowMicros()+mockClockOffset)
	_, err := conn.Write(frame)
	return err
}

func sendPCM(conn net.Conn) error {
	body := make([]byte, 8)
	writeTime(body, nowMicros()+mockClockOffset)
	// Duplicate a nonzero PCM sample for a 20 ms 48 kHz mono chunk.
	data := slices.Repeat([]byte{0, 0x40}, 960)
	return writeMockPacket(conn, msgChunk, 0, wireField(body, data))
}

func wireField(dst, data []byte) []byte {
	return append(le.AppendUint32(dst, uint32(len(data))), data...)
}

func TestSessionCancelsBlockedHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, ctx, stop := testSession(t)
		defer s.output.close()
		defer stop()
		ctx, cancel := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() { result <- s.run(ctx) }()
		// The peer never reads, so the Hello write is blocked on the pipe.
		synctest.Wait()
		cancel()
		select {
		case err := <-result:
			if err == nil {
				t.Fatal("canceled session succeeded")
			}
		case <-time.After(time.Second):
			t.Fatal("cancel did not unblock TCP Hello")
		}
	})
}

func TestAudioDeviceRecoversFromStop(t *testing.T) {
	s, _, _, stop := testSession(t)
	defer stop()
	defer s.output.close()
	s.format = sampleFormat{48000, 16, 2}
	s.checkAudio()
	if s.output.device == nil {
		t.Fatal("missing output device")
	}
	if err := s.output.device.Stop(); err != nil {
		t.Fatal(err)
	}
	s.checkAudio()
	if dev := s.output.device; dev == nil || !dev.IsStarted() {
		t.Fatal("output did not restart after stopping")
	}
}

func TestUnmatchedAndInvalidTimeRepliesDoNotRefreshWatchdog(t *testing.T) {
	s, _, _, stop := testSession(t)
	defer stop()
	s.initTimePoll()
	s.pendingTime[7] = struct{}{}
	last := s.lastReply
	for _, p := range []packet{
		{refersTo: 8, sent: 100, arrived: 200, body: make([]byte, 8)},
		{refersTo: 7, sent: 200, arrived: 100, body: make([]byte, 8)},
	} {
		if err := s.handleTime(p); err != nil {
			t.Fatal(err)
		}
	}
	if !s.lastReply.Equal(last) || s.syncReplies != 0 {
		t.Fatal("invalid reply refreshed the watchdog")
	}
}
