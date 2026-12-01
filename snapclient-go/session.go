package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"runtime"
	"time"
)

type serverSettings struct {
	BufferMS int32  `json:"bufferMs"`
	Latency  int32  `json:"latency"`
	Volume   uint16 `json:"volume"`
	Muted    bool   `json:"muted"`
}

type credentials struct {
	Scheme string `json:"scheme"`
	Param  string `json:"param"`
}

type helloMessage struct {
	MAC, HostName, Version, ClientName, OS, Arch, ID string
	Instance, SnapStreamProtocolVersion              uint32
	Auth                                             *credentials `json:",omitempty"`
}

func clientHello(opt options, target endpoint) helloMessage {
	host, _ := os.Hostname()
	mac := macAddress()
	id := opt.hostID
	if id == "" {
		id = mac
		if id == "00:00:00:00:00:00" && host != "" {
			id = host
		}
	}
	h := helloMessage{mac, host, version, "Snapclient-Go", runtime.GOOS, runtime.GOARCH, id, opt.instance, 2, nil}
	if target.user != nil {
		password, _ := target.user.Password()
		h.Auth = &credentials{"Basic", base64.StdEncoding.EncodeToString([]byte(target.user.Username() + ":" + password))}
	}
	return h
}

func macAddress() string {
	interfaces, _ := net.Interfaces()
	for _, nic := range interfaces {
		if nic.Flags&net.FlagUp != 0 && nic.Flags&net.FlagLoopback == 0 && len(nic.HardwareAddr) == 6 {
			return nic.HardwareAddr.String()
		}
	}
	return "00:00:00:00:00:00"
}

type client struct {
	opt    options
	target endpoint
	output audioDevice
	mix    mixer
	clock  clockSync
	logs   clientLogs
}

const (
	reconnectLimit = 5
	reconnectDelay = 30 * time.Second
)

func (c *client) run(ctx context.Context) error {
	for retries := 0; ctx.Err() == nil; retries++ {
		connected, err := c.connect(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if connected {
			retries = 0
		}
		c.logDisconnect(retries, err)
		if retries == reconnectLimit {
			return fmt.Errorf("connection failed after %d retries: %w", retries, err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(reconnectDelay):
		}
	}
	return nil
}

func (c *client) logDisconnect(retries int, err error) {
	if retries == 0 {
		c.logs.controller.Warn("Connection ended", "error", err)
	} else {
		c.logs.controller.Debug("Reconnect failed", "error", err)
	}
}

func (c *client) connect(ctx context.Context) (bool, error) {
	t, err := dialServer(ctx, c.target)
	if err != nil {
		return false, err
	}
	defer c.output.stop()
	c.clock.reconnect()
	c.output.play.setClock(c.clock.line, c.clock.ready())
	s := session{client: c, transport: t}
	c.logs.connection.Info("Connected", "server", c.target.scheme+"://"+c.target.address)
	err = s.run(ctx)
	return s.settings != nil, err
}

type session struct {
	*client
	transport
	decode      decodeAudio
	settings    *serverSettings
	id          uint16
	pendingTime map[uint16]struct{}
	lastReply   time.Time
	syncReplies int
	seenAudio   bool
	readySent   bool
	codec       string
	format      sampleFormat
	retryOutput time.Time
}

type incoming struct {
	packet packet
	err    error
}

func (t transport) reader(ctx context.Context) <-chan incoming {
	ch := make(chan incoming)
	go func() {
		defer close(ch)
		for {
			p, err := t.read(ctx)
			select {
			case ch <- incoming{p, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return ch
}

func (s *session) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer s.close()
	stopClose := context.AfterFunc(ctx, s.close)
	defer stopClose()
	hello := clientHello(s.opt, s.target)
	if err := s.sendHello(ctx, hello); err != nil {
		return err
	}
	rx := s.reader(ctx)
	if err := s.handshake(ctx, rx); err != nil {
		return err
	}
	defer s.beginMetadata(ctx, hello.uniqueID())()
	return s.receive(ctx, rx)
}

func (s *session) sendHello(ctx context.Context, hello helloMessage) error {
	body, err := encodeJSON(hello)
	if err != nil {
		return err
	}
	return s.write(ctx, msgHello, s.nextID(), body)
}

func (h helloMessage) uniqueID() string {
	if h.Instance == 1 {
		return h.ID
	}
	return fmt.Sprintf("%s#%d", h.ID, h.Instance)
}

func (s *session) handshake(ctx context.Context, rx <-chan incoming) error {
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for s.settings == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return fmt.Errorf("no ServerSettings within 5 seconds of Hello")
		case result, ok := <-rx:
			if err := s.handleIncoming(ctx, result, ok); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *session) receive(ctx context.Context, rx <-chan incoming) error {
	s.initTimePoll()
	tick := time.NewTimer(0)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case result, ok := <-rx:
			if err := s.handleIncoming(ctx, result, ok); err != nil {
				return err
			}
		case <-tick.C:
			if err := s.pollClock(ctx); err != nil {
				return err
			}
			tick.Reset(s.syncInterval())
		}
	}
}

func (s *session) initTimePoll() {
	s.pendingTime = make(map[uint16]struct{})
	s.lastReply = time.Now()
}

func (s *session) pollClock(ctx context.Context) error {
	if time.Since(s.lastReply) > 10*time.Second {
		return fmt.Errorf("no Time reply for 10 seconds")
	}
	// A healthy server answers immediately. Bound state even if a peer
	// answers just often enough to keep the connection alive.
	if len(s.pendingTime) >= 128 {
		clear(s.pendingTime)
	}
	id := s.nextID()
	s.pendingTime[id] = struct{}{}
	if err := s.write(ctx, msgTime, id, make([]byte, 8)); err != nil {
		return err
	}
	s.checkAudio()
	return nil
}

func (s *session) nextID() uint16 {
	s.id++
	if s.id == 0 {
		s.id++
	}
	return s.id
}

func (s *session) syncInterval() time.Duration {
	interval := time.Second
	if s.syncReplies < 50 || !s.clock.ready() {
		interval = 100 * time.Millisecond
	}
	return interval*9/10 + rand.N(interval/5)
}

func (s *session) handleIncoming(ctx context.Context, result incoming, ok bool) error {
	if !ok {
		return io.EOF
	}
	if result.err != nil {
		return result.err
	}
	return s.handlePacket(ctx, result.packet)
}

func (s *session) handlePacket(ctx context.Context, p packet) error {
	switch p.kind {
	case msgConfig:
		return s.applySettings(ctx, p.body)
	case msgCodec:
		return s.applyCodec(p.body)
	case msgChunk:
		return s.handleChunk(p.body)
	case msgTime:
		return s.handleTime(p)
	case msgError:
		return s.handleServerError(p.body)
	}
	return nil
}

func (s *session) handleTime(p packet) error {
	if len(p.body) != 8 {
		return fmt.Errorf("invalid Time reply length %d", len(p.body))
	}
	if _, ok := s.pendingTime[p.refersTo]; !ok {
		return nil
	}
	delete(s.pendingTime, p.refersTo)
	s.acceptTime(p)
	return nil
}

func (s *session) acceptTime(p packet) {
	ready := s.clock.ready()
	if !s.clock.add(p.arrived, readTime(p.body), p.arrived-p.sent) {
		return
	}
	s.lastReply = time.Now()
	s.syncReplies++
	s.output.play.setClock(s.clock.line, s.clock.ready())
	if !ready && s.clock.ready() {
		s.logs.clock.Info("Clock synchronized", "offset_ms", s.clock.line.at(p.arrived)/1000)
	}
	s.notifyReady()
}

func (s *session) notifyReady() {
	if !s.readySent && s.syncReplies >= 50 && s.clock.ready() && s.output.device != nil {
		s.readySent = true
		s.notifyService("READY=1")
	}
}

func (c *client) notifyService(message string) {
	if err := notifyService(message); err != nil {
		c.logs.controller.Debug("Notifying service manager", "error", err)
	}
}
