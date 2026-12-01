package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
)

const (
	headerSize = 26
	maxPayload = 2 << 20
	msgCodec   = 1
	msgChunk   = 2
	msgConfig  = 3
	msgTime    = 4
	msgHello   = 5
	msgError   = 8
)

var le = binary.LittleEndian

// Use a process-local monotonic clock. The Time exchange measures the
// difference between this timeline and the server's timeline.
var clockStart = time.Now()

func nowMicros() int64 { return time.Since(clockStart).Microseconds() }

func readTime(p []byte) int64 {
	return int64(int32(le.Uint32(p)))*1_000_000 + int64(int32(le.Uint32(p[4:])))
}

func writeTime(p []byte, micros int64) {
	sec, frac := micros/1_000_000, micros%1_000_000
	if frac < 0 {
		sec--
		frac += 1_000_000
	}
	le.PutUint32(p, uint32(sec))
	le.PutUint32(p[4:], uint32(frac))
}

type packet struct {
	kind, refersTo uint16
	sent, arrived  int64
	body           []byte
}

func readPacket(r io.Reader) (packet, error) {
	var h [headerSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return packet{}, err
	}
	p, n, err := decodeHeader(h[:])
	if err != nil {
		return packet{}, err
	}
	p.body = make([]byte, n)
	_, err = io.ReadFull(r, p.body)
	p.arrived = nowMicros()
	return p, err
}

func decodeHeader(h []byte) (packet, int, error) {
	if len(h) < headerSize {
		return packet{}, 0, io.ErrUnexpectedEOF
	}
	n := le.Uint32(h[22:])
	if n > maxPayload {
		return packet{}, 0, fmt.Errorf("payload exceeds the Snapcast limit of %d bytes", maxPayload)
	}
	return packet{kind: le.Uint16(h), refersTo: le.Uint16(h[4:]), sent: readTime(h[6:])}, int(n), nil
}

func readWebSocketPacket(data []byte, arrived int64) (packet, error) {
	p, n, err := decodeHeader(data)
	if err != nil {
		return packet{}, err
	}
	if len(data)-headerSize != n {
		return packet{}, fmt.Errorf("WebSocket message size does not match Snapcast header")
	}
	p.body, p.arrived = data[headerSize:], arrived
	return p, nil
}

func encodePacket(kind, id uint16, body []byte) []byte {
	p := make([]byte, headerSize+len(body))
	le.PutUint16(p, kind)
	le.PutUint16(p[2:], id)
	writeTime(p[6:], nowMicros())
	le.PutUint32(p[22:], uint32(len(body)))
	copy(p[headerSize:], body)
	return p
}

func encodeJSON(value any) ([]byte, error) {
	p, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return append(le.AppendUint32(nil, uint32(len(p))), p...), nil
}

func takeField(body []byte) ([]byte, []byte, error) {
	if len(body) < 4 {
		return nil, nil, io.ErrUnexpectedEOF
	}
	n := le.Uint32(body)
	if n > uint32(len(body)-4) {
		return nil, nil, io.ErrUnexpectedEOF
	}
	return body[4 : 4+n], body[4+n:], nil
}

func decodeJSON(body []byte, dst any) error {
	field, err := singleField(body)
	if err != nil {
		return err
	}
	return json.Unmarshal(field, dst)
}

func singleField(body []byte) ([]byte, error) {
	value, rest, err := takeField(body)
	if err == nil && len(rest) != 0 {
		err = fmt.Errorf("trailing bytes after Snapcast field")
	}
	return value, err
}

type endpoint struct {
	scheme, address string
	user            *url.Userinfo
	metadata        metadataEndpoint
}

func parseEndpoint(raw string) (endpoint, error) {
	scheme, authority, ok := strings.Cut(raw, "://")
	if !ok || (scheme != "tcp" && scheme != "ws") {
		return endpoint{}, fmt.Errorf("server URL must start with tcp:// or ws://")
	}
	u, err := parseAuthority(scheme, authority)
	if err != nil {
		return endpoint{}, err
	}
	port := endpointPort(u.Port(), scheme)
	if number, err := strconv.ParseUint(port, 10, 16); err != nil || number == 0 {
		return endpoint{}, fmt.Errorf("invalid Snapcast server port")
	}
	return endpoint{scheme: scheme, address: net.JoinHostPort(u.Hostname(), port), user: u.User}, nil
}

func endpointPort(port, scheme string) string {
	if port != "" {
		return port
	}
	if scheme == "ws" {
		return "1780"
	}
	return "1704"
}

func parseAuthority(scheme, authority string) (*url.URL, error) {
	u, err := url.Parse(scheme + "://" + normalizeAuthority(authority))
	if err != nil || u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return nil, fmt.Errorf("invalid Snapcast server host or port")
	}
	if strings.Contains(u.Hostname(), ":") && !strings.HasPrefix(u.Host, "[") {
		return nil, fmt.Errorf("use brackets around an IPv6 host with a port")
	}
	return u, nil
}

func normalizeAuthority(authority string) string {
	if end := strings.IndexAny(authority, "/?#"); end >= 0 {
		authority = authority[:end]
	}
	// net/url requires the bracketed form for an IPv6 address with a port.
	// Preserve snapclient's support for a bare IPv6 address with the default port.
	userPart, host := "", authority
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		userPart, host = authority[:at+1], authority[at+1:]
	}
	if ip := net.ParseIP(host); ip != nil && strings.Contains(host, ":") {
		return userPart + "[" + host + "]"
	}
	return authority
}

// A redirect must not change the recipient of the stream or control credentials.
var directHTTPClient = http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

type transport struct {
	tcp net.Conn
	ws  *websocket.Conn
}

func dialServer(ctx context.Context, target endpoint) (transport, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if target.scheme == "ws" {
		u := url.URL{Scheme: "ws", Host: target.address, Path: "/stream"}
		ws, _, err := websocket.Dial(ctx, u.String(), &websocket.DialOptions{HTTPClient: &directHTTPClient})
		if err != nil {
			return transport{}, err
		}
		ws.SetReadLimit(headerSize + maxPayload)
		return transport{ws: ws}, nil
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", target.address)
	return transport{tcp: conn}, err
}

func (t transport) close() {
	if t.ws != nil {
		_ = t.ws.CloseNow()
	} else {
		_ = t.tcp.Close()
	}
}

func (t transport) read(ctx context.Context) (packet, error) {
	if t.ws == nil {
		return readPacket(t.tcp)
	}
	for {
		kind, body, err := t.ws.Read(ctx)
		arrived := nowMicros()
		if err != nil {
			return packet{}, err
		}
		if kind == websocket.MessageBinary {
			return readWebSocketPacket(body, arrived)
		}
	}
}

func (t transport) write(ctx context.Context, kind, id uint16, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	data := encodePacket(kind, id, body)
	if t.ws != nil {
		return t.ws.Write(ctx, websocket.MessageBinary, data)
	}
	deadline, _ := ctx.Deadline()
	if err := t.tcp.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err := t.tcp.Write(data)
	return err
}
