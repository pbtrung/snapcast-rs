package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func loopbackHTTP(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
		t.Skip("loopback sockets unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}
	server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: handler}}
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func TestWebSocketStreamingFrames(t *testing.T) {
	serverResult := make(chan error, 1)
	server := loopbackHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		serverResult <- serveWebSocket(w, req)
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := dialServer(ctx, endpoint{scheme: "ws", address: server.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.close()
	if err := client.write(ctx, msgHello, 1, []byte{1}); err != nil {
		t.Fatal(err)
	}
	packet, err := client.read(ctx)
	if err != nil || packet.kind != msgConfig || packet.arrived <= 0 || len(packet.body) != 1 {
		t.Fatalf("bad response: %+v, %v", packet, err)
	}
	select {
	case err := <-serverResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func serveWebSocket(w http.ResponseWriter, req *http.Request) (err error) {
	if req.URL.Path != "/stream" {
		http.NotFound(w, req)
		return fmt.Errorf("unexpected WebSocket URL %q", req.URL.Path)
	}
	conn, err := websocket.Accept(w, req, nil)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := conn.CloseNow(); err == nil && !errors.Is(closeErr, net.ErrClosed) {
			err = closeErr
		}
	}()
	ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer cancel()
	return replyWebSocket(ctx, conn)
}

func replyWebSocket(ctx context.Context, conn *websocket.Conn) error {
	kind, data, err := conn.Read(ctx)
	if err != nil {
		return err
	}
	p, err := readWebSocketPacket(data, 0)
	if err != nil || kind != websocket.MessageBinary || p.kind != msgHello {
		return fmt.Errorf("expected binary Hello, got %v, %v", p, err)
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte("ignore this")); err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageBinary, encodePacket(msgConfig, 0, []byte{1}))
}

func TestWebSocketRejectsHTTPRedirect(t *testing.T) {
	var followed atomic.Bool
	server := loopbackHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/stream" {
			http.Redirect(w, req, "/elsewhere", http.StatusFound)
			return
		}
		followed.Store(true)
		w.WriteHeader(http.StatusForbidden)
	}))
	conn, err := dialServer(context.Background(), endpoint{scheme: "ws", address: server.Listener.Addr().String()})
	if err == nil {
		conn.close()
		t.Fatal("unexpected successful upgrade")
	}
	if followed.Load() {
		t.Fatal("WebSocket client followed an HTTP redirect")
	}
}
