package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

const metadataFixture = `{"id":1,"result":{"server":{
	"groups":[{"stream_id":"radio","clients":[{"id":"speaker","connected":true}]},
	{"stream_id":"album","clients":[{"id":"speaker#2","connected":true},{"id":"offline","connected":false}]}],
	"streams":[{"id":"radio","properties":{"metadata":{"title":"Radio","artist":"DJ"}}},
	{"id":"album","properties":{"metadata":{"title":"Song","artist":["One","Two"],"album":"Album","duration":2488.48,"url":"https://example.com/track%20one+two"}}}]
}}}`

func TestMetadataMatchesClientInstance(t *testing.T) {
	for _, tc := range []struct {
		client string
		want   trackInfo
	}{
		{"speaker", trackInfo{stream: "radio", title: "Radio", artist: "DJ"}},
		{"speaker#2", trackInfo{stream: "album", title: "Song", artist: "One, Two", album: "Album", duration: "41:28", url: "https://example.com/track one+two"}},
		{"offline", trackInfo{}},
		{"unrelated", trackInfo{}},
	} {
		got, err := readTrackStatus(strings.NewReader(metadataFixture), tc.client)
		if err != nil || got != tc.want {
			t.Errorf("client %q: got %+v, %v; want %+v", tc.client, got, err, tc.want)
		}
	}
}

func TestMetadataURLKeepsPlainTextOnDecodeError(t *testing.T) {
	raw := json.RawMessage(`" https://example.com/100% Hits%20Live "`)
	if got, want := metadataURL(raw), "https://example.com/100% Hits%20Live"; got != want {
		t.Errorf("metadataURL(%s) = %q, want %q", raw, got, want)
	}
}

func TestMetadataRejectsInvalidRPCResponse(t *testing.T) {
	for _, body := range []string{
		`{"id":1,"error":{"code":401}}`,
		`{"id":2,"result":{"server":{}}}`,
		`{"id":1,"result":null}`,
		metadataFixture + "{}",
		strings.Repeat(" ", maxPayload+1),
	} {
		if _, err := readTrackStatus(strings.NewReader(body), "speaker"); err == nil {
			t.Errorf("accepted invalid RPC response (%d bytes)", len(body))
		}
	}
}

func TestMetadataDefaultAndOverride(t *testing.T) {
	_, ws, err := parseOptions([]string{"ws://user:pass@[::1]:1234"})
	if err != nil || ws.metadata.address != "http://[::1]:1234/jsonrpc" || ws.metadata.user == nil {
		t.Fatalf("WebSocket metadata address: %+v, %v", ws.metadata, err)
	}
	_, tcp, err := parseOptions([]string{"tcp://[::1]:1704"})
	if err != nil || tcp.metadata.address != "http://[::1]:1780/jsonrpc" {
		t.Fatalf("TCP metadata address: %+v, %v", tcp.metadata, err)
	}
	_, custom, err := parseOptions([]string{"tcp://user:pass@host", "--metadata-url=https://other/ctrl"})
	if err != nil || custom.metadata.address != "https://other/ctrl" || custom.metadata.user != nil {
		t.Fatalf("custom metadata address: %+v, %v", custom.metadata, err)
	}
	_, off, err := parseOptions([]string{"tcp://host", "--metadata-url=off"})
	if err != nil || off.metadata.address != "" {
		t.Fatalf("disabled metadata: %+v, %v", off.metadata, err)
	}
}

func TestMetadataHTTPRequest(t *testing.T) {
	server := loopbackHTTP(t, http.HandlerFunc(metadataHandler(t)))
	_, target, err := parseOptions([]string{"ws://speaker:password@" + server.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	track, err := target.metadata.lookup(context.Background(), "speaker#2")
	if err != nil || track.title != "Song" || track.artist != "One, Two" {
		t.Fatalf("lookup: %+v, %v", track, err)
	}
}

func metadataHandler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var rpc struct{ Method string }
		user, pass, ok := req.BasicAuth()
		if req.Method != "POST" || req.URL.Path != "/jsonrpc" || !ok || user != "speaker" || pass != "password" {
			t.Error("expected authenticated POST /jsonrpc")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if err := json.NewDecoder(req.Body).Decode(&rpc); err != nil || rpc.Method != "Server.GetStatus" {
			t.Errorf("bad status request: %+v, %v", rpc, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(metadataFixture))
	}
}

func TestTrackDisplayShowsChangesOnce(t *testing.T) {
	t.Parallel()
	var buffer strings.Builder
	display := trackDisplay{logger: componentLog(&buffer, nil, "stream")}
	first := trackInfo{stream: "a", title: "One", artist: "The Artist", album: "Album"}
	display.update(first, nil)
	display.update(first, nil)
	display.update(trackInfo{stream: "b", title: "Two"}, nil)
	display.update(trackInfo{}, nil)
	display.update(trackInfo{}, nil)
	output := buffer.String()
	if strings.Count(output, "Now playing") != 2 || strings.Count(output, "Track metadata cleared") != 1 {
		t.Fatalf("unexpected metadata output: %s", output)
	}
	if !strings.Contains(output, "title=One") || !strings.Contains(output, "title=Two") {
		t.Fatalf("missing changed title: %s", output)
	}
}

func TestMetadataDuration(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{"0", "00:00"}, {"6.95", "00:06"}, {"59", "00:59"}, {"60", "01:00"},
		{"2488.48", "41:28"}, {"3599.99", "59:59"}, {"3600", "01:00:00"},
		{"90061", "25:01:01"}, {`"65.5"`, "01:05"}, {"", ""}, {"null", ""},
		{"-1", ""}, {"true", ""}, {`"unknown"`, ""}, {"1e40", ""},
	} {
		if got := metadataDuration(json.RawMessage(tc.raw)); got != tc.want {
			t.Errorf("metadataDuration(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestTrackDisplayFormatsURLDurationAndUnknownFields(t *testing.T) {
	t.Parallel()
	var buffer strings.Builder
	display := trackDisplay{logger: componentLog(&buffer, nil, "stream")}
	display.update(trackInfo{stream: "a", duration: "01:00:00", url: "https://example.com/track"}, nil)
	display.update(trackInfo{stream: "a", title: "Other"}, nil)
	output := buffer.String()
	for _, field := range []string{
		`title="Unknown Title"`, `artist="Unknown Artist"`, `album="Unknown Album"`,
		"duration=01:00:00", "url=https://example.com/track", `duration="Unknown Duration"`, `url="Unknown URL"`,
	} {
		if !strings.Contains(output, field) {
			t.Errorf("missing %s in %s", field, output)
		}
	}
}
