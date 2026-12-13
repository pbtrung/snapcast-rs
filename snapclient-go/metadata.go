package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const metadataInterval = 3 * time.Second

type metadataEndpoint struct {
	address string
	user    *url.Userinfo
}

func metadataAddress(target endpoint, override string) (metadataEndpoint, error) {
	if override == "off" {
		return metadataEndpoint{}, nil
	}
	if override != "" {
		return customMetadataAddress(override)
	}
	host := target.address
	if target.scheme == "tcp" {
		name, _, err := net.SplitHostPort(host)
		if err != nil {
			return metadataEndpoint{}, err
		}
		host = net.JoinHostPort(name, "1780")
	}
	u := url.URL{Scheme: "http", Host: host, Path: "/jsonrpc"}
	return metadataEndpoint{address: u.String(), user: target.user}, nil
}

func customMetadataAddress(raw string) (metadataEndpoint, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.Fragment != "" {
		return metadataEndpoint{}, fmt.Errorf("--metadata-url requires an HTTP(S) URL or off")
	}
	creds := u.User
	u.User = nil
	if u.Path == "" {
		u.Path = "/jsonrpc"
	}
	return metadataEndpoint{address: u.String(), user: creds}, nil
}

func (s *session) beginMetadata(ctx context.Context, clientID string) func() {
	target := s.target.metadata
	if target.address == "" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		target.watch(ctx, clientID, s.logs.stream)
	}()
	return func() {
		cancel()
		<-done
	}
}

func (m metadataEndpoint) watch(ctx context.Context, clientID string, logger *slog.Logger) {
	display := trackDisplay{logger: logger}
	for ctx.Err() == nil {
		track, err := m.lookup(ctx, clientID)
		if ctx.Err() != nil {
			return
		}
		display.update(track, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(metadataInterval):
		}
	}
}

func (m metadataEndpoint) lookup(ctx context.Context, clientID string) (track trackInfo, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := m.statusRequest(ctx)
	if err != nil {
		return trackInfo{}, err
	}
	res, err := directHTTPClient.Do(req)
	if err != nil {
		return trackInfo{}, metadataRequestError(err)
	}
	defer func() {
		if closeErr := res.Body.Close(); err == nil {
			err = closeErr
		}
	}()
	if res.StatusCode != http.StatusOK {
		return trackInfo{}, fmt.Errorf("metadata HTTP status %d", res.StatusCode)
	}
	return readTrackStatus(res.Body, clientID)
}

func metadataRequestError(err error) error {
	var requestError *url.Error
	if errors.As(err, &requestError) {
		return requestError.Err
	}
	return err
}

func (m metadataEndpoint) statusRequest(ctx context.Context) (*http.Request, error) {
	payload := strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"Server.GetStatus"}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.address, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if m.user != nil {
		password, _ := m.user.Password()
		req.SetBasicAuth(m.user.Username(), password)
	}
	return req, nil
}

type statusResponse struct {
	ID     int `json:"id"`
	Result struct {
		Server *streamStatus `json:"server"`
	} `json:"result"`
	Error *struct {
		Code int `json:"code"`
	} `json:"error"`
}

type streamStatus struct {
	Groups []struct {
		StreamID string `json:"stream_id"`
		Clients  []struct {
			ID        string `json:"id"`
			Connected *bool  `json:"connected"`
		} `json:"clients"`
	} `json:"groups"`
	Streams []struct {
		ID         string `json:"id"`
		Properties struct {
			Metadata map[string]json.RawMessage `json:"metadata"`
		} `json:"properties"`
	} `json:"streams"`
}

func readTrackStatus(r io.Reader, clientID string) (trackInfo, error) {
	body, err := io.ReadAll(io.LimitReader(r, maxPayload+1))
	if err != nil {
		return trackInfo{}, err
	}
	if len(body) > maxPayload {
		return trackInfo{}, fmt.Errorf("metadata response exceeds %d bytes", maxPayload)
	}
	var response statusResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return trackInfo{}, err
	}
	if response.Error != nil {
		return trackInfo{}, fmt.Errorf("metadata JSON-RPC error %d", response.Error.Code)
	}
	if response.ID != 1 || response.Result.Server == nil {
		return trackInfo{}, fmt.Errorf("missing or mismatched Server.GetStatus result")
	}
	return response.Result.Server.trackFor(clientID), nil
}

func (s streamStatus) streamFor(clientID string) string {
	for _, group := range s.Groups {
		for _, client := range group.Clients {
			if client.ID == clientID && (client.Connected == nil || *client.Connected) {
				return group.StreamID
			}
		}
	}
	return ""
}

func (s streamStatus) trackFor(clientID string) trackInfo {
	streamID := s.streamFor(clientID)
	for _, stream := range s.Streams {
		if streamID != "" && stream.ID == streamID {
			return parseTrack(streamID, stream.Properties.Metadata)
		}
	}
	return trackInfo{}
}

func parseTrack(stream string, meta map[string]json.RawMessage) trackInfo {
	return trackInfo{
		stream:   stream,
		title:    metadataText(meta["title"]),
		artist:   metadataText(meta["artist"]),
		album:    metadataText(meta["album"]),
		duration: metadataDuration(meta["duration"]),
		url:      metadataURL(meta["url"]),
	}
}

type trackInfo struct {
	stream, title, artist, album, duration, url string
}

func (t trackInfo) present() bool {
	return t.title != "" || t.artist != "" || t.album != "" || t.duration != "" || t.url != ""
}

func metadataURL(raw json.RawMessage) string {
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return ""
	}
	value = strings.TrimSpace(value)
	decoded, err := url.PathUnescape(value)
	if err != nil {
		return value
	}
	return decoded
}

func metadataDuration(raw json.RawMessage) string {
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return ""
	}
	seconds, err := number.Float64()
	if err != nil || seconds < 0 || !(seconds < 1<<63) {
		return ""
	}
	total := int64(seconds)
	if total >= 3600 {
		return fmt.Sprintf("%02d:%02d:%02d", total/3600, total/60%60, total%60)
	}
	return fmt.Sprintf("%02d:%02d", total/60, total%60)
}

func (t trackInfo) log(logger *slog.Logger) {
	logger.Info("Now playing", "stream", t.stream,
		"title", metadataOr(t.title, "Unknown Title"),
		"artist", metadataOr(t.artist, "Unknown Artist"),
		"album", metadataOr(t.album, "Unknown Album"),
		"duration", metadataOr(t.duration, "Unknown Duration"),
		"url", metadataOr(t.url, "Unknown URL"))
}

func metadataOr(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

type trackDisplay struct {
	logger    *slog.Logger
	last      trackInfo
	succeeded bool
	failed    bool
}

func (d *trackDisplay) update(track trackInfo, err error) {
	if err != nil {
		if !d.failed {
			d.logger.Debug("Track metadata unavailable", "error", err)
		}
		d.failed = true
		return
	}
	if !d.succeeded || d.failed {
		d.logger.Debug("Track metadata available")
	}
	d.succeeded, d.failed = true, false
	if track != d.last && track.present() {
		track.log(d.logger)
	} else if !track.present() && d.last.present() {
		d.logger.Info("Track metadata cleared", "stream", d.last.stream)
	}
	d.last = track
}

func metadataText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return shortenMetadata(strings.TrimSpace(text))
	}
	var values []string
	if json.Unmarshal(raw, &values) != nil {
		return ""
	}
	var artists []string
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			artists = append(artists, value)
			if len(artists) == 8 {
				break
			}
		}
	}
	return shortenMetadata(strings.Join(artists, ", "))
}

func shortenMetadata(value string) string {
	for i := range value {
		if i >= 512 {
			return value[:i] + "…"
		}
	}
	return value
}
