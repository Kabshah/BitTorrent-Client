package tracker

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// HTTPTracker implements the HTTP tracker protocol (BEP 3).
type HTTPTracker struct {
	rawURL *url.URL
}

// NewHTTPTracker validates and stores the tracker URL.
func NewHTTPTracker(raw string) (*HTTPTracker, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("http tracker requires http(s) scheme, got %q", u.Scheme)
	}
	return &HTTPTracker{rawURL: u}, nil
}

// Announce sends an announce request to the HTTP tracker.
func (t *HTTPTracker) Announce(req AnnounceRequest) (*AnnounceResponse, error) {
	// Start from the tracker URL's own query: private trackers keep their
	// key in it (e.g. ?passkey=...) and it must not be dropped.
	params := t.rawURL.Query()
	params.Set("info_hash", string(req.InfoHash[:]))
	params.Set("peer_id", string(req.PeerID[:]))
	params.Set("port", strconv.Itoa(int(req.Port)))
	params.Set("uploaded", strconv.FormatUint(req.Uploaded, 10))
	params.Set("downloaded", strconv.FormatUint(req.Downloaded, 10))
	params.Set("left", strconv.FormatUint(req.Left, 10))
	params.Set("compact", "1")
	params.Set("numwant", "50")
	if req.Event != "" {
		params.Set("event", req.Event)
	}
	announceURL := *t.rawURL
	announceURL.RawQuery = params.Encode()

	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Get(announceURL.String())
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tracker returned status %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	return decodePeersResponse(body)
}
