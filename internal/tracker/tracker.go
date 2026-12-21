// Package tracker implements tracker announce protocols (BEP 3, BEP 15).
package tracker

import (
	"fmt"
	"net"

	"bittorrent/internal/bencode"
	"bittorrent/internal/p2p"
)

// AnnounceRequest contains the parameters sent to a tracker.
type AnnounceRequest struct {
	InfoHash   [20]byte
	PeerID     [20]byte
	Port       uint16
	Uploaded   uint64
	Downloaded uint64
	Left       uint64
	Compact    bool
	Event      string // "", "started", "stopped", "completed"
}

// AnnounceResponse is the parsed tracker reply.
type AnnounceResponse struct {
	Interval int
	Peers    []p2p.Peer
}

// Tracker is the interface implemented by HTTP and UDP trackers.
type Tracker interface {
	Announce(req AnnounceRequest) (*AnnounceResponse, error)
}

// NewTracker creates a tracker from a URL string (http://, https:// or udp://).
func NewTracker(rawURL string) (Tracker, error) {
	if len(rawURL) >= 6 && rawURL[:6] == "udp://" {
		return NewUDPTracker(rawURL)
	}
	return NewHTTPTracker(rawURL)
}

// decodePeersResponse parses a standard bencoded tracker reply.
func decodePeersResponse(data []byte) (*AnnounceResponse, error) {
	v, err := bencode.Decode(data)
	if err != nil {
		return nil, err
	}
	dict, ok := v.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("tracker response is not a dict")
	}
	if failure, ok := dict["failure reason"].([]byte); ok {
		return nil, fmt.Errorf("tracker failure: %s", failure)
	}
	resp := &AnnounceResponse{}
	if interval, ok := dict["interval"].(int64); ok {
		resp.Interval = int(interval)
	}
	peersRaw, ok := dict["peers"]
	if !ok {
		return nil, fmt.Errorf("tracker response missing peers")
	}
	// Compact mode: peers is a byte string.
	if peerBytes, ok := peersRaw.([]byte); ok {
		resp.Peers, err = p2p.ParsePeers(peerBytes)
		if err != nil {
			return nil, err
		}
		return resp, nil
	}
	// Non-compact mode: peers is a list of dicts.
	peerList, ok := peersRaw.([]interface{})
	if !ok {
		return nil, fmt.Errorf("unsupported peers format")
	}
	for _, item := range peerList {
		pd, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		ip, _ := pd["ip"].([]byte)
		port, _ := pd["port"].(int64)
		peerIP := net.ParseIP(string(ip))
		if peerIP == nil {
			continue
		}
		resp.Peers = append(resp.Peers, p2p.Peer{IP: peerIP, Port: uint16(port)})
	}
	return resp, nil
}
