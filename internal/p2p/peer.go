package p2p

import (
	"fmt"
	"net"
	"strconv"
)

// Peer is a single BitTorrent peer address.
type Peer struct {
	IP   net.IP
	Port uint16
}

// String formats the peer as "IP:Port".
func (p Peer) String() string {
	return net.JoinHostPort(p.IP.String(), fmt.Sprintf("%d", p.Port))
}

// ParsePeerString parses an "ip:port" address into a Peer.
func ParsePeerString(s string) (Peer, error) {
	host, portStr, err := net.SplitHostPort(s)
	if err != nil {
		return Peer{}, err
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return Peer{}, fmt.Errorf("invalid peer IP %q", host)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return Peer{}, fmt.Errorf("invalid peer port %q", portStr)
	}
	return Peer{IP: ip, Port: uint16(port)}, nil
}

// ParsePeers converts the compact peer format (6 bytes per peer)
// used by trackers and DHT into a slice of Peers.
func ParsePeers(b []byte) ([]Peer, error) {
	const peerSize = 6
	n := len(b) / peerSize
	if len(b)%peerSize != 0 {
		return nil, fmt.Errorf("invalid peers length %d", len(b))
	}
	peers := make([]Peer, 0, n)
	for i := 0; i < n; i++ {
		offset := i * peerSize
		peers = append(peers, Peer{
			IP:   net.IP(b[offset : offset+4]),
			Port: uint16(b[offset+4])<<8 | uint16(b[offset+5]),
		})
	}
	return peers, nil
}
