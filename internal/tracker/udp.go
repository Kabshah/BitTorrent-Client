package tracker

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"bittorrent/internal/p2p"
)

const udpMagic = 0x41727101980 // magic constant from BEP 15

// udpAttempts is how often a request is sent to a tracker before it is
// given up on, and udpAttemptTimeout how long each try waits for the
// answer. Dead trackers are common and must not hold up the start. The
// timeout is a variable so tests can shorten it.
const udpAttempts = 2

var udpAttemptTimeout = 4 * time.Second

// eventCode maps an announce event name to its BEP 15 wire code.
func eventCode(event string) uint32 {
	switch event {
	case "started":
		return 2
	case "stopped":
		return 3
	case "completed":
		return 1
	default:
		return 0
	}
}

// UDPTracker implements the UDP tracker protocol (BEP 15).
type UDPTracker struct {
	host string
	port int
}

// NewUDPTracker parses a udp://host:port/announce URL.
func NewUDPTracker(raw string) (*UDPTracker, error) {
	s := strings.TrimPrefix(raw, "udp://")
	s = strings.TrimSuffix(s, "/announce")
	s = strings.TrimSuffix(s, "/")
	host, portStr, err := net.SplitHostPort(s)
	if err != nil {
		return nil, fmt.Errorf("invalid udp tracker URL %q: %w", raw, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("invalid udp tracker port: %w", err)
	}
	return &UDPTracker{host: host, port: port}, nil
}

// conn opens a UDP socket on an ephemeral local port. The port advertised
// to the tracker (req.Port) is unrelated: binding the socket to it would
// make concurrent announces fail, or all of them if another client is
// already listening on that port.
func (t *UDPTracker) conn() (*net.UDPConn, error) {
	addr := &net.UDPAddr{Port: 0}
	return net.ListenUDP("udp", addr)
}

// exchange performs one request/response round trip with a random
// transaction ID written at txidOffset (per BEP 15: 12 for connect,
// 84 for announce).
func (t *UDPTracker) exchange(conn *net.UDPConn, server *net.UDPAddr, req []byte, txidOffset int, minReply int) ([]byte, error) {
	randBuf := make([]byte, 4)
	rand.Read(randBuf)
	copy(req[txidOffset:txidOffset+4], randBuf)
	txID := binary.BigEndian.Uint32(randBuf)

	for attempt := 0; attempt < udpAttempts; attempt++ {
		if _, err := conn.WriteToUDP(req, server); err != nil {
			return nil, err
		}
		conn.SetReadDeadline(time.Now().Add(udpAttemptTimeout))
		buf := make([]byte, 2048)
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			continue // timeout, retry
		}
		if n < minReply {
			return nil, fmt.Errorf("udp reply too short: %d bytes", n)
		}
		if binary.BigEndian.Uint32(buf[4:8]) != txID {
			return nil, fmt.Errorf("transaction id mismatch")
		}
		return buf[:n], nil
	}
	return nil, fmt.Errorf("udp tracker timed out")
}

// Announce performs the connect + announce sequence.
func (t *UDPTracker) Announce(req AnnounceRequest) (*AnnounceResponse, error) {
	server, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", t.host, t.port))
	if err != nil {
		return nil, err
	}
	conn, err := t.conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// 1. Connect: obtain a connection ID.
	connectReq := make([]byte, 16)
	binary.BigEndian.PutUint64(connectReq[0:], udpMagic)
	binary.BigEndian.PutUint32(connectReq[8:], 0) // action = connect
	reply, err := t.exchange(conn, server, connectReq, 12, 16)
	if err != nil {
		return nil, fmt.Errorf("udp connect: %w", err)
	}
	// Connect reply: action (4 bytes), transaction id (4), connection id (8).
	if binary.BigEndian.Uint32(reply[0:4]) != 0 {
		return nil, fmt.Errorf("udp connect: bad action in reply")
	}
	connID := binary.BigEndian.Uint64(reply[8:16])

	// 2. Announce (BEP 15 wire layout):
	// 0-8 connection id, 8-12 action, 12-16 transaction id,
	// 16-36 info hash, 36-56 peer id, 56-64 downloaded, 64-72 left,
	// 72-80 uploaded, 80-84 event, 84-88 IP, 88-92 key, 92-96 numwant,
	// 96-98 port.
	announceReq := make([]byte, 98)
	binary.BigEndian.PutUint64(announceReq[0:], connID)
	binary.BigEndian.PutUint32(announceReq[8:], 1) // action = announce
	copy(announceReq[16:], req.InfoHash[:])
	copy(announceReq[36:], req.PeerID[:])
	binary.BigEndian.PutUint64(announceReq[56:], req.Downloaded)
	binary.BigEndian.PutUint64(announceReq[64:], req.Left)
	binary.BigEndian.PutUint64(announceReq[72:], req.Uploaded)
	binary.BigEndian.PutUint32(announceReq[80:], eventCode(req.Event))
	binary.BigEndian.PutUint32(announceReq[84:], 0)  // ip = default
	binary.BigEndian.PutUint32(announceReq[88:], 0)  // key
	binary.BigEndian.PutUint32(announceReq[92:], 50) // numwant
	binary.BigEndian.PutUint16(announceReq[96:], req.Port)
	reply, err = t.exchange(conn, server, announceReq, 12, 20)
	if err != nil {
		return nil, fmt.Errorf("udp announce: %w", err)
	}
	// Announce reply: action (4), transaction id (4), interval (4),
	// leechers (4), seeders (4), then compact peers.
	if binary.BigEndian.Uint32(reply[0:4]) != 1 {
		return nil, fmt.Errorf("udp announce: bad action in reply")
	}
	resp := &AnnounceResponse{
		Interval: int(binary.BigEndian.Uint32(reply[8:12])),
	}
	resp.Peers, err = p2p.ParsePeers(reply[20:])
	if err != nil {
		return nil, err
	}
	return resp, nil
}
