package p2p

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"io"
	"net"
	"time"
)

// handshakeTimeout bounds the whole handshake exchange. It is a variable
// so tests can shorten it.
var handshakeTimeout = 15 * time.Second

// Handshake is the initial peer wire handshake (BEP 3).
type Handshake struct {
	Pstr     string
	InfoHash [20]byte
	PeerID   [20]byte
}

// defaultPeerID is our client identifier: "-BT1001-" + 12 digits.
const defaultPeerID = "-BT1001-000000000000"

// NewHandshake creates a handshake for the given info hash.
func NewHandshake(infoHash [20]byte) *Handshake {
	var peerID [20]byte
	copy(peerID[:], defaultPeerID)
	return &Handshake{
		Pstr:     "BitTorrent protocol",
		InfoHash: infoHash,
		PeerID:   peerID,
	}
}

// Serialize encodes the handshake into wire format.
// Reserved bytes advertise BEP 10 (extension protocol) and BEP 5 (DHT).
func (h *Handshake) Serialize() []byte {
	buf := make([]byte, len(h.Pstr)+49)
	buf[0] = byte(len(h.Pstr))
	curr := 1
	curr += copy(buf[curr:], h.Pstr)
	buf[curr+5] = 0x10 // extension protocol
	buf[curr+7] = 0x01 // DHT (the last bit of the reserved flags, BEP 5)
	curr += 8
	curr += copy(buf[curr:], h.InfoHash[:])
	copy(buf[curr:], h.PeerID[:])
	return buf
}

// ReadHandshake reads a handshake from the connection.
func ReadHandshake(conn net.Conn) (*Handshake, error) {
	lengthBuf := make([]byte, 1)
	if _, err := io.ReadFull(conn, lengthBuf); err != nil {
		return nil, err
	}
	pstrLen := lengthBuf[0]
	if pstrLen == 0 {
		return nil, fmt.Errorf("pstrlen cannot be 0")
	}
	handshakeBuf := make([]byte, 48+int(pstrLen))
	if _, err := io.ReadFull(conn, handshakeBuf); err != nil {
		return nil, err
	}
	var infoHash, peerID [20]byte
	copy(infoHash[:], handshakeBuf[int(pstrLen)+8:int(pstrLen)+8+20])
	copy(peerID[:], handshakeBuf[int(pstrLen)+8+20:])
	return &Handshake{
		Pstr:     string(handshakeBuf[:pstrLen]),
		InfoHash: infoHash,
		PeerID:   peerID,
	}, nil
}

// dialTimeout bounds the TCP connect to a peer. Kept short because
// many DHT-discovered peers are stale.
const dialTimeout = 5 * time.Second

// CompleteHandshake connects to a peer, sends our handshake and
// validates the peer's response matches the expected info hash.
func CompleteHandshake(peer Peer, infoHash [20]byte) (*Handshake, net.Conn, error) {
	conn, err := net.DialTimeout("tcp", peer.String(), dialTimeout)
	if err != nil {
		return nil, nil, err
	}
	conn.SetDeadline(time.Now().Add(handshakeTimeout))
	hs := NewHandshake(infoHash)
	if _, err := conn.Write(hs.Serialize()); err != nil {
		conn.Close()
		return nil, nil, err
	}
	received, err := ReadHandshake(conn)
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	if !bytes.Equal(received.InfoHash[:], infoHash[:]) {
		conn.Close()
		return nil, nil, fmt.Errorf("handshake info hash mismatch")
	}
	conn.SetDeadline(time.Time{})
	return received, conn, nil
}

// HashInfoDict computes the info hash from a raw bencoded info dict.
func HashInfoDict(raw []byte) [20]byte {
	return sha1.Sum(raw)
}
