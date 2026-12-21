// Package magnet parses magnet URIs and fetches torrent metadata
// from peers using the extension protocol (BEP 10) and
// metadata exchange (BEP 9, ut_metadata).
package magnet

import (
	"context"
	"crypto/sha1"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"bittorrent/internal/bencode"
	"bittorrent/internal/p2p"
)

const (
	// ourMetadataID is the extended message ID we announce for ut_metadata.
	ourMetadataID = 1
	// metadataMsgRequest / metadataMsgData are ut_metadata message types.
	metadataMsgRequest = 0
	metadataMsgData    = 1
	// metadataPieceSize is the fixed size of each metadata piece (BEP 9).
	metadataPieceSize = 16384
)

// Magnet is a parsed magnet URI.
type Magnet struct {
	InfoHash    [20]byte
	DisplayName string
	Trackers    []string
}

// ParseMagnet parses a magnet:?xt=urn:btih:... URI.
func ParseMagnet(uri string) (*Magnet, error) {
	if !strings.HasPrefix(uri, "magnet:?") {
		return nil, fmt.Errorf("not a magnet URI")
	}
	u, err := url.Parse(uri)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	xt := q.Get("xt")
	if !strings.HasPrefix(strings.ToLower(xt), "urn:btih:") {
		return nil, fmt.Errorf("magnet missing btih xt field")
	}
	hashStr := xt[len("urn:btih:"):]
	m := &Magnet{DisplayName: q.Get("dn")}
	for _, tr := range q["tr"] {
		if dec, err := url.QueryUnescape(tr); err == nil {
			m.Trackers = append(m.Trackers, dec)
		} else {
			m.Trackers = append(m.Trackers, tr)
		}
	}
	switch len(hashStr) {
	case 40: // hex
		var hash [20]byte
		if err := decodeHex(hashStr, hash[:]); err != nil {
			return nil, fmt.Errorf("invalid info hash: %w", err)
		}
		m.InfoHash = hash
	case 32: // base32
		decoded, err := base32Decode(strings.ToUpper(hashStr))
		if err != nil {
			return nil, fmt.Errorf("invalid base32 info hash: %w", err)
		}
		copy(m.InfoHash[:], decoded)
	default:
		return nil, fmt.Errorf("unsupported info hash length %d", len(hashStr))
	}
	return m, nil
}

func decodeHex(s string, out []byte) error {
	if len(s) != len(out)*2 {
		return fmt.Errorf("bad hex length")
	}
	for i := 0; i < len(out); i++ {
		hi := hexVal(s[i*2])
		lo := hexVal(s[i*2+1])
		if hi < 0 || lo < 0 {
			return fmt.Errorf("invalid hex digit")
		}
		out[i] = byte(hi<<4 | lo)
	}
	return nil
}

func hexVal(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

const base32Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"

func base32Decode(s string) ([]byte, error) {
	bits := 0
	value := 0
	var out []byte
	for i := 0; i < len(s); i++ {
		idx := strings.IndexByte(base32Alphabet, s[i])
		if idx < 0 {
			return nil, fmt.Errorf("invalid base32 char %q", s[i])
		}
		value = value<<5 | idx
		bits += 5
		if bits >= 8 {
			out = append(out, byte(value>>(bits-8)))
			bits -= 8
		}
	}
	return out, nil
}

// maxConcurrentFetches bounds simultaneous metadata exchanges. It is
// high on purpose: peer lists are full of addresses nobody can reach, and
// each of those costs a connection timeout, so a small number here makes
// giving up on a useless list take ages.
const maxConcurrentFetches = 64

// FetchMetadata downloads the info dict from any willing peer
// using the ut_metadata extension. Returns the raw bencoded info dict.
// It stops asking peers as soon as ctx is cancelled.
func FetchMetadata(ctx context.Context, infoHash [20]byte, peers []string, progress func(msg string)) ([]byte, error) {
	if progress == nil {
		progress = func(string) {}
	}
	errs := make(chan error, len(peers))
	results := make(chan []byte, 1)
	done := make(chan struct{})
	defer close(done)

	// Semaphore capping how many peers we connect to at once.
	sem := make(chan struct{}, maxConcurrentFetches)
	var wg sync.WaitGroup
	for _, peerAddr := range peers {
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-done:
				return
			case <-ctx.Done():
				return
			}
			raw, err := fetchFromPeer(infoHash, addr, progress)
			if err != nil {
				select {
				case errs <- err:
				case <-done:
				}
				return
			}
			select {
			case results <- raw:
			case <-done:
			}
		}(peerAddr)
	}
	go func() {
		wg.Wait()
		close(errs)
	}()

	var lastErr error
	remaining := len(peers)
	for remaining > 0 {
		select {
		case raw := <-results:
			return raw, nil
		case err, ok := <-errs:
			if !ok {
				// All attempts finished; a result may still be queued.
				select {
				case raw := <-results:
					return raw, nil
				default:
				}
				if lastErr == nil {
					lastErr = fmt.Errorf("no peer had the metadata")
				}
				return nil, fmt.Errorf("failed to fetch metadata: %w", lastErr)
			}
			if err != nil {
				lastErr = err
			}
			remaining--
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no peers attempted")
	}
	return nil, fmt.Errorf("failed to fetch metadata: %w", lastErr)
}

// fetchFromPeer performs the BEP 10 + BEP 9 exchange with one peer.
func fetchFromPeer(infoHash [20]byte, addr string, progress func(string)) ([]byte, error) {
	peer, err := parsePeerAddr(addr)
	if err != nil {
		return nil, err
	}
	client, err := p2p.NewClient(peer, infoHash)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	// 1. Announce which extensions we support.
	extHandshake, err := p2p.FormatExtensionHandshake(map[string]interface{}{
		"m": map[string]interface{}{"ut_metadata": int64(ourMetadataID)},
	})
	if err != nil {
		return nil, err
	}
	if err := client.SendExtension(0, extHandshake.Payload[1:]); err != nil {
		return nil, err
	}

	// 2. Learn the peer's ut_metadata message ID. The peer's extension
	// handshake may already have arrived (some clients send it before
	// the bitfield); otherwise wait for it.
	peerMetadataID := byte(0)
	extractMetadataID := func(dict map[string]interface{}) bool {
		m, _ := dict["m"].(map[string]interface{})
		if m == nil {
			return false
		}
		if id, ok := m["ut_metadata"].(int64); ok && id > 0 {
			peerMetadataID = byte(id)
			return true
		}
		return false
	}
	deadline := time.Now().Add(15 * time.Second)
	if client.ExtHandshake != nil {
		if !extractMetadataID(client.ExtHandshake) {
			return nil, fmt.Errorf("peer does not support ut_metadata")
		}
	} else {
		client.Conn.SetReadDeadline(deadline)
		for peerMetadataID == 0 {
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("peer did not send extension handshake")
			}
			msg, err := p2p.ReadMessage(client.Conn)
			if err != nil {
				return nil, err
			}
			if msg == nil || msg.ID != p2p.MsgExtended || len(msg.Payload) == 0 || msg.Payload[0] != 0 {
				continue
			}
			client.StoreExtHandshake(msg)
			if client.ExtHandshake != nil && !extractMetadataID(client.ExtHandshake) {
				return nil, fmt.Errorf("peer does not support ut_metadata")
			}
		}
	}

	// 3. Request all metadata pieces. Requests go out with the PEER's
	// advertised ut_metadata message ID (BEP 9), not our own.
	var received []byte
	totalSize := -1
	piece := 0
	for totalSize < 0 || len(received) < totalSize {
		if totalSize >= 0 && len(received)%metadataPieceSize != 0 && len(received) < totalSize {
			// gaps can only happen on malformed peers; bail out
			return nil, fmt.Errorf("malformed metadata stream")
		}
		req, err := bencode.Encode(map[string]interface{}{
			"msg_type": int64(metadataMsgRequest),
			"piece":    int64(piece),
		})
		if err != nil {
			return nil, err
		}
		if err := client.SendExtension(peerMetadataID, req); err != nil {
			return nil, err
		}
		payload, err := readMetadataResponse(client, peerMetadataID, deadline)
		if err != nil {
			return nil, err
		}
		dict, data := splitMetadataPayload(payload)
		msgType, _ := dict["msg_type"].(int64)
		switch msgType {
		case metadataMsgData:
			if totalSize < 0 {
				if ts, ok := dict["total_size"].(int64); ok {
					totalSize = int(ts)
					if totalSize <= 0 || totalSize > 8<<20 {
						return nil, fmt.Errorf("invalid metadata size %d", totalSize)
					}
					received = make([]byte, 0, totalSize)
				} else {
					return nil, fmt.Errorf("metadata reply missing total_size")
				}
			}
			received = append(received, data...)
			piece++
			progress(fmt.Sprintf("metadata: %d/%d bytes", len(received), totalSize))
		case 2: // reject
			return nil, fmt.Errorf("peer rejected metadata request")
		default:
			return nil, fmt.Errorf("unexpected ut_metadata msg_type %d", msgType)
		}
	}

	// 4. Verify the info hash.
	if sha1.Sum(received) != infoHash {
		return nil, fmt.Errorf("metadata hash mismatch")
	}
	return received, nil
}

// readMetadataResponse waits for a ut_metadata reply sent with the
// peer's extended message ID.
func readMetadataResponse(client *p2p.Client, peerID byte, deadline time.Time) ([]byte, error) {
	client.Conn.SetReadDeadline(deadline)
	for {
		msg, err := p2p.ReadMessage(client.Conn)
		if err != nil {
			return nil, err
		}
		if msg == nil || msg.ID != p2p.MsgExtended {
			continue
		}
		if len(msg.Payload) == 0 || msg.Payload[0] != peerID {
			continue
		}
		return msg.Payload[1:], nil
	}
}

// splitMetadataPayload separates the bencoded dict from the raw data tail.
func splitMetadataPayload(payload []byte) (map[string]interface{}, []byte) {
	v, err := bencode.DecodePrefix(payload)
	if err != nil {
		return map[string]interface{}{}, nil
	}
	dict, _ := v.Value.(map[string]interface{})
	return dict, v.Rest
}

func parsePeerAddr(addr string) (p2p.Peer, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return p2p.Peer{}, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return p2p.Peer{}, err
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return p2p.Peer{}, fmt.Errorf("invalid peer IP %q", host)
	}
	return p2p.Peer{IP: ip, Port: uint16(port)}, nil
}
