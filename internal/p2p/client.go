package p2p

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"bittorrent/internal/bencode"
)

const (
	// BlockSize is the number of bytes requested per block (16 KiB, BEP 3).
	BlockSize = 16384
	// MaxBacklog is how many unfulfilled requests we keep in flight per peer.
	MaxBacklog = 5
	// maxPieces is more pieces than any real torrent has (with 256 KiB
	// pieces this would be a 256 GiB torrent). A peer that talks about
	// more is not taken seriously: without the bound, one have message
	// could make the client allocate gigabytes.
	maxPieces = 1 << 20
)

// Timeouts. They are variables so tests can shorten them.
var (
	// readTimeout is how long the rest of a message may take once its
	// length prefix has arrived.
	readTimeout = 90 * time.Second
	// bitfieldWait is how long readBitfield waits for the peer's first
	// messages after the handshake. A peer that has nothing sends nothing,
	// so this much silence means "no pieces" rather than failure.
	bitfieldWait = 5 * time.Second
	// idleInterval is how long a connection may stay silent before a
	// keep-alive is sent: peers drop connections that stay quiet for a
	// couple of minutes.
	idleInterval = 60 * time.Second
)

// Client is a bidirectional connection to a single peer.
type Client struct {
	Conn     net.Conn
	PeerID   [20]byte
	Bitfield []bool
	// ExtHandshake holds the peer's BEP 10 extension handshake, once
	// received (peers may send it before or after the bitfield).
	ExtHandshake map[string]interface{}
	peer         Peer
	choked       bool
	// lastActive is when anything last crossed the connection, either
	// way; it drives the keep-alive timer.
	lastActive time.Time
}

// NewClient connects to a peer, handshakes and reads its bitfield.
func NewClient(peer Peer, infoHash [20]byte) (*Client, error) {
	return CompleteHandshakeWithClient(peer, infoHash, NewHandshake(infoHash).PeerID)
}

// CompleteHandshakeWithClient connects and performs the handshake,
// then reads the peer's bitfield message if one is sent.
func CompleteHandshakeWithClient(peer Peer, infoHash [20]byte, peerID [20]byte) (*Client, error) {
	conn, err := net.DialTimeout("tcp", peer.String(), dialTimeout)
	if err != nil {
		return nil, err
	}
	// A peer may accept the connection and then stay silent: bound the
	// handshake so it cannot hold a caller forever.
	conn.SetDeadline(time.Now().Add(handshakeTimeout))
	c := &Client{
		Conn:       conn,
		peer:       peer,
		choked:     true,
		lastActive: time.Now(),
	}
	c.PeerID = peerID
	if err := c.doHandshake(infoHash); err != nil {
		conn.Close()
		return nil, err
	}
	conn.SetDeadline(time.Time{})
	if err := c.readBitfield(); err != nil {
		conn.Close()
		return nil, err
	}
	return c, nil
}

func (c *Client) doHandshake(infoHash [20]byte) error {
	hs := NewHandshake(infoHash)
	c.PeerID = hs.PeerID
	if _, err := c.Conn.Write(hs.Serialize()); err != nil {
		return err
	}
	received, err := ReadHandshake(c.Conn)
	if err != nil {
		return err
	}
	if received.InfoHash != infoHash {
		return fmt.Errorf("handshake info hash mismatch")
	}
	c.PeerID = received.PeerID
	return nil
}

// readBitfield waits for the peer's piece availability. Peers send a
// bitfield, or Have messages, or (commonly with modern clients) their
// BEP 10 extension handshake first — all of that must be tolerated. A
// peer that has nothing sends nothing at all, so once it has been quiet
// for bitfieldWait it is taken to have no pieces rather than failed.
func (c *Client) readBitfield() error {
	for {
		c.Conn.SetReadDeadline(time.Now().Add(bitfieldWait))
		msg, err := ReadMessage(c.Conn)
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				return nil // nothing (more) to announce
			}
			return err
		}
		c.lastActive = time.Now()
		switch {
		case msg == nil:
			// Keep-alive: peer announced nothing yet; that is allowed.
			return nil
		case msg.ID == MsgBitfield:
			bitfield, err := parsePeerBitfield(msg.Payload)
			if err != nil {
				return err
			}
			c.Bitfield = bitfield
			return nil
		case msg.ID == MsgHave:
			if c.Bitfield == nil {
				c.Bitfield = []bool{}
			}
			index, err := ParseHave(msg.Payload)
			if err != nil {
				return err
			}
			c.setHasPiece(index)
		case msg.ID == MsgExtended:
			c.StoreExtHandshake(msg)
		default:
			// Ignore any other message until the bitfield arrives.
		}
	}
}

// StoreExtHandshake captures the peer's BEP 10 extension handshake.
func (c *Client) StoreExtHandshake(msg *Message) {
	if len(msg.Payload) == 0 || msg.Payload[0] != 0 || c.ExtHandshake != nil {
		return
	}
	if v, err := bencode.Decode(msg.Payload[1:]); err == nil {
		if dict, ok := v.(map[string]interface{}); ok {
			c.ExtHandshake = dict
		}
	}
}

func parseBitfield(b []byte) []bool {
	bits := make([]bool, len(b)*8)
	for i, bt := range b {
		for bit := 0; bit < 8; bit++ {
			if bt&(0x80>>uint(bit)) != 0 {
				bits[i*8+bit] = true
			}
		}
	}
	return bits
}

// parsePeerBitfield decodes a bitfield, refusing one that claims more
// pieces than any torrent can have: that peer is broken or hostile.
func parsePeerBitfield(payload []byte) ([]bool, error) {
	if len(payload) > (maxPieces+7)/8 {
		return nil, fmt.Errorf("bitfield claims %d pieces", len(payload)*8)
	}
	return parseBitfield(payload), nil
}

func (c *Client) setHasPiece(index int) {
	if index >= maxPieces {
		return // no torrent is this big; see maxPieces
	}
	if index < len(c.Bitfield) {
		c.Bitfield[index] = true
		return
	}
	extended := make([]bool, index+1)
	copy(extended, c.Bitfield)
	extended[index] = true
	c.Bitfield = extended
}

// HasPiece reports whether the peer advertised the given piece.
func (c *Client) HasPiece(index int) bool {
	return index < len(c.Bitfield) && c.Bitfield[index]
}

// IsChoked reports whether the peer is currently choking us.
func (c *Client) IsChoked() bool { return c.choked }

// Read processes one incoming message and updates client state.
// Returns the message so callers can handle piece data; nil = keep-alive.
func (c *Client) Read() (*Message, error) {
	c.Conn.SetReadDeadline(time.Now().Add(readTimeout))
	msg, err := ReadMessage(c.Conn)
	if err != nil {
		return nil, err
	}
	c.lastActive = time.Now()
	return msg, c.apply(msg)
}

// apply updates the client state from a message the peer sent.
func (c *Client) apply(msg *Message) error {
	if msg == nil {
		return nil // keep-alive
	}
	switch msg.ID {
	case MsgChoke:
		c.choked = true
	case MsgUnchoke:
		c.choked = false
	case MsgHave:
		index, err := ParseHave(msg.Payload)
		if err != nil {
			return err
		}
		c.setHasPiece(index)
	case MsgBitfield:
		// Sent right after the handshake by most peers, but a slow one
		// may send it later than readBitfield was willing to wait.
		if c.Bitfield == nil {
			bitfield, err := parsePeerBitfield(msg.Payload)
			if err != nil {
				return err
			}
			c.Bitfield = bitfield
		}
	case MsgExtended:
		c.StoreExtHandshake(msg)
	}
	return nil
}

// ErrReadWindow is returned by ReadUntil when no message arrived before
// the deadline it was given.
var ErrReadWindow = errors.New("p2p: no message before the deadline")

// ReadUntil reads the next message like Read, but waits through silence:
// a keep-alive is sent whenever the connection has been idle for
// idleInterval, until a message arrives or deadline passes.
func (c *Client) ReadUntil(deadline time.Time) (*Message, error) {
	if c.lastActive.IsZero() {
		c.lastActive = time.Now()
	}
	for {
		wait := time.Until(deadline)
		if tillKeepAlive := idleInterval - time.Since(c.lastActive); tillKeepAlive < wait {
			wait = tillKeepAlive
		}
		if wait <= 0 {
			return nil, ErrReadWindow
		}
		// Only the length prefix is waited for here. Once it is in, the
		// rest of the message is read in full whatever the timers say,
		// so a timeout can never leave the stream half consumed.
		c.Conn.SetReadDeadline(time.Now().Add(wait))
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(c.Conn, lenBuf); err != nil {
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				return nil, err
			}
			if !time.Now().Before(deadline) {
				return nil, ErrReadWindow
			}
			// Idle, not gone: say we are still here and wait on.
			if err := c.SendKeepAlive(); err != nil {
				return nil, err
			}
			continue
		}
		c.Conn.SetReadDeadline(time.Now().Add(readTimeout))
		msg, err := readMessageBody(c.Conn, binary.BigEndian.Uint32(lenBuf))
		if err != nil {
			return nil, err
		}
		c.lastActive = time.Now()
		return msg, c.apply(msg)
	}
}

// SendKeepAlive tells the peer we are still here: a message with no
// content at all.
func (c *Client) SendKeepAlive() error {
	c.lastActive = time.Now() // our own traffic counts against idleness
	return c.write(nil)       // Format renders a nil message as a keep-alive
}

func (c *Client) write(msg *Message) error {
	c.Conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_, err := c.Conn.Write(msg.Format())
	return err
}

// SendInterested tells the peer we want to download.
func (c *Client) SendInterested() error {
	return c.write(&Message{ID: MsgInterested})
}

// SendNotInterested tells the peer we no longer want to download.
func (c *Client) SendNotInterested() error {
	return c.write(&Message{ID: MsgNotInterested})
}

// SendUnchoke tells the peer we allow them to download from us.
func (c *Client) SendUnchoke() error {
	return c.write(&Message{ID: MsgUnchoke})
}

// SendRequest asks the peer for a block.
func (c *Client) SendRequest(index, begin, length int) error {
	return c.write(&Message{
		ID:      MsgRequest,
		Payload: RequestPayload(index, begin, length),
	})
}

// SendHave announces we have a piece.
func (c *Client) SendHave(index int) error {
	payload := make([]byte, 4)
	payload[0] = byte(index >> 24)
	payload[1] = byte(index >> 16)
	payload[2] = byte(index >> 8)
	payload[3] = byte(index)
	return c.write(&Message{ID: MsgHave, Payload: payload})
}

// SendExtension sends a BEP 10 extended message.
func (c *Client) SendExtension(extID byte, payload []byte) error {
	return c.write(FormatExtended(extID, payload))
}

// RecvPiece waits until the peer sends us the requested piece block,
// re-requesting if needed. Returns the block offset and data.
func (c *Client) RecvPiece(index int) (int, []byte, error) {
	c.Conn.SetReadDeadline(time.Now().Add(readTimeout))
	for {
		msg, err := c.Read()
		if err != nil {
			return 0, nil, err
		}
		if msg == nil {
			continue // keep-alive
		}
		if msg.ID != MsgPiece {
			continue // ignore unrelated messages while waiting
		}
		begin, block, err := ParsePiece(index, msg.Payload)
		if err != nil {
			return 0, nil, err
		}
		if len(block) == 0 {
			return 0, nil, fmt.Errorf("peer sent empty piece block")
		}
		return begin, block, nil
	}
}

// Close terminates the connection.
func (c *Client) Close() error {
	return c.Conn.Close()
}
