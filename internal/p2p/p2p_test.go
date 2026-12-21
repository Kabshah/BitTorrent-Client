package p2p

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestMessageFormatAndRead(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	go func() {
		// Write with a deliberately small write to test io.ReadFull
		// handling of fragmented frames.
		msg := &Message{ID: MsgPiece, Payload: bytes.Repeat([]byte{7}, 3000)}
		client.Write(msg.Format())
	}()

	server.SetReadDeadline(time.Now().Add(2 * time.Second))
	msg, err := ReadMessage(server)
	if err != nil {
		t.Fatal(err)
	}
	if msg.ID != MsgPiece || len(msg.Payload) != 3000 {
		t.Fatalf("bad message: id=%d len=%d", msg.ID, len(msg.Payload))
	}
}

func TestReadMessageKeepAlive(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	go client.Write([]byte{0, 0, 0, 0})
	msg, err := ReadMessage(server)
	if err != nil {
		t.Fatal(err)
	}
	if msg != nil {
		t.Fatalf("expected nil keep-alive, got %v", msg)
	}
}

func TestReadMessageOversize(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	go func() {
		lenBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(lenBuf, maxMessageLength+1)
		client.Write(lenBuf)
	}()
	if _, err := ReadMessage(server); err == nil {
		t.Fatal("expected error for oversized message")
	}
}

func TestHandshakeRoundTrip(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	hs := NewHandshake([20]byte{1, 2, 3})
	go client.Write(hs.Serialize())

	got, err := ReadHandshake(server)
	if err != nil {
		t.Fatal(err)
	}
	if got.InfoHash != hs.InfoHash {
		t.Fatalf("info hash mismatch: %x != %x", got.InfoHash, hs.InfoHash)
	}
	if got.Pstr != "BitTorrent protocol" {
		t.Fatalf("pstr = %q", got.Pstr)
	}
	// Reserved bytes must advertise BEP 10 + DHT (the DHT flag is the
	// last bit of the reserved field, BEP 5).
	raw := hs.Serialize()
	if raw[1+19+5] != 0x10 || raw[1+19+7] != 0x01 {
		t.Fatalf("reserved bytes wrong: % x", raw[1+19:1+19+8])
	}
}

func TestHandshakeFragmentedRead(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	hs := NewHandshake([20]byte{9, 9})
	go func() {
		// Drip-feed the handshake byte by byte.
		for _, b := range hs.Serialize() {
			client.Write([]byte{b})
		}
	}()
	got, err := ReadHandshake(server)
	if err != nil {
		t.Fatal(err)
	}
	if got.InfoHash != hs.InfoHash {
		t.Fatal("info hash mismatch on fragmented read")
	}
}

func TestParsePeers(t *testing.T) {
	b := []byte{10, 0, 0, 1, 0x1a, 0xe1, 192, 168, 1, 5, 0, 50}
	peers, err := ParsePeers(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(peers) != 2 {
		t.Fatalf("got %d peers", len(peers))
	}
	if peers[0].String() != "10.0.0.1:6881" {
		t.Fatalf("peer0 = %s", peers[0])
	}
	if peers[1].String() != "192.168.1.5:50" {
		t.Fatalf("peer1 = %s", peers[1])
	}
	if _, err := ParsePeers([]byte{1, 2, 3, 4, 5}); err == nil {
		t.Fatal("expected error for ragged length")
	}
}

func TestRequestPayloadRoundTrip(t *testing.T) {
	payload := RequestPayload(3, 16384, 16384)
	index, begin, length, err := ParseRequest(payload)
	if err != nil {
		t.Fatal(err)
	}
	if index != 3 || begin != 16384 || length != 16384 {
		t.Fatalf("got %d %d %d", index, begin, length)
	}
}

func TestParsePieceWrongIndex(t *testing.T) {
	payload := make([]byte, 8)
	binary.BigEndian.PutUint32(payload[0:], 99)
	if _, _, err := ParsePiece(5, payload); err == nil {
		t.Fatal("expected index mismatch error")
	}
}

func TestExtensionHandshakeFormat(t *testing.T) {
	msg, err := FormatExtensionHandshake(map[string]interface{}{
		"m": map[string]interface{}{"ut_metadata": int64(1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if msg.ID != MsgExtended || msg.Payload[0] != 0 {
		t.Fatalf("bad ext handshake: %v", msg)
	}
	if !bytes.Contains(msg.Payload, []byte("ut_metadata")) {
		t.Fatalf("missing m.ut_metadata: %q", msg.Payload)
	}
}

func TestClientReadStateUpdates(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	c := &Client{Conn: client, choked: true}

	// Send unchoke then have from the "peer" side.
	go func() {
		unchoke := &Message{ID: MsgUnchoke}
		server.Write(unchoke.Format())
		have := &Message{ID: MsgHave, Payload: RequestPayload(7, 0, 0)[:4]}
		server.Write(have.Format())
	}()

	c.Conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(); err != nil {
		t.Fatal(err)
	}
	if c.IsChoked() {
		t.Fatal("still choked after unchoke")
	}
	if _, err := c.Read(); err != nil {
		t.Fatal(err)
	}
	if !c.HasPiece(7) {
		t.Fatal("have message not applied")
	}
}

// TestClientIntegration runs a full fake peer serving one block over TCP,
// exercising handshake, bitfield, request and piece flow.
func TestClientIntegration(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	var ih [20]byte
	for i := range ih {
		ih[i] = byte(i)
	}
	block := bytes.Repeat([]byte{0xAB}, BlockSize)

	peerReady := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		// Read our handshake.
		buf := make([]byte, 68)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		hs := NewHandshake(ih)
		conn.Write(hs.Serialize())
		// Send a bitfield advertising piece 0.
		bf := &Message{ID: MsgBitfield, Payload: []byte{0x80}}
		conn.Write(bf.Format())
		close(peerReady)
		// Serve requests.
		for {
			msg, err := ReadMessage(conn)
			if err != nil || msg == nil {
				return
			}
			if msg.ID != MsgRequest {
				continue
			}
			index, begin, length, err := ParseRequest(msg.Payload)
			if err != nil {
				return
			}
			payload := make([]byte, 8+length)
			binary.BigEndian.PutUint32(payload[0:], uint32(index))
			binary.BigEndian.PutUint32(payload[4:], uint32(begin))
			copy(payload[8:], block[:length])
			piece := &Message{ID: MsgPiece, Payload: payload}
			conn.Write(piece.Format())
		}
	}()

	peer := Peer{IP: net.IPv4(127, 0, 0, 1), Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
	c, err := NewClient(peer, ih)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if !c.HasPiece(0) {
		t.Fatal("bitfield not parsed")
	}
	if err := c.SendInterested(); err != nil {
		t.Fatal(err)
	}
	if err := c.SendRequest(0, 0, BlockSize); err != nil {
		t.Fatal(err)
	}
	begin, data, err := c.RecvPiece(0)
	if err != nil {
		t.Fatal(err)
	}
	if begin != 0 || len(data) != BlockSize || data[0] != 0xAB {
		t.Fatalf("bad block: begin=%d len=%d", begin, len(data))
	}
}

// A peer that accepts the connection but never answers the handshake must
// not block the caller forever.
func TestNewClientTimesOutOnSilentPeer(t *testing.T) {
	old := handshakeTimeout
	handshakeTimeout = 300 * time.Millisecond
	t.Cleanup(func() { handshakeTimeout = old })

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		var held []net.Conn
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			held = append(held, conn) // connected, but silent
		}
	}()

	peer := Peer{IP: net.IPv4(127, 0, 0, 1), Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
	done := make(chan error, 1)
	go func() {
		c, err := NewClient(peer, [20]byte{})
		if err == nil {
			c.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error from a peer that never handshakes")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("NewClient is stuck on a silent peer: the handshake has no deadline")
	}
}

// startFakePeer accepts connections on a local listener and runs serve on
// each of them.
func startFakePeer(t *testing.T, serve func(conn net.Conn)) Peer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				serve(conn)
			}(conn)
		}
	}()
	return Peer{IP: net.IPv4(127, 0, 0, 1), Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
}

// answerHandshake reads our handshake from conn and answers it.
func answerHandshake(conn net.Conn, infoHash [20]byte) bool {
	buf := make([]byte, 68)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return false
	}
	_, err := conn.Write(NewHandshake(infoHash).Serialize())
	return err == nil
}

// A peer that has nothing sends no bitfield at all: that means "no
// pieces", it is not a failure, and it must not hold the caller for long.
func TestNewClientPeerWithoutBitfield(t *testing.T) {
	old := bitfieldWait
	bitfieldWait = 300 * time.Millisecond
	t.Cleanup(func() { bitfieldWait = old })

	var infoHash [20]byte
	peer := startFakePeer(t, func(conn net.Conn) {
		if !answerHandshake(conn, infoHash) {
			return
		}
		io.Copy(io.Discard, conn) // connected, but with nothing to say
	})
	start := time.Now()
	c, err := NewClient(peer, infoHash)
	if err != nil {
		t.Fatalf("a peer with no bitfield is not an error: %v", err)
	}
	defer c.Close()
	if c.HasPiece(0) {
		t.Fatal("a silent peer was credited with pieces")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("NewClient took %s on a peer with nothing to say", took)
	}
}

// Some peers announce what they have with have messages instead.
func TestNewClientPeerAnnouncesWithHave(t *testing.T) {
	old := bitfieldWait
	bitfieldWait = 300 * time.Millisecond
	t.Cleanup(func() { bitfieldWait = old })

	var infoHash [20]byte
	peer := startFakePeer(t, func(conn net.Conn) {
		if !answerHandshake(conn, infoHash) {
			return
		}
		conn.Write((&Message{ID: MsgHave, Payload: RequestPayload(3, 0, 0)[:4]}).Format())
		io.Copy(io.Discard, conn)
	})
	c, err := NewClient(peer, infoHash)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !c.HasPiece(3) {
		t.Fatal("the have message was ignored")
	}
}

// A bitfield may also turn up after the handshake wait has ended.
func TestReadAppliesLateBitfield(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	go server.Write((&Message{ID: MsgBitfield, Payload: []byte{0xC0}}).Format())

	c := &Client{Conn: client}
	if _, err := c.Read(); err != nil {
		t.Fatal(err)
	}
	if !c.HasPiece(0) || !c.HasPiece(1) {
		t.Fatal("the late bitfield was not applied")
	}
}

// Peers drop connections that stay silent for too long: while ReadUntil
// waits, it has to keep the connection alive.
func TestReadUntilSendsKeepAliveWhenIdle(t *testing.T) {
	old := idleInterval
	idleInterval = 100 * time.Millisecond
	t.Cleanup(func() { idleInterval = old })

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	c := &Client{Conn: client, choked: true}

	keepAlives := make(chan int, 1)
	go func() {
		seen := 0
		for {
			msg, err := ReadMessage(server)
			if err != nil {
				return
			}
			if msg == nil { // a keep-alive from our side
				seen++
				if seen == 2 {
					keepAlives <- seen
					server.Write((&Message{ID: MsgUnchoke}).Format())
				}
			}
		}
	}()
	msg, err := c.ReadUntil(time.Now().Add(5 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if msg == nil || msg.ID != MsgUnchoke || c.IsChoked() {
		t.Fatalf("got message %v, want the unchoke to be applied", msg)
	}
	select {
	case <-keepAlives:
	default:
		t.Fatal("the connection went idle without a keep-alive being sent")
	}
}

// With nothing arriving, ReadUntil gives up at the deadline it was given.
func TestReadUntilReturnsAtDeadline(t *testing.T) {
	old := idleInterval
	idleInterval = 50 * time.Millisecond
	t.Cleanup(func() { idleInterval = old })

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	go io.Copy(io.Discard, server) // swallow the keep-alives

	c := &Client{Conn: client, choked: true}
	start := time.Now()
	_, err := c.ReadUntil(time.Now().Add(400 * time.Millisecond))
	if !errors.Is(err, ErrReadWindow) {
		t.Fatalf("got %v, want ErrReadWindow", err)
	}
	if took := time.Since(start); took < 400*time.Millisecond || took > 5*time.Second {
		t.Fatalf("ReadUntil returned after %s, want about 400ms", took)
	}
}

// A timeout must never leave a message half read: once the length prefix
// is in, the rest of the message is waited for.
func TestReadUntilWaitsForWholeMessage(t *testing.T) {
	old := idleInterval
	idleInterval = 50 * time.Millisecond
	t.Cleanup(func() { idleInterval = old })

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	frame := (&Message{ID: MsgHave, Payload: RequestPayload(7, 0, 0)[:4]}).Format()
	go func() {
		server.Write(frame[:4])
		time.Sleep(3 * idleInterval) // longer than the idle interval
		server.Write(frame[4:])
	}()

	c := &Client{Conn: client}
	if _, err := c.ReadUntil(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if !c.HasPiece(7) {
		t.Fatal("the message arrived in two parts and was lost")
	}
}

// A have message for a piece no torrent can have must not make the
// client allocate memory for it.
func TestHaveWithHugeIndexIsIgnored(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	go server.Write((&Message{ID: MsgHave, Payload: RequestPayload(200000000, 0, 0)[:4]}).Format())

	c := &Client{Conn: client}
	if _, err := c.Read(); err != nil {
		t.Fatal(err)
	}
	if len(c.Bitfield) > 1000 {
		t.Fatalf("%d pieces were recorded for one have message", len(c.Bitfield))
	}
}

// A bitfield claiming more pieces than any torrent can have means a
// hostile or broken peer: that connection is not worth keeping.
func TestOversizedBitfieldIsRejected(t *testing.T) {
	var infoHash [20]byte
	peer := startFakePeer(t, func(conn net.Conn) {
		answerHandshake(conn, infoHash)
		conn.Write((&Message{ID: MsgBitfield, Payload: make([]byte, 1<<20)}).Format())
		io.Copy(io.Discard, conn)
	})
	if c, err := NewClient(peer, infoHash); err == nil {
		c.Close()
		t.Fatal("a bitfield for 8 million pieces was accepted")
	}
}
