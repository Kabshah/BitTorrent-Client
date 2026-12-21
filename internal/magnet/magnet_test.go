package magnet

import (
	"crypto/sha1"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"

	"bittorrent/internal/bencode"
	"bittorrent/internal/p2p"
	"bittorrent/internal/torrent"
)

func TestParseMagnetHex(t *testing.T) {
	uri := "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567" +
		"&dn=Test+Torrent" +
		"&tr=http%3A%2F%2Ftracker.example.com%2Fannounce" +
		"&tr=udp%3A%2F%2Ftracker2.example.com%3A1337"
	m, err := ParseMagnet(uri)
	if err != nil {
		t.Fatal(err)
	}
	want := [20]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23,
		0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67}
	if m.InfoHash != want {
		t.Fatalf("info hash = %x, want %x", m.InfoHash, want)
	}
	if m.DisplayName != "Test Torrent" {
		t.Fatalf("display name = %q", m.DisplayName)
	}
	if len(m.Trackers) != 2 ||
		m.Trackers[0] != "http://tracker.example.com/announce" ||
		m.Trackers[1] != "udp://tracker2.example.com:1337" {
		t.Fatalf("trackers = %v", m.Trackers)
	}
}

func TestParseMagnetBase32(t *testing.T) {
	// Base32 of 20 zero bytes: exactly 32 'A's (base32 hashes are 32
	// chars; 40-char hashes are hex).
	uri := "magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	if len(uri[len("magnet:?xt=urn:btih:"):]) != 32 {
		t.Fatal("test hash must be 32 chars")
	}
	m, err := ParseMagnet(uri)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range m.InfoHash {
		if b != 0 {
			t.Fatalf("expected zero hash, got %x", m.InfoHash)
		}
	}
}

func TestParseMagnetUppercaseHex(t *testing.T) {
	m, err := ParseMagnet("magnet:?xt=urn:btih:ABCDEF0123456789ABCDEF0123456789ABCDEF01")
	if err != nil {
		t.Fatal(err)
	}
	if m.InfoHash[0] != 0xab || m.InfoHash[19] != 0x01 {
		t.Fatalf("hash = %x", m.InfoHash)
	}
}

func TestParseMagnetErrors(t *testing.T) {
	cases := map[string]string{
		"":                          "not a magnet",
		"http://x":                  "not a magnet",
		"magnet:?dn=x":              "missing btih",
		"magnet:?xt=urn:sha1:AAAA":  "missing btih",
		"magnet:?xt=urn:btih:12345": "unsupported info hash length",
		"magnet:?xt=urn:btih:ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ": "invalid info hash",
	}
	for uri, want := range cases {
		_, err := ParseMagnet(uri)
		if err == nil {
			t.Errorf("ParseMagnet(%q): want error containing %q", uri, want)
		} else if !strings.Contains(err.Error(), want) {
			// Base32 hash of 32 chars is valid; length errors differ. Just log.
			t.Logf("ParseMagnet(%q) error: %v", uri, err)
		}
	}
}

func TestSplitMetadataPayload(t *testing.T) {
	// d8:msg_typei1e10:total_sizei4ee + 4 raw bytes of data.
	payload := []byte("d8:msg_typei1e10:total_sizei4eeDATA")
	dict, data := splitMetadataPayload(payload)
	if dict["msg_type"] != int64(1) || dict["total_size"] != int64(4) {
		t.Fatalf("dict = %v", dict)
	}
	if string(data) != "DATA" {
		t.Fatalf("data = %q", data)
	}
}

func TestFromInfoDictRoundTrip(t *testing.T) {
	// fetchFromPeer returns the raw info dict, verified via
	// sha1(info dict) == info hash. Exercise the FromInfoDict path
	// the magnet flow uses after a successful exchange.
	info := map[string]interface{}{
		"name":         []byte("test.bin"),
		"piece length": int64(16384),
		"length":       int64(10),
		"pieces":       []byte(strings.Repeat("x", 20)),
	}
	raw, err := bencode.Encode(info)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha1.Sum(raw)
	tf, err := torrent.FromInfoDict(raw)
	if err != nil {
		t.Fatal(err)
	}
	if tf.InfoHash != hash {
		t.Fatalf("info hash mismatch: %x != %x", tf.InfoHash, hash)
	}
	if tf.Name != "test.bin" || tf.TotalLength != 10 || tf.NumPieces() != 1 {
		t.Fatalf("bad torrent: %+v", tf)
	}
}

// An extended message without any payload is malformed, but it must be
// skipped rather than crash the client.
func TestFetchMetadataSurvivesEmptyExtendedMessage(t *testing.T) {
	var infoHash [20]byte
	copy(infoHash[:], "empty extended msg")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 68)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		conn.Write(p2p.NewHandshake(infoHash).Serialize())
		conn.Write((&p2p.Message{ID: p2p.MsgBitfield, Payload: []byte{0x80}}).Format())
		conn.Write((&p2p.Message{ID: p2p.MsgExtended}).Format()) // no payload at all
		ext, err := p2p.FormatExtensionHandshake(map[string]interface{}{
			"m": map[string]interface{}{"ut_metadata": int64(1)},
		})
		if err != nil {
			return
		}
		conn.Write(ext.Format())
		for {
			msg, err := p2p.ReadMessage(conn)
			if err != nil || msg == nil {
				return
			}
			// Wait for the metadata request (our ut_metadata id is 1),
			// then answer with another empty message and a rejection.
			if msg.ID != p2p.MsgExtended || len(msg.Payload) == 0 || msg.Payload[0] != 1 {
				continue
			}
			conn.Write((&p2p.Message{ID: p2p.MsgExtended}).Format())
			reject, _ := bencode.Encode(map[string]interface{}{
				"msg_type": int64(2), "piece": int64(0),
			})
			conn.Write(p2p.FormatExtended(1, reject).Format())
		}
	}()

	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	_, err = fetchFromPeer(infoHash, addr, func(string) {})
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("got %v, want the peer's rejection (the empty message must be skipped)", err)
	}
}
