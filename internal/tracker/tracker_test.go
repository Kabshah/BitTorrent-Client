package tracker

import (
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"bittorrent/internal/bencode"
)

func TestDecodeCompactPeersResponse(t *testing.T) {
	body, err := bencode.Encode(map[string]interface{}{
		"interval": int64(1800),
		"peers":    []byte{10, 0, 0, 1, 0x1a, 0xe1, 127, 0, 0, 1, 0x00, 0x50},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := decodePeersResponse(body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Interval != 1800 {
		t.Fatalf("interval = %d", resp.Interval)
	}
	if len(resp.Peers) != 2 || resp.Peers[0].String() != "10.0.0.1:6881" || resp.Peers[1].String() != "127.0.0.1:80" {
		t.Fatalf("peers = %v", resp.Peers)
	}
}

func TestDecodeNonCompactPeersResponse(t *testing.T) {
	body, err := bencode.Encode(map[string]interface{}{
		"interval": int64(60),
		"peers": []interface{}{
			map[string]interface{}{
				"ip":   []byte("8.8.8.8"),
				"port": int64(1337),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := decodePeersResponse(body)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Peers) != 1 || resp.Peers[0].String() != "8.8.8.8:1337" {
		t.Fatalf("peers = %v", resp.Peers)
	}
}

func TestDecodeFailureReason(t *testing.T) {
	body, _ := bencode.Encode(map[string]interface{}{
		"failure reason": []byte("torrent not found"),
	})
	if _, err := decodePeersResponse(body); err == nil {
		t.Fatal("expected failure reason error")
	}
}

func TestNewTrackerSchemes(t *testing.T) {
	if _, err := NewTracker("udp://tracker.example.com:6969/announce"); err != nil {
		t.Fatalf("udp tracker: %v", err)
	}
	if _, err := NewTracker("http://tracker.example.com/announce"); err != nil {
		t.Fatalf("http tracker: %v", err)
	}
	if _, err := NewTracker("ftp://bad.example.com/announce"); err == nil {
		t.Fatal("expected error for ftp scheme")
	}
}

func TestNewUDPTrackerParsing(t *testing.T) {
	tr, err := NewUDPTracker("udp://tracker.example.com:6969/announce")
	if err != nil {
		t.Fatal(err)
	}
	if tr.host != "tracker.example.com" || tr.port != 6969 {
		t.Fatalf("host=%s port=%d", tr.host, tr.port)
	}
	// Also without /announce suffix.
	tr, err = NewUDPTracker("udp://t.example.com:80")
	if err != nil {
		t.Fatal(err)
	}
	if tr.port != 80 {
		t.Fatalf("port = %d", tr.port)
	}
}

// Private trackers keep their key in the announce URL's query string; an
// announce must add its parameters without dropping it.
func TestHTTPAnnounceKeepsTrackerQuery(t *testing.T) {
	seen := make(chan url.Values, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.URL.Query()
		fmt.Fprint(w, "d8:intervali60e5:peers0:e")
	}))
	defer srv.Close()
	tr, err := NewHTTPTracker(srv.URL + "/announce?passkey=secret")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Announce(AnnounceRequest{Port: 6881, Left: 1}); err != nil {
		t.Fatal(err)
	}
	got := <-seen
	if got.Get("passkey") != "secret" {
		t.Fatalf("the tracker did not get the passkey from its own URL: %s", got.Encode())
	}
	if len(got.Get("info_hash")) != 20 || len(got.Get("peer_id")) != 20 || got.Get("left") != "1" {
		t.Fatalf("announce parameters missing: %s", got.Encode())
	}
}

func TestDecodeFailureReasonNotAString(t *testing.T) {
	// A malformed reply must become an error, not a panic.
	body, _ := bencode.Encode(map[string]interface{}{"failure reason": int64(5)})
	if _, err := decodePeersResponse(body); err == nil {
		t.Fatal("expected an error")
	}
}

// startFakeUDPTracker answers BEP 15 connect and announce requests the
// way a real tracker does, returning a single peer.
func startFakeUDPTracker(t *testing.T) (host string, port int) {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			var reply []byte
			switch {
			case n >= 16 && binary.BigEndian.Uint64(buf[0:8]) == udpMagic:
				// Connect: echo the transaction id, hand out a connection id.
				reply = make([]byte, 16)
				copy(reply[4:8], buf[12:16])
				binary.BigEndian.PutUint64(reply[8:], 0x1234)
			case n >= 98 && binary.BigEndian.Uint64(buf[0:8]) == 0x1234 && binary.BigEndian.Uint32(buf[8:12]) == 1:
				// Announce: action, transaction id, interval, leechers,
				// seeders, then one compact peer.
				reply = make([]byte, 20+6)
				binary.BigEndian.PutUint32(reply[0:4], 1)
				copy(reply[4:8], buf[12:16])
				binary.BigEndian.PutUint32(reply[8:12], 1800)
				copy(reply[20:24], net.IPv4(10, 0, 0, 1).To4())
				binary.BigEndian.PutUint16(reply[24:26], 6881)
			default:
				continue
			}
			conn.WriteToUDP(reply, from)
		}
	}()
	return conn.LocalAddr().(*net.UDPAddr).IP.String(), conn.LocalAddr().(*net.UDPAddr).Port
}

// Announcing to several UDP trackers at once (collectPeers does) must not
// fail because every announce tries to own the port it advertises.
func TestUDPAnnouncesDoNotBindAdvertisedPort(t *testing.T) {
	host, port := startFakeUDPTracker(t)
	tr, err := NewUDPTracker(fmt.Sprintf("udp://%s:%d/announce", host, port))
	if err != nil {
		t.Fatal(err)
	}
	req := AnnounceRequest{Port: 6881, Left: 1}
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := tr.Announce(req)
			if err != nil {
				errs <- err
				return
			}
			if len(resp.Peers) != 1 || resp.Peers[0].String() != "10.0.0.1:6881" {
				errs <- fmt.Errorf("peers = %v", resp.Peers)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// The BEP 15 wire codes for the announce events of BEP 3.
func TestEventCode(t *testing.T) {
	cases := map[string]uint32{"": 0, "none": 0, "completed": 1, "started": 2, "stopped": 3}
	for event, want := range cases {
		if got := eventCode(event); got != want {
			t.Errorf("eventCode(%q) = %d, want %d", event, got, want)
		}
	}
}

// A dead tracker has to be given up on quickly: there are usually a few
// in a torrent's list, and the start cannot wait for them.
func TestUDPTrackerGivesUpOnDeadTracker(t *testing.T) {
	old := udpAttemptTimeout
	udpAttemptTimeout = 100 * time.Millisecond
	t.Cleanup(func() { udpAttemptTimeout = old })

	// A port nobody listens on.
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	port := probe.LocalAddr().(*net.UDPAddr).Port
	probe.Close()

	tr, err := NewUDPTracker(fmt.Sprintf("udp://127.0.0.1:%d/announce", port))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := tr.Announce(AnnounceRequest{Port: 6881}); err == nil {
		t.Fatal("expected an error from a tracker that is not there")
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("giving up on a dead tracker took %s", took)
	}
}
