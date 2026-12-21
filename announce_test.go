package main

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"bittorrent/internal/bencode"
	"bittorrent/internal/magnet"
	"bittorrent/internal/p2p"
	"bittorrent/internal/torrent"
)

// startRecordingTracker runs an HTTP tracker on localhost that records
// every announce it receives, answering each with peers.
func startRecordingTracker(t *testing.T, peers ...p2p.Peer) (rawURL string, seen <-chan url.Values) {
	t.Helper()
	announces := make(chan url.Values, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		announces <- r.URL.Query()
		compact := make([]byte, 0, 6*len(peers))
		for _, peer := range peers {
			compact = append(compact, peer.IP.To4()...)
			compact = binary.BigEndian.AppendUint16(compact, peer.Port)
		}
		body, _ := bencode.Encode(map[string]interface{}{
			"interval": int64(60),
			"peers":    compact,
		})
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/announce", announces
}

// startTrackerWithPeer runs an HTTP tracker on localhost that answers
// every announce with peer.
func startTrackerWithPeer(t *testing.T, peer p2p.Peer) string {
	t.Helper()
	rawURL, _ := startRecordingTracker(t, peer)
	return rawURL
}

// startBlackhole runs a TCP listener that accepts connections and never
// answers, like a tracker that is down.
func startBlackhole(t *testing.T) string {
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
			go io.Copy(io.Discard, conn) // hold the connection, say nothing
		}
	}()
	return "http://" + listener.Addr().String() + "/announce"
}

// deadPeer runs a listener on localhost that hangs up on everyone: to
// the downloader it is a peer that is never any use.
func deadPeer(t *testing.T) p2p.Peer {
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
			conn.Close()
		}
	}()
	return p2p.Peer{IP: net.IPv4(127, 0, 0, 1), Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
}

// nextAnnounce returns the next announce the tracker received.
func nextAnnounce(t *testing.T, seen <-chan url.Values) url.Values {
	t.Helper()
	select {
	case got := <-seen:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("the tracker received no announce")
		return nil
	}
}

// onePieceTorrent builds a single-piece torrent and returns it with its
// info dict as encoded and its content.
func onePieceTorrent(t *testing.T) (tor *torrent.TorrentFile, infoRaw, data []byte) {
	t.Helper()
	data = bytes.Repeat([]byte{7}, p2p.BlockSize)
	sum := sha1.Sum(data)
	raw, err := bencode.Encode(map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("one.bin"),
			"length":       int64(len(data)),
			"piece length": int64(p2p.BlockSize),
			"pieces":       sum[:],
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if infoRaw, err = bencode.RawDictValue(raw, "info"); err != nil {
		t.Fatal(err)
	}
	if tor, err = torrent.FromInfoDict(infoRaw); err != nil {
		t.Fatal(err)
	}
	return tor, infoRaw, data
}

// startSeeder serves a one-piece torrent from a local listener.
func startSeeder(t *testing.T, infoHash [20]byte, data []byte) p2p.Peer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })

	greeting := p2p.NewHandshake(infoHash).Serialize()
	greeting = append(greeting, (&p2p.Message{ID: p2p.MsgBitfield, Payload: []byte{0x80}}).Format()...)
	greeting = append(greeting, (&p2p.Message{ID: p2p.MsgUnchoke}).Format()...)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 68)
				if _, err := io.ReadFull(conn, buf); err != nil {
					return
				}
				if _, err := conn.Write(greeting); err != nil {
					return
				}
				for {
					msg, err := p2p.ReadMessage(conn)
					if err != nil || msg == nil {
						return
					}
					if msg.ID != p2p.MsgRequest {
						continue
					}
					payload := make([]byte, 8+len(data)) // piece 0, offset 0
					copy(payload[8:], data)
					if _, err := conn.Write((&p2p.Message{ID: p2p.MsgPiece, Payload: payload}).Format()); err != nil {
						return
					}
				}
			}(conn)
		}
	}()
	return p2p.Peer{IP: net.IPv4(127, 0, 0, 1), Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
}

// stubDHT makes the DHT lookup answer with peers right away, instead of
// asking the real network.
func stubDHT(t *testing.T, peers ...string) {
	t.Helper()
	old := dhtLookup
	dhtLookup = func([20]byte) []string { return peers }
	t.Cleanup(func() { dhtLookup = old })
}

// announceStep is one announce as the tracker should see it.
type announceStep struct{ event, downloaded, left string }

// wantAnnounces fails unless the tracker's next announces are exactly
// these, in order, and nothing follows them.
func wantAnnounces(t *testing.T, seen <-chan url.Values, infoHash [20]byte, want ...announceStep) {
	t.Helper()
	for _, w := range want {
		a := nextAnnounce(t, seen)
		if a.Get("event") != w.event || a.Get("downloaded") != w.downloaded || a.Get("left") != w.left {
			t.Fatalf("announce = %s, want %s with downloaded=%s left=%s", a.Encode(), w.event, w.downloaded, w.left)
		}
		if a.Get("info_hash") != string(infoHash[:]) {
			t.Fatalf("announce is for another torrent: %x", a.Get("info_hash"))
		}
	}
	select {
	case extra := <-seen:
		t.Fatalf("unexpected extra announce: %s", extra.Encode())
	default:
	}
}

// downloadFromFile runs the download command on a .torrent file for the
// one-piece torrent, and returns what it wrote along with its result.
func downloadFromFile(t *testing.T, infoRaw []byte, trackers []string) (content []byte, err error) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "one.torrent")
	if err := os.WriteFile(path, torrent.Metainfo(infoRaw, trackers), 0o644); err != nil {
		t.Fatal(err)
	}
	err = cmdDownload(path, filepath.Join(dir, "out"))
	content, readErr := os.ReadFile(filepath.Join(dir, "out", "one.bin"))
	if readErr != nil {
		t.Fatalf("nothing was written (the command said: %v): %v", err, readErr)
	}
	return content, err
}

// The whole life of a download, as a tracker sees it: "started", then
// "completed" and "stopped" once the file is on disk.
func TestCmdDownloadAsTheTrackerSeesIt(t *testing.T) {
	tor, infoRaw, data := onePieceTorrent(t)
	peer := startSeeder(t, tor.InfoHash, data)
	trackerURL, seen := startRecordingTracker(t, peer)
	stubDHT(t)

	content, err := downloadFromFile(t, infoRaw, []string{trackerURL})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, data) {
		t.Fatal("the downloaded file is wrong")
	}
	wantAnnounces(t, seen, tor.InfoHash,
		announceStep{"started", "0", "16384"},
		announceStep{"completed", "16384", "0"},
		announceStep{"stopped", "16384", "0"})
}

// When no tracker has a peer, the DHT's are used.
func TestCmdDownloadFallsBackToTheDHT(t *testing.T) {
	tor, infoRaw, data := onePieceTorrent(t)
	seeder := startSeeder(t, tor.InfoHash, data)
	trackerURL, seen := startRecordingTracker(t) // knows nobody
	stubDHT(t, seeder.String())

	content, err := downloadFromFile(t, infoRaw, []string{trackerURL})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, data) {
		t.Fatal("the downloaded file is wrong")
	}
	wantAnnounces(t, seen, tor.InfoHash,
		announceStep{"started", "0", "16384"},
		announceStep{"completed", "16384", "0"},
		announceStep{"stopped", "16384", "0"})
}

// The trackers' peers get the first try, but when they do not deliver
// the DHT's get one too, without the user having to start over.
func TestCmdDownloadTriesTheDHTsPeersAfterTheTrackersFail(t *testing.T) {
	tor, infoRaw, data := onePieceTorrent(t)
	seeder := startSeeder(t, tor.InfoHash, data)
	trackerURL, seen := startRecordingTracker(t, deadPeer(t))
	stubDHT(t, seeder.String())

	content, err := downloadFromFile(t, infoRaw, []string{trackerURL})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content, data) {
		t.Fatal("the downloaded file is wrong")
	}
	wantAnnounces(t, seen, tor.InfoHash,
		announceStep{"started", "0", "16384"},
		announceStep{"stopped", "0", "16384"}, // the tracker's peer was no use
		announceStep{"started", "0", "16384"}, // back again, with the DHT's peer
		announceStep{"completed", "16384", "0"},
		announceStep{"stopped", "16384", "0"})
}

// Asking the same peers again would change nothing: when the DHT knows
// nobody new, the first failure is what gets reported.
func TestCmdDownloadGivesUpWhenTheDHTKnowsNobodyNew(t *testing.T) {
	tor, infoRaw, _ := onePieceTorrent(t)
	dead := deadPeer(t)
	trackerURL, seen := startRecordingTracker(t, dead)
	stubDHT(t, dead.String()) // the very peer the tracker gave

	_, err := downloadFromFile(t, infoRaw, []string{trackerURL})
	if err == nil || !strings.Contains(err.Error(), "failed to download 1 of 1 pieces") {
		t.Fatalf("got %v, want the download to fail", err)
	}
	wantAnnounces(t, seen, tor.InfoHash,
		announceStep{"started", "0", "16384"},
		announceStep{"stopped", "0", "16384"})
}

// When a download ends, the trackers hear about it: "completed" with the
// whole download counted, then "stopped" as we leave.
func TestRunDownloadAnnouncesCompletedThenStopped(t *testing.T) {
	trackerURL, seen := startRecordingTracker(t)
	tor, _, data := onePieceTorrent(t)
	peer := startSeeder(t, tor.InfoHash, data)
	d := &torrent.Downloader{Torrent: tor, Peers: []p2p.Peer{peer}, OutPath: t.TempDir()}

	if err := runDownload(d, []string{trackerURL}, tor.InfoHash, tor.TotalLength); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"completed", "stopped"} {
		got := nextAnnounce(t, seen)
		if got.Get("event") != want || got.Get("downloaded") != "16384" || got.Get("left") != "0" {
			t.Fatalf("announce = %s, want %s with the full download counted", got.Encode(), want)
		}
	}
	if got := d.BytesDone(); got != tor.TotalLength {
		t.Fatalf("BytesDone = %d, want %d", got, tor.TotalLength)
	}
}

// A download that is given up still says goodbye.
func TestRunDownloadAnnouncesStoppedOnFailure(t *testing.T) {
	trackerURL, seen := startRecordingTracker(t)
	tor, _, _ := onePieceTorrent(t)
	d := &torrent.Downloader{Torrent: tor, OutPath: t.TempDir()} // no peers at all

	if err := runDownload(d, []string{trackerURL}, tor.InfoHash, tor.TotalLength); err == nil {
		t.Fatal("expected the download to fail without peers")
	}
	got := nextAnnounce(t, seen)
	if got.Get("event") != "stopped" || got.Get("downloaded") != "0" || got.Get("left") != "16384" {
		t.Fatalf("announce = %s, want stopped with nothing downloaded", got.Encode())
	}
	select {
	case extra := <-seen:
		t.Fatalf("unexpected extra announce: %s", extra.Encode())
	default:
	}
}

// A tracker that never answers must not keep the program waiting.
func TestTellTrackersGivesUpOnSlowTracker(t *testing.T) {
	old := announceTimeout
	announceTimeout = 200 * time.Millisecond
	t.Cleanup(func() { announceTimeout = old })

	dead := startBlackhole(t)
	start := time.Now()
	tellTrackers([]string{dead}, [20]byte{}, 0, 1, "stopped")
	if took := time.Since(start); took < announceTimeout || took > 5*time.Second {
		t.Fatalf("tellTrackers returned after %s, want about %s", took, announceTimeout)
	}
}

// Dead trackers are common: the start must not sit around waiting for
// them once the others have answered.
func TestAnnounceAllSkipsDeadTrackers(t *testing.T) {
	old := trackerWait
	trackerWait = 300 * time.Millisecond
	t.Cleanup(func() { trackerWait = old })

	want := p2p.Peer{IP: net.IPv4(10, 1, 2, 3), Port: 6881}
	alive := startTrackerWithPeer(t, want)
	dead := startBlackhole(t)

	start := time.Now()
	peers, answered := announceAll([]string{dead, alive}, newAnnounce([20]byte{}, 0, 1, "started"), trackerWait)
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("waiting for a dead tracker took %s", took)
	}
	if answered != 1 || len(peers) != 1 || peers[0].String() != want.String() {
		t.Fatalf("answered = %d, peers = %v; want one answer bringing %s", answered, peers, want)
	}
}

// A peer that several trackers report is listed once.
func TestAnnounceAllDedupesPeers(t *testing.T) {
	want := p2p.Peer{IP: net.IPv4(10, 1, 2, 3), Port: 6881}
	trackers := []string{startTrackerWithPeer(t, want), startTrackerWithPeer(t, want)}
	peers, answered := announceAll(trackers, newAnnounce([20]byte{}, 0, 1, "started"), trackerWait)
	if answered != 2 || len(peers) != 1 {
		t.Fatalf("answered = %d, peers = %v; want two answers and one peer", answered, peers)
	}
}

// Once every tracker has answered or given up there is nothing to wait
// for, however long the time cap is.
func TestAnnounceAllEndsWhenEveryTrackerIsDone(t *testing.T) {
	want := p2p.Peer{IP: net.IPv4(10, 1, 2, 3), Port: 6881}
	alive := startTrackerWithPeer(t, want)
	dead := "ftp://127.0.0.1/announce" // rejected on the spot: not a tracker scheme

	start := time.Now()
	peers, answered := announceAll([]string{alive, dead}, newAnnounce([20]byte{}, 0, 1, "started"), trackerWait)
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("announceAll took %s with nothing left to wait for", took)
	}
	if answered != 1 || len(peers) != 1 {
		t.Fatalf("answered = %d, peers = %v; want one answer and one peer", answered, peers)
	}
}

// discoverPeers asks the trackers only; the DHT lookup is not its business.
func TestDiscoverPeersAsksTrackersOnly(t *testing.T) {
	want := p2p.Peer{IP: net.IPv4(127, 0, 0, 1), Port: 6881}
	var infoHash [20]byte
	for i := range infoHash {
		infoHash[i] = byte(i)
	}
	m, err := magnet.ParseMagnet("magnet:?xt=urn:btih:" + hex.EncodeToString(infoHash[:]) +
		"&tr=" + startTrackerWithPeer(t, want))
	if err != nil {
		t.Fatal(err)
	}
	got := discoverPeers(m)
	if len(got) != 1 || got[0] != want.String() {
		t.Fatalf("peers = %v, want just %s", got, want)
	}
}

func TestWatchInterruptStopReturns(t *testing.T) {
	ran := make(chan struct{}, 1)
	stop := watchInterrupt(func() { ran <- struct{}{} })
	stop()
	select {
	case <-ran:
		t.Fatal("the action ran without an interrupt")
	default:
	}
}
