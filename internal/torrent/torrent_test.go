package torrent

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"bittorrent/internal/bencode"
	"bittorrent/internal/p2p"
)

// buildTestTorrent constructs a single-file .torrent with 2 pieces.
func buildTestTorrent(t *testing.T) ([]byte, []byte, [][20]byte) {
	t.Helper()
	data := make([]byte, 35000) // piece length 16384 -> 3 pieces (16384+16384+2232)
	for i := range data {
		data[i] = byte(i % 251)
	}
	var pieces []byte
	var hashes [][20]byte
	for i := 0; i < len(data); i += 16384 {
		end := i + 16384
		if end > len(data) {
			end = len(data)
		}
		h := sha1.Sum(data[i:end])
		hashes = append(hashes, h)
		pieces = append(pieces, h[:]...)
	}
	root := map[string]interface{}{
		"announce": []byte("http://tracker.example.com/announce"),
		"info": map[string]interface{}{
			"name":         []byte("test.bin"),
			"length":       int64(len(data)),
			"piece length": int64(16384),
			"pieces":       pieces,
		},
	}
	raw, err := bencode.Encode(root)
	if err != nil {
		t.Fatal(err)
	}
	return raw, data, hashes
}

func TestOpenAndPieceMath(t *testing.T) {
	raw, data, _ := buildTestTorrent(t)
	path := filepath.Join(t.TempDir(), "test.torrent")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	tor, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if tor.Name != "test.bin" {
		t.Fatalf("name = %q", tor.Name)
	}
	if tor.TotalLength != len(data) {
		t.Fatalf("total length = %d, want %d", tor.TotalLength, len(data))
	}
	if tor.NumPieces() != 3 {
		t.Fatalf("pieces = %d, want 3", tor.NumPieces())
	}
	if tor.PieceSize(0) != 16384 || tor.PieceSize(1) != 16384 {
		t.Fatal("full piece size wrong")
	}
	if tor.PieceSize(2) != len(data)-2*16384 {
		t.Fatalf("last piece size = %d", tor.PieceSize(2))
	}
	if tor.NumBlocks(0) != 1 {
		t.Fatal("16 KiB piece must be one block")
	}
	if tor.BlockSize(2, 0) != len(data)-2*16384 {
		t.Fatal("last block size wrong")
	}
	if tor.BlockSize(2, 1) != 0 {
		t.Fatal("out-of-range block must be 0")
	}
	if len(tor.AnnounceList) != 1 || tor.AnnounceList[0] != "http://tracker.example.com/announce" {
		t.Fatalf("announce list = %v", tor.AnnounceList)
	}
	if tor.IsMultiFile() {
		t.Fatal("single-file torrent flagged multi-file")
	}
}

func TestParseInfoHashStable(t *testing.T) {
	raw, _, _ := buildTestTorrent(t)
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	// The info hash must equal sha1 of the re-encoded info dict.
	v, err := bencode.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	infoRaw, err := bencode.Encode(v.(map[string]interface{})["info"])
	if err != nil {
		t.Fatal(err)
	}
	if tor.InfoHash != sha1.Sum(infoRaw) {
		t.Fatal("info hash mismatch")
	}
}

func TestParseMultiFileTorrent(t *testing.T) {
	piece := sha1.Sum([]byte("anything"))
	root := map[string]interface{}{
		"announce": []byte("http://t/announce"),
		"announce-list": []interface{}{
			[]interface{}{[]byte("udp://t2:1337/announce")},
		},
		"info": map[string]interface{}{
			"name":         []byte("dist"),
			"piece length": int64(16384),
			"pieces":       piece[:],
			"files": []interface{}{
				map[string]interface{}{
					"length": int64(100),
					"path":   []interface{}{[]byte("a.txt")},
				},
				map[string]interface{}{
					"length": int64(200),
					"path":   []interface{}{[]byte("sub"), []byte("b.txt")},
				},
			},
		},
	}
	raw, err := bencode.Encode(root)
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !tor.IsMultiFile() {
		t.Fatal("expected multi-file torrent")
	}
	if tor.TotalLength != 300 {
		t.Fatalf("total = %d", tor.TotalLength)
	}
	if len(tor.Files) != 2 || strings.Join(tor.Files[1].Path, "/") != "sub/b.txt" {
		t.Fatalf("files = %+v", tor.Files)
	}
	if len(tor.AnnounceList) != 2 {
		t.Fatalf("announce list = %v", tor.AnnounceList)
	}
}

func TestFileIOWritePieceSingleFile(t *testing.T) {
	raw, data, _ := buildTestTorrent(t)
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	fio, err := NewFileIO(tor, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fio.Close()

	// Write pieces out of order to test arbitrary offsets.
	if err := fio.WritePiece(2, data[2*16384:]); err != nil {
		t.Fatal(err)
	}
	if err := fio.WritePiece(0, data[0:16384]); err != nil {
		t.Fatal(err)
	}
	if err := fio.WritePiece(1, data[16384:2*16384]); err != nil {
		t.Fatal(err)
	}
	fio.Close()

	got, err := os.ReadFile(filepath.Join(dir, "test.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Fatalf("file content mismatch: got %d bytes", len(got))
	}
}

func TestFileIOWritePieceMultiFile(t *testing.T) {
	piece := sha1.Sum([]byte("x"))
	root := map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("multi"),
			"piece length": int64(16384),
			"pieces":       piece[:],
			"files": []interface{}{
				map[string]interface{}{
					"length": int64(100),
					"path":   []interface{}{[]byte("a.txt")},
				},
				map[string]interface{}{
					"length": int64(50),
					"path":   []interface{}{[]byte("b.txt")},
				},
			},
		},
	}
	raw, err := bencode.Encode(root)
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	fio, err := NewFileIO(tor, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fio.Close()

	// One 150-byte piece spanning both files (files are shorter than a
	// piece, so this tests the virtual stream splitting).
	data := make([]byte, 150)
	for i := range data {
		data[i] = byte(i)
	}
	if err := fio.WritePiece(0, data); err != nil {
		t.Fatal(err)
	}

	a, err := os.ReadFile(filepath.Join(dir, "multi", "a.txt"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "multi", "b.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 100 || len(b) != 50 {
		t.Fatalf("sizes: a=%d b=%d", len(a), len(b))
	}
	if string(a) != string(data[:100]) || string(b) != string(data[100:]) {
		t.Fatal("split content mismatch")
	}
}

func TestFromInfoDictErrors(t *testing.T) {
	if _, err := FromInfoDict([]byte("garbage")); err == nil {
		t.Fatal("expected error for garbage")
	}
	// Missing pieces field.
	raw, _ := bencode.Encode(map[string]interface{}{
		"name": []byte("n"), "piece length": int64(1), "length": int64(1),
	})
	if _, err := FromInfoDict(raw); err == nil {
		t.Fatal("expected error for missing pieces")
	}
}

// The info hash is the SHA-1 of the info dict exactly as stored in the
// file. These keys are deliberately not in sorted order.
func TestParseInfoHashUsesOriginalBytes(t *testing.T) {
	piece := sha1.Sum([]byte("abc"))
	announce := "http://tracker.example.com/announce"
	info := "d" + "4:name5:hello" + "12:piece lengthi16384e" + "6:lengthi10e" + "6:pieces20:" + string(piece[:]) + "e"
	raw := "d8:announce" + strconv.Itoa(len(announce)) + ":" + announce + "4:info" + info + "e"
	tor, err := Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := sha1.Sum([]byte(info))
	if tor.InfoHash != want {
		t.Fatalf("info hash = %x, want %x", tor.InfoHash, want)
	}
	if tor.Name != "hello" || tor.TotalLength != 10 {
		t.Fatalf("bad torrent: %+v", tor)
	}
}

// Paths inside a torrent are untrusted: ".." must not let it write
// outside the output directory.
func TestFileIORejectsPathTraversal(t *testing.T) {
	piece := sha1.Sum([]byte("x"))
	root := map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("evil"),
			"piece length": int64(16384),
			"pieces":       piece[:],
			"files": []interface{}{
				map[string]interface{}{
					"length": int64(5),
					"path":   []interface{}{[]byte(".."), []byte("escaped.txt")},
				},
			},
		},
	}
	raw, err := bencode.Encode(root)
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := NewFileIO(tor, dir); err == nil {
		t.Fatal("expected an error for a path containing ..")
	}
	if _, err := os.Stat(filepath.Join(dir, "escaped.txt")); err == nil {
		t.Fatal("a file was created outside the torrent's folder")
	}
}

// A "files" list with a single entry is still a multi-file torrent: the
// file goes into the torrent's own folder, like in every other client.
func TestFileIOSingleEntryFilesListUsesTorrentFolder(t *testing.T) {
	piece := sha1.Sum([]byte("x"))
	raw, err := bencode.Encode(map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("dist"),
			"piece length": int64(16384),
			"pieces":       piece[:],
			"files": []interface{}{
				map[string]interface{}{
					"length": int64(5),
					"path":   []interface{}{[]byte("a.txt")},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	fio, err := NewFileIO(tor, dir)
	if err != nil {
		t.Fatal(err)
	}
	fio.Close()
	if _, err := os.Stat(filepath.Join(dir, "dist", "a.txt")); err != nil {
		t.Fatalf("expected the file in the torrent's folder: %v", err)
	}
}

func TestMarkBadFlagsPeer(t *testing.T) {
	d := &Downloader{}
	badPeers := map[string]bool{}
	peer := p2p.Peer{IP: net.IPv4(1, 2, 3, 4), Port: 1}
	done := make(chan struct{})
	go func() {
		d.markBad(badPeers, peer)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("markBad did not return")
	}
	if !d.isBad(badPeers, peer) {
		t.Fatal("peer was not flagged as bad")
	}
	if d.isBad(badPeers, p2p.Peer{IP: net.IPv4(1, 2, 3, 4), Port: 2}) {
		t.Fatal("a different peer was flagged as bad")
	}
}

// seederHook lets a test take over a request before it is served. n is
// the number of requests seen on the connection so far, this one included.
// Returning false means the request was handled and must not be served.
type seederHook func(conn net.Conn, n, index, begin, length int) bool

// seederGreeting is what a fake seeder writes once it has read our
// handshake; n counts its connections, starting at 1.
type seederGreeting func(conn net.Conn, n int)

// fullBitfield advertises the first numPieces pieces.
func fullBitfield(numPieces int) []byte {
	bitfield := make([]byte, (numPieces+7)/8)
	for i := 0; i < numPieces; i++ {
		bitfield[i/8] |= 0x80 >> uint(i%8)
	}
	return bitfield
}

// announce returns a greeting that sends bitfield and, when unchoke is
// set, an unchoke as well.
func announce(bitfield []byte, unchoke bool) seederGreeting {
	return func(conn net.Conn, n int) {
		conn.Write((&p2p.Message{ID: p2p.MsgBitfield, Payload: bitfield}).Format())
		if unchoke {
			conn.Write((&p2p.Message{ID: p2p.MsgUnchoke}).Format())
		}
	}
}

// startFakeSeeder serves every requested block of a single-file torrent
// whose content is data, in pieceLen pieces, from a local listener.
func startFakeSeeder(t *testing.T, infoHash [20]byte, pieceLen int, data []byte, greeting seederGreeting, hook seederHook) p2p.Peer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })

	var connections atomic.Int64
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
				if _, err := conn.Write(p2p.NewHandshake(infoHash).Serialize()); err != nil {
					return
				}
				greeting(conn, int(connections.Add(1)))
				for n := 0; ; {
					msg, err := p2p.ReadMessage(conn)
					if err != nil || msg == nil {
						return
					}
					if msg.ID != p2p.MsgRequest {
						continue
					}
					index, begin, length, err := p2p.ParseRequest(msg.Payload)
					if err != nil {
						return
					}
					n++
					if hook != nil && !hook(conn, n, index, begin, length) {
						continue
					}
					payload := make([]byte, 8+length)
					binary.BigEndian.PutUint32(payload[0:], uint32(index))
					binary.BigEndian.PutUint32(payload[4:], uint32(begin))
					copy(payload[8:], data[index*pieceLen+begin:])
					if _, err := conn.Write((&p2p.Message{ID: p2p.MsgPiece, Payload: payload}).Format()); err != nil {
						return
					}
				}
			}(conn)
		}
	}()
	return p2p.Peer{IP: net.IPv4(127, 0, 0, 1), Port: uint16(listener.Addr().(*net.TCPAddr).Port)}
}

// A peer that chokes us drops the requests we had in flight. Once it
// unchokes, the missing blocks have to be requested again.
func TestAttemptPieceRequestsAgainAfterChoke(t *testing.T) {
	const pieceLen = 65536 // 4 blocks per piece
	data := make([]byte, pieceLen)
	for i := range data {
		data[i] = byte(i)
	}
	sum := sha1.Sum(data)
	raw, err := bencode.Encode(map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("choke.bin"),
			"length":       int64(pieceLen),
			"piece length": int64(pieceLen),
			"pieces":       sum[:],
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}

	var again atomic.Int64
	peer := startFakeSeeder(t, tor.InfoHash, pieceLen, data, announce(fullBitfield(tor.NumPieces()), true),
		func(conn net.Conn, n, index, begin, length int) bool {
			switch n {
			case 3:
				// Choke and discard the two requests still in flight
				// (this one and the one behind it), then unchoke.
				conn.Write((&p2p.Message{ID: p2p.MsgChoke}).Format())
				conn.Write((&p2p.Message{ID: p2p.MsgUnchoke}).Format())
				return false
			case 4:
				return false
			}
			if n > 4 {
				again.Add(1)
			}
			return true
		})
	client, err := p2p.NewClient(peer, tor.InfoHash)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	type result struct {
		buf []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		buf, err := (&Downloader{Torrent: tor}).attemptPiece(client, 0)
		done <- result{buf, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("attemptPiece: %v", r.err)
		}
		if !bytes.Equal(r.buf, data) {
			t.Fatal("piece content mismatch")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the piece never completed: the dropped blocks were not requested again")
	}
	if got := again.Load(); got != 2 {
		t.Fatalf("%d blocks were requested again after the unchoke, want 2", got)
	}
}

// A peer list from a tracker or the DHT always contains peers that cannot
// be reached; one of them must not keep Download from finishing.
func TestDownloadFinishesWithUnreachablePeer(t *testing.T) {
	raw, data, _ := buildTestTorrent(t)
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	peer := startFakeSeeder(t, tor.InfoHash, 16384, data, announce(fullBitfield(tor.NumPieces()), true), nil)
	dead := p2p.Peer{IP: net.IPv4(127, 0, 0, 1), Port: 1}

	d := &Downloader{Torrent: tor, Peers: []p2p.Peer{peer, dead}, OutPath: t.TempDir(), Workers: 4}
	done := make(chan error, 1)
	go func() { done <- d.Download() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Download did not return: a failed peer connection blocked the download")
	}
	got, err := os.ReadFile(filepath.Join(d.OutPath, "test.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Fatal("file content mismatch")
	}
}

func TestSafeComponent(t *testing.T) {
	cases := map[string]string{
		"normal.txt":    "normal.txt",
		"a:b.txt":       "a_b.txt", // a colon would hide the data in a stream
		"what?.txt":     "what_.txt",
		`say "hi"<3>|*`: "say _hi__3___",
		"NUL":           "_NUL",
		"con.txt":       "_con.txt",
		"trailing.":     "trailing",
		"trailing ":     "trailing",
		"...":           "_",
	}
	for in, want := range cases {
		if got := safeComponent(in); got != want {
			t.Errorf("safeComponent(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFileIOWritesNamesEveryPlatformCanStore(t *testing.T) {
	piece := sha1.Sum([]byte("x"))
	names := []string{"a:b.txt", "what?.txt", "NUL", "con.txt", "trailing."}
	files := make([]interface{}, len(names))
	for i, n := range names {
		files[i] = map[string]interface{}{"length": int64(5), "path": []interface{}{[]byte(n)}}
	}
	raw, err := bencode.Encode(map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("dist"),
			"piece length": int64(16384),
			"pieces":       piece[:],
			"files":        files,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	fio, err := NewFileIO(tor, dir)
	if err != nil {
		t.Fatalf("a torrent with Windows-unfriendly names must still work: %v", err)
	}
	fio.Close()
	for _, want := range []string{"a_b.txt", "what_.txt", "_NUL", "_con.txt", "trailing"} {
		if _, err := os.Stat(filepath.Join(dir, "dist", want)); err != nil {
			t.Errorf("missing %s: %v", want, err)
		}
	}
	// Left in, the colon would have sent the data into a hidden stream
	// of an empty file called "a".
	if _, err := os.Stat(filepath.Join(dir, "dist", "a")); err == nil {
		t.Error(`a file named "a" was created`)
	}
}

func TestFileIORejectsCollidingNames(t *testing.T) {
	// Windows drops a trailing dot or space, so these two are one file.
	piece := sha1.Sum([]byte("x"))
	raw, err := bencode.Encode(map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("dist"),
			"piece length": int64(16384),
			"pieces":       piece[:],
			"files": []interface{}{
				map[string]interface{}{"length": int64(5), "path": []interface{}{[]byte("x.")}},
				map[string]interface{}{"length": int64(5), "path": []interface{}{[]byte("x ")}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileIO(tor, t.TempDir()); err == nil {
		t.Fatal("expected an error for two files that end up with the same name")
	}
}

// buildPieceTorrent builds a single-file torrent of size bytes split into
// pieceLen pieces, and returns it together with its content.
func buildPieceTorrent(t *testing.T, pieceLen, size int) (*TorrentFile, []byte) {
	t.Helper()
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i)
	}
	var pieces []byte
	for i := 0; i < size; i += pieceLen {
		end := i + pieceLen
		if end > size {
			end = size
		}
		sum := sha1.Sum(data[i:end])
		pieces = append(pieces, sum[:]...)
	}
	raw, err := bencode.Encode(map[string]interface{}{
		"info": map[string]interface{}{
			"name":         []byte("pieces.bin"),
			"length":       int64(size),
			"piece length": int64(pieceLen),
			"pieces":       pieces,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return tor, data
}

// A peer that does not unchoke us right away is not written off: it is
// left alone for the rest of the round and tried again in the next one.
func TestDownloadRetriesPeerThatDidNotUnchoke(t *testing.T) {
	old := unchokeWait
	unchokeWait = 300 * time.Millisecond
	t.Cleanup(func() { unchokeWait = old })

	raw, data, _ := buildTestTorrent(t)
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	bitfield := fullBitfield(tor.NumPieces())
	peer := startFakeSeeder(t, tor.InfoHash, 16384, data,
		func(conn net.Conn, n int) {
			conn.Write((&p2p.Message{ID: p2p.MsgBitfield, Payload: bitfield}).Format())
			if n > 1 { // the first connection is interested, but never unchoked
				conn.Write((&p2p.Message{ID: p2p.MsgUnchoke}).Format())
			}
		}, nil)

	d := &Downloader{Torrent: tor, Peers: []p2p.Peer{peer}, OutPath: t.TempDir(), Workers: 1}
	done := make(chan error, 1)
	go func() { done <- d.Download() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Download: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Download did not return")
	}
}

// A block request that goes unanswered has to be sent again.
func TestAttemptPieceRequestsUnansweredBlockAgain(t *testing.T) {
	old := requestTimeout
	requestTimeout = 300 * time.Millisecond
	t.Cleanup(func() { requestTimeout = old })

	const pieceLen = 65536 // 4 blocks
	tor, data := buildPieceTorrent(t, pieceLen, pieceLen)
	var ignored atomic.Bool
	peer := startFakeSeeder(t, tor.InfoHash, pieceLen, data, announce(fullBitfield(1), true),
		func(conn net.Conn, n, index, begin, length int) bool {
			if begin == 2*p2p.BlockSize && ignored.CompareAndSwap(false, true) {
				return false // the first request for block 2 falls on deaf ears
			}
			return true
		})
	client, err := p2p.NewClient(peer, tor.InfoHash)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	done := make(chan error, 1)
	go func() {
		_, err := (&Downloader{Torrent: tor}).attemptPiece(client, 0)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("attemptPiece: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the piece never completed: the unanswered block was not asked for again")
	}
}

// A peer whose data does not hash is dropped for good and never contacted
// again.
func TestDownloadDropsPeerThatSendsBadData(t *testing.T) {
	const pieceLen = 16384
	tor, data := buildPieceTorrent(t, pieceLen, 2*pieceLen)
	badData := bytes.Repeat([]byte{0xFF}, len(data))

	var contacts atomic.Int64
	corrupt := startFakeSeeder(t, tor.InfoHash, pieceLen, badData,
		func(conn net.Conn, n int) {
			contacts.Add(1)
			announce([]byte{0x80}, true)(conn, n) // has piece 0 only
		}, nil)
	good := startFakeSeeder(t, tor.InfoHash, pieceLen, data,
		announce([]byte{0x40}, true), nil) // has piece 1 only

	d := &Downloader{Torrent: tor, Peers: []p2p.Peer{corrupt, good}, OutPath: t.TempDir(), Workers: 4}
	done := make(chan error, 1)
	go func() { done <- d.Download() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("piece 0 is only offered by the corrupt peer, so the download cannot succeed")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Download did not return")
	}
	if got := contacts.Load(); got != 1 {
		t.Fatalf("the corrupt peer was contacted %d times, want exactly 1", got)
	}
}

// A .torrent file built from fetched metadata must describe the very
// same swarm: same info hash, with the trackers that came with the
// magnet.
func TestMetainfoRoundTrip(t *testing.T) {
	raw, _, _ := buildTestTorrent(t)
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	infoRaw, err := bencode.RawDictValue(raw, "info")
	if err != nil {
		t.Fatal(err)
	}
	trackers := []string{
		"udp://tracker.example.com:6969/announce",
		"http://tracker.example.com/announce",
		"udp://tracker.example.com:6969/announce", // repeated
	}
	saved, err := Parse(Metainfo(infoRaw, trackers))
	if err != nil {
		t.Fatal(err)
	}
	if saved.InfoHash != tor.InfoHash {
		t.Fatalf("info hash = %x, want %x: the file must describe the same swarm", saved.InfoHash, tor.InfoHash)
	}
	if saved.Name != tor.Name || saved.TotalLength != tor.TotalLength || saved.NumPieces() != tor.NumPieces() {
		t.Fatalf("the saved torrent differs: %+v", saved)
	}
	want := trackers[:2]
	if !reflect.DeepEqual(saved.AnnounceList, want) {
		t.Fatalf("trackers = %v, want %v", saved.AnnounceList, want)
	}
}

// The info dict goes into the file untouched, even when its keys are not
// in sorted order: re-encoding it would change the info hash.
func TestMetainfoKeepsInfoBytes(t *testing.T) {
	piece := sha1.Sum([]byte("abc"))
	info := "d" + "4:name5:hello" + "12:piece lengthi16384e" + "6:lengthi10e" + "6:pieces20:" + string(piece[:]) + "e"
	if got := string(Metainfo([]byte(info), nil)); got != "d4:info"+info+"e" {
		t.Fatalf("got %q", got)
	}
}

func TestSaveMetainfo(t *testing.T) {
	raw, _, _ := buildTestTorrent(t)
	infoRaw, err := bencode.RawDictValue(raw, "info")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "downloads") // does not exist yet
	path, saved, err := SaveMetainfo(dir, "test.bin", infoRaw, nil)
	if err != nil || !saved {
		t.Fatalf("saved=%v err=%v, want the file to be written", saved, err)
	}
	if filepath.Base(path) != "test.bin.torrent" {
		t.Fatalf("file name = %q", path)
	}
	tor, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if tor.InfoHash != sha1.Sum(infoRaw) {
		t.Fatal("the saved file does not hash to the info dict's hash")
	}

	// A file that is already there is never replaced.
	if err := os.WriteFile(path, []byte("the user's own file"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, saved, err := SaveMetainfo(dir, "test.bin", infoRaw, nil); err != nil || saved {
		t.Fatalf("saved=%v err=%v, want the existing file left alone", saved, err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "the user's own file" {
		t.Fatalf("the existing file was changed: %q, %v", got, err)
	}
}

// BytesDone follows the download, so that a "stopped" announce can say
// how much of the torrent really was downloaded.
func TestDownloaderBytesDone(t *testing.T) {
	raw, data, _ := buildTestTorrent(t)
	tor, err := Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	peer := startFakeSeeder(t, tor.InfoHash, 16384, data, announce(fullBitfield(tor.NumPieces()), true), nil)
	d := &Downloader{Torrent: tor, Peers: []p2p.Peer{peer}, OutPath: t.TempDir(), Workers: 1}
	if got := d.BytesDone(); got != 0 {
		t.Fatalf("before the download BytesDone = %d, want 0", got)
	}
	if err := d.Download(); err != nil {
		t.Fatal(err)
	}
	if got := d.BytesDone(); got != tor.TotalLength {
		t.Fatalf("BytesDone = %d, want %d", got, tor.TotalLength)
	}
}
