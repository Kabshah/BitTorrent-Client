package dht

import (
	"encoding/binary"
	"net"
	"testing"
	"time"

	"bittorrent/internal/bencode"
)

// mustID builds a NodeID from a 20-char ASCII string.
func mustID(s string) NodeID {
	var id NodeID
	copy(id[:], s)
	return id
}

func TestDistanceAndCloser(t *testing.T) {
	var a, b, target NodeID
	a[0] = 0x0f
	b[0] = 0xf0
	target[0] = 0x0a
	// a XOR target = 0x05, b XOR target = 0xfa; a is closer.
	if !closer(a, b, target) {
		t.Fatal("expected a closer than b")
	}
	if closer(b, a, target) {
		t.Fatal("expected b not closer than a")
	}
	d := distance(a, b)
	if d[0] != 0xff {
		t.Fatalf("distance = %x", d)
	}
}

func TestParseCompactNodes(t *testing.T) {
	raw := make([]byte, 2*compactNodeSize)
	// Node 1
	copy(raw[0:20], "AAAAAAAAAAAAAAAAAAAA")
	ip1 := net.IPv4(10, 0, 0, 1).To4()
	copy(raw[20:24], ip1)
	binary.BigEndian.PutUint16(raw[24:26], 6881)
	// Node 2 with port 0 should be skipped.
	copy(raw[26:46], "BBBBBBBBBBBBBBBBBBBB")
	copy(raw[46:50], net.IPv4(10, 0, 0, 2).To4())
	// port 0

	nodes := parseCompactNodes(raw)
	if len(nodes) != 1 {
		t.Fatalf("got %d nodes, want 1", len(nodes))
	}
	if nodes[0].id != mustID("AAAAAAAAAAAAAAAAAAAA") {
		t.Fatalf("bad id: %q", nodes[0].id)
	}
	if nodes[0].addr.String() != "10.0.0.1:6881" {
		t.Fatalf("bad addr: %s", nodes[0].addr)
	}
}

func TestParseCompactNodesAlignment(t *testing.T) {
	// 1.5 entries should decode only the full one.
	raw := make([]byte, compactNodeSize+10)
	copy(raw[0:20], "CCCCCCCCCCCCCCCCCCCC")
	copy(raw[20:24], net.IPv4(1, 2, 3, 4).To4())
	binary.BigEndian.PutUint16(raw[24:26], 9999)
	nodes := parseCompactNodes(raw)
	if len(nodes) != 1 || nodes[0].addr.Port != 9999 {
		t.Fatalf("bad parse: %+v", nodes)
	}
}

// startFakeNode runs a minimal DHT server answering get_peers and
// announce_peer, and returns its address.
func startFakeNode(t *testing.T, peerValue []byte) (*net.UDPAddr, *[]byte) {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	addr := conn.LocalAddr().(*net.UDPAddr)
	var lastToken []byte

	go func() {
		buf := make([]byte, 4096)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			v, err := bencode.Decode(buf[:n])
			if err != nil {
				continue
			}
			msg, ok := v.(map[string]interface{})
			if !ok {
				continue
			}
			q, _ := msg["q"].([]byte)
			tx, _ := msg["t"].([]byte)
			a, _ := msg["a"].(map[string]interface{})
			var reply map[string]interface{}
			switch string(q) {
			case queryPing:
				reply = map[string]interface{}{"id": "fakefakefakefakefake"}
			case queryFindNode:
				nodes := make([]byte, compactNodeSize)
				copy(nodes[:20], "node0node0node0node0node")
				copy(nodes[20:24], net.IPv4(192, 168, 1, 1).To4())
				binary.BigEndian.PutUint16(nodes[24:26], 1234)
				reply = map[string]interface{}{"id": "fakefakefakefakefake", "nodes": nodes}
			case queryGetPeers:
				lastToken = []byte("tok12345")
				reply = map[string]interface{}{
					"id":    "fakefakefakefakefake",
					"token": lastToken,
					"nodes": []byte{},
				}
				if peerValue != nil {
					reply["values"] = []interface{}{peerValue}
				}
			case queryAnnounce:
				// Echo whether the token matched.
				tok, _ := a["token"].([]byte)
				reply = map[string]interface{}{"id": "fakefakefakefakefake"}
				if string(tok) != "tok12345" {
					reply = map[string]interface{}{"id": "fakefakefakefakefake", "bad": "token"}
				}
			default:
				continue
			}
			out, _ := bencode.Encode(map[string]interface{}{
				"t": tx, "y": "r", "r": reply,
			})
			conn.WriteToUDP(out, from)
		}
	}()
	return addr, &lastToken
}

func TestDHTPingAndFindNodeAgainstFakeNode(t *testing.T) {
	fakeAddr, _ := startFakeNode(t, nil)

	node, err := NewDHT(0)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	parsed, _ := net.ResolveUDPAddr("udp", fakeAddr.String())

	reply, err := node.query(parsed, queryPing, map[string]interface{}{"id": node.Self[:]}, 2*time.Second)
	if err != nil {
		t.Fatalf("ping: %v", err)
	}
	if id, _ := reply["id"].([]byte); string(id) != "fakefakefakefakefake" {
		t.Fatalf("bad ping reply: %v", reply)
	}

	reply, err = node.query(parsed, queryFindNode, map[string]interface{}{
		"id":     node.Self[:],
		"target": node.Self[:],
	}, 2*time.Second)
	if err != nil {
		t.Fatalf("find_node: %v", err)
	}
	nodes, _ := reply["nodes"].([]byte)
	if len(nodes) != compactNodeSize {
		t.Fatalf("expected 1 node in reply, got %d bytes", len(nodes))
	}
	// The table should hold the fake node itself plus the node from
	// its find_node reply (node discovery from replies).
	if got := node.closest(NodeID(node.Self), 100); len(got) != 2 {
		t.Fatalf("table has %d nodes, want 2", len(got))
	}
}

func TestDHTGetPeersFindsValues(t *testing.T) {
	peerValue := make([]byte, compactPeerSize)
	copy(peerValue, net.IPv4(77, 66, 55, 44).To4())
	binary.BigEndian.PutUint16(peerValue[4:], 5555)
	fakeAddr, _ := startFakeNode(t, peerValue)

	node, err := NewDHT(0)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	parsed, _ := net.ResolveUDPAddr("udp", fakeAddr.String())
	// Seed the routing table directly (skip real bootstrap).
	node.addNode(parsed, mustID("fakefakefakefakefake"))

	var ih [20]byte
	copy(ih[:], "test info hash!!!")

	peers, err := node.GetPeers(ih, 10, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(peers) != 1 || peers[0] != "77.66.55.44:5555" {
		t.Fatalf("peers = %v", peers)
	}
}

func TestDHTHandleQueryAnnounceRoundTrip(t *testing.T) {
	// Our node must answer queries: ping, find_node, get_peers and
	// accept a well-formed announce_peer.
	node, err := NewDHT(0)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	nodeAddr := &net.UDPAddr{
		IP:   net.IPv4(127, 0, 0, 1),
		Port: node.conn.LocalAddr().(*net.UDPAddr).Port,
	}

	send := func(msg map[string]interface{}) map[string]interface{} {
		t.Helper()
		raw, err := bencode.Encode(msg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.WriteToUDP(raw, nodeAddr); err != nil {
			t.Fatal(err)
		}
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 4096)
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("no reply: %v", err)
		}
		v, err := bencode.Decode(buf[:n])
		if err != nil {
			t.Fatalf("bad reply: %v", err)
		}
		return v.(map[string]interface{})
	}

	// ping
	reply := send(map[string]interface{}{
		"t": []byte{1, 2, 3, 4}, "y": "q", "q": queryPing,
		"a": map[string]interface{}{"id": "clientclientclientcli"},
	})
	r, _ := reply["r"].(map[string]interface{})
	if r == nil || r["id"] == nil {
		t.Fatalf("bad ping reply: %v", reply)
	}

	// find_node
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 5}, "y": "q", "q": queryFindNode,
		"a": map[string]interface{}{"id": "clientclientclientcli", "target": make([]byte, 20)},
	})
	r, _ = reply["r"].(map[string]interface{})
	if r == nil {
		t.Fatalf("bad find_node reply: %v", reply)
	}
	if _, ok := r["nodes"].([]byte); !ok {
		t.Fatalf("find_node reply missing nodes: %v", r)
	}

	// get_peers returns a token
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 6}, "y": "q", "q": queryGetPeers,
		"a": map[string]interface{}{"id": "clientclientclientcli", "info_hash": make([]byte, 20)},
	})
	r, _ = reply["r"].(map[string]interface{})
	if r == nil {
		t.Fatalf("bad get_peers reply: %v", reply)
	}
	token, ok := r["token"].([]byte)
	if !ok || len(token) == 0 {
		t.Fatalf("get_peers reply missing token: %v", r)
	}

	// get_peers with a bad info hash must produce an error reply
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 7}, "y": "q", "q": queryGetPeers,
		"a": map[string]interface{}{"id": "clientclientclientcli", "info_hash": []byte("short")},
	})
	if string(reply["y"].([]byte)) != "e" {
		t.Fatalf("expected error reply, got %v", reply)
	}

	// announce_peer with the token must succeed, then get_peers
	// should return the announced peer.
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 8}, "y": "q", "q": queryAnnounce,
		"a": map[string]interface{}{
			"id": "clientclientclientcli", "info_hash": make([]byte, 20),
			"port": int64(4242), "token": token,
		},
	})
	if string(reply["y"].([]byte)) != "r" {
		t.Fatalf("announce rejected: %v", reply)
	}
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 9}, "y": "q", "q": queryGetPeers,
		"a": map[string]interface{}{"id": "clientclientclientcli", "info_hash": make([]byte, 20)},
	})
	r, _ = reply["r"].(map[string]interface{})
	values, _ := r["values"].([]interface{})
	if len(values) == 0 {
		t.Fatalf("expected announced peer in values: %v", r)
	}
	vp := values[0].([]byte)
	port := int(vp[4])<<8 | int(vp[5])
	// announced from 127.0.0.1 with implied port disabled -> port 4242
	if port != 4242 {
		t.Fatalf("announced port = %d, want 4242", port)
	}

	// announce_peer with a bad token must be rejected.
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 10}, "y": "q", "q": queryAnnounce,
		"a": map[string]interface{}{
			"id": "clientclientclientcli", "info_hash": make([]byte, 20),
			"port": int64(1), "token": []byte("wrong"),
		},
	})
	if string(reply["y"].([]byte)) != "e" {
		t.Fatalf("bad token accepted: %v", reply)
	}

	// Unknown method must return error 204.
	reply = send(map[string]interface{}{
		"t": []byte{1, 2, 3, 11}, "y": "q", "q": "sample_infohashes",
		"a": map[string]interface{}{"id": "clientclientclientcli"},
	})
	e, _ := reply["e"].([]interface{})
	if string(reply["y"].([]byte)) != "e" || len(e) != 2 || e[0] != int64(204) {
		t.Fatalf("unknown method handling: %v", reply)
	}
}

func TestDHTAnnouncePeerSendsAnnounce(t *testing.T) {
	peerValue := make([]byte, compactPeerSize)
	copy(peerValue, net.IPv4(11, 22, 33, 44).To4())
	binary.BigEndian.PutUint16(peerValue[4:], 1234)
	fakeAddr, _ := startFakeNode(t, peerValue)

	node, err := NewDHT(0)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	parsed, _ := net.ResolveUDPAddr("udp", fakeAddr.String())
	node.addNode(parsed, mustID("fakefakefakefakefake"))

	var ih [20]byte
	copy(ih[:], "announce test hash")

	peers, err := node.AnnouncePeer(ih, node.Port, 10, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(peers) != 1 || peers[0] != "11.22.33.44:1234" {
		t.Fatalf("peers = %v", peers)
	}
}

func TestDHTErrorReplyFailsQuery(t *testing.T) {
	// A node answering y=e should make the pending query fail fast.
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		buf := make([]byte, 2048)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			v, _ := bencode.Decode(buf[:n])
			msg, _ := v.(map[string]interface{})
			if msg == nil {
				continue
			}
			tx, _ := msg["t"].([]byte)
			out, _ := bencode.Encode(map[string]interface{}{
				"t": tx, "y": "e", "e": []interface{}{int64(201), "server error"},
			})
			conn.WriteToUDP(out, from)
		}
	}()

	node, err := NewDHT(0)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	addr := conn.LocalAddr().(*net.UDPAddr)
	start := time.Now()
	_, err = node.query(addr, queryPing, map[string]interface{}{"id": node.Self[:]}, 5*time.Second)
	if err == nil {
		t.Fatal("expected error from error reply")
	}
	if time.Since(start) > 4*time.Second {
		t.Fatal("error reply did not fail the query promptly")
	}
}
