package main

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"bittorrent/internal/bencode"
	"bittorrent/internal/dht"
	"bittorrent/internal/p2p"
)

const ourMetadataID = 1

func fetch(addr string, ih [20]byte, out chan<- string) {
	p, err := p2p.ParsePeerString(addr)
	if err != nil {
		out <- fmt.Sprintf("%-22s parse: %v", addr, err)
		return
	}
	start := time.Now()
	c, err := p2p.NewClient(p, ih)
	if err != nil {
		out <- fmt.Sprintf("%-22s handshake: %v (%s)", addr, brief(err), time.Since(start).Round(time.Millisecond))
		return
	}
	defer c.Close()
	ext, _ := p2p.FormatExtensionHandshake(map[string]interface{}{
		"m": map[string]interface{}{"ut_metadata": int64(ourMetadataID)},
	})
	if err := c.SendExtension(0, ext.Payload[1:]); err != nil {
		out <- fmt.Sprintf("%-22s ext send: %v", addr, brief(err))
		return
	}
	deadline := time.Now().Add(15 * time.Second)
	peerID := byte(0)
	if c.ExtHandshake != nil {
		m, _ := c.ExtHandshake["m"].(map[string]interface{})
		if m != nil {
			if id, ok := m["ut_metadata"].(int64); ok && id > 0 {
				peerID = byte(id)
			}
		}
		if peerID == 0 {
			out <- fmt.Sprintf("%-22s ext hs (pre-stored), no ut_metadata: m=%v", addr, c.ExtHandshake["m"])
			return
		}
	}
	for peerID == 0 {
		if time.Now().After(deadline) {
			out <- fmt.Sprintf("%-22s no ext handshake (have=%v)", addr, c.ExtHandshake != nil)
			return
		}
		msg, err := p2p.ReadMessage(c.Conn)
		if err != nil {
			out <- fmt.Sprintf("%-22s read: %v (have=%v)", addr, brief(err), c.ExtHandshake != nil)
			return
		}
		if msg == nil {
			continue
		}
		if msg.ID == p2p.MsgExtended {
			c.StoreExtHandshake(msg)
			if msg.Payload[0] == 0 && c.ExtHandshake != nil {
				m, _ := c.ExtHandshake["m"].(map[string]interface{})
				if m != nil {
					if id, ok := m["ut_metadata"].(int64); ok && id > 0 {
						peerID = byte(id)
					}
				}
			}
			if peerID == 0 && c.ExtHandshake != nil {
				out <- fmt.Sprintf("%-22s ext hs, no ut_metadata: m=%v", addr, c.ExtHandshake["m"])
				return
			}
		}
	}
	req, _ := bencode.Encode(map[string]interface{}{
		"msg_type": int64(0), "piece": int64(0),
	})
	if err := c.SendExtension(peerID, req); err != nil {
		out <- fmt.Sprintf("%-22s req send: %v", addr, brief(err))
		return
	}
	c.Conn.SetReadDeadline(deadline)
	for {
		msg, err := p2p.ReadMessage(c.Conn)
		if err != nil {
			out <- fmt.Sprintf("%-22s wait data: %v", addr, brief(err))
			return
		}
		if msg == nil || msg.ID != p2p.MsgExtended || msg.Payload[0] != peerID {
			continue
		}
		prefix, err := bencode.DecodePrefix(msg.Payload[1:])
		if err != nil {
			out <- fmt.Sprintf("%-22s bad data msg: %v", addr, err)
			return
		}
		dict, _ := prefix.Value.(map[string]interface{})
		mt, _ := dict["msg_type"].(int64)
		out <- fmt.Sprintf("%-22s DATA: type=%d size=%d total=%d bytes=%d", addr, mt,
			len(prefix.Rest), dict["total_size"], len(msg.Payload))
		if mt == 1 {
			h := sha1.Sum(prefix.Rest)
			fmt.Printf("  info hash match: %v\n", h == ih)
		}
		return
	}
}

func brief(err error) string {
	s := err.Error()
	if len(s) > 60 {
		s = s[:60]
	}
	return s
}

func main() {
	raw, _ := hex.DecodeString("08ada5a7a6183aae1e09d831df6748d566095a10")
	var ih [20]byte
	copy(ih[:], raw)

	node, err := dht.NewDHT(0)
	if err != nil {
		fmt.Println("new:", err)
		return
	}
	defer node.Close()
	node.Bootstrap()
	peers, err := node.GetPeers(ih, 60, 45*time.Second)
	if err != nil {
		fmt.Println("get_peers:", err)
		return
	}
	fmt.Println("peers:", len(peers))

	out := make(chan string, 200)
	sem := make(chan struct{}, 10)
	var wg sync.WaitGroup
	for i, addr := range peers {
		if i >= 60 {
			break
		}
		wg.Add(1)
		go func(a string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			fetch(a, ih, out)
		}(addr)
	}
	go func() { wg.Wait(); close(out) }()
	n := 0
	for line := range out {
		fmt.Println(line)
		n++
	}
	fmt.Println("attempts:", n)
}
