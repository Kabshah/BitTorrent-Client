// Package dht implements a minimal Kademlia DHT (BEP 5) used to find
// peers for magnet links. It supports the full KRPC query set
// (ping, find_node, get_peers, announce_peer), iterative lookups with
// node discovery from replies, and announcing ourselves to the swarm.
package dht

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	"bittorrent/internal/bencode"
)

// NodeID is a 160-bit DHT identifier.
type NodeID [20]byte

// KRPC query types (BEP 5).
const (
	queryPing     = "ping"
	queryFindNode = "find_node"
	queryGetPeers = "get_peers"
	queryAnnounce = "announce_peer"
)

const (
	compactNodeSize = 26 // 20-byte ID + 4-byte IP + 2-byte port (BEP 5)
	compactPeerSize = 6  // 4-byte IP + 2-byte port (BEP 5)
	// bucketSize (k) is the Kademlia replication parameter.
	bucketSize = 8
	// maxTableSize bounds memory usage of the routing table.
	maxTableSize = 1024
	// announcedTTL is how long we remember peers that announced to us.
	announcedTTL = 30 * time.Minute
	// tokenTTL is how long a get_peers token we issued stays valid.
	tokenTTL = 10 * time.Minute
)

// BootstrapNodes are well-known public DHT router nodes.
var BootstrapNodes = []string{
	"router.bittorrent.com:6881",
	"dht.transmissionbt.com:6881",
	"router.utorrent.com:6881",
	"dht.libtorrent.org:25401",
}

// node is a remote DHT node we know about.
type node struct {
	addr  *net.UDPAddr
	id    NodeID
	token []byte // get_peers token for announce_peer (BEP 5)
	seen  time.Time
}

// distance returns the XOR distance between two node IDs.
func distance(a, b NodeID) NodeID {
	var d NodeID
	for i := range a {
		d[i] = a[i] ^ b[i]
	}
	return d
}

// closer reports whether a is closer to target than b.
func closer(a, b, target NodeID) bool {
	da := distance(a, target)
	db := distance(b, target)
	for i := range da {
		if da[i] != db[i] {
			return da[i] < db[i]
		}
	}
	return false
}

// queryResult is the outcome of one KRPC query.
type queryResult struct {
	reply map[string]interface{}
	err   error
}

// DHT is a Kademlia node listening on a UDP port.
type DHT struct {
	conn *net.UDPConn
	Self NodeID
	Port int

	mu    sync.Mutex
	table map[string]*node // keyed by "ip:port"
	// tokens we issued to other nodes, keyed by "ip:port" + token
	tokens map[string]time.Time
	// peers announced to us, keyed by info hash then "ip:port"
	announced map[[20]byte]map[string]time.Time

	queries   map[string]chan queryResult
	queriesMu sync.Mutex
	nextTx    uint64

	closed    chan struct{}
	closeOnce sync.Once
}

// NewDHT creates and starts a DHT node on the given UDP port (0 = random).
func NewDHT(port int) (*DHT, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, err
	}
	var self NodeID
	rand.Read(self[:])
	d := &DHT{
		conn:      conn,
		Self:      self,
		Port:      conn.LocalAddr().(*net.UDPAddr).Port,
		table:     map[string]*node{},
		tokens:    map[string]time.Time{},
		announced: map[[20]byte]map[string]time.Time{},
		queries:   map[string]chan queryResult{},
		closed:    make(chan struct{}),
	}
	go d.readLoop()
	return d, nil
}

// Close shuts down the DHT node.
func (d *DHT) Close() error {
	d.closeOnce.Do(func() { close(d.closed) })
	return d.conn.Close()
}

func (d *DHT) key(addr *net.UDPAddr) string { return addr.String() }

func queryKey(addr *net.UDPAddr, tx uint32) string {
	return fmt.Sprintf("%s#%d", addr, tx)
}

// readLoop receives packets and dispatches queries, replies and errors.
func (d *DHT) readLoop() {
	buf := make([]byte, 4096)
	for {
		n, addr, err := d.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-d.closed:
				return
			default:
				continue
			}
		}
		v, err := bencode.Decode(buf[:n])
		if err != nil {
			continue
		}
		msg, ok := v.(map[string]interface{})
		if !ok {
			continue
		}
		d.handleMessage(msg, addr)
	}
}

func (d *DHT) handleMessage(msg map[string]interface{}, addr *net.UDPAddr) {
	txRaw, _ := msg["t"].([]byte)
	if len(txRaw) == 0 || len(txRaw) > 8 {
		return
	}
	var tx uint32
	if len(txRaw) == 4 {
		tx = binary.BigEndian.Uint32(txRaw)
	}
	y, _ := msg["y"].([]byte)
	switch string(y) {
	case "q":
		d.handleQuery(txRaw, msg, addr)
	case "r":
		reply, _ := msg["r"].(map[string]interface{})
		if reply == nil {
			return
		}
		d.learnFromReply(reply, addr)
		d.dispatch(addr, tx, queryResult{reply: reply})
	case "e":
		// Deliver the error to the waiting query so it fails fast.
		d.dispatch(addr, tx, queryResult{err: fmt.Errorf("dht error from %s: %v", addr, msg["e"])})
	}
}

// dispatch routes a reply or error to the query awaiting this (addr, tx).
func (d *DHT) dispatch(addr *net.UDPAddr, tx uint32, res queryResult) {
	d.queriesMu.Lock()
	if ch, ok := d.queries[queryKey(addr, tx)]; ok {
		select {
		case ch <- res:
		default:
		}
	}
	d.queriesMu.Unlock()
}

// learnFromReply records the responding node and any nodes it returned.
func (d *DHT) learnFromReply(reply map[string]interface{}, addr *net.UDPAddr) {
	var id NodeID
	if idRaw, ok := reply["id"].([]byte); ok && len(idRaw) == 20 {
		copy(id[:], idRaw)
	}
	d.addNode(addr, id)
	if token, ok := reply["token"].([]byte); ok && len(token) > 0 {
		d.mu.Lock()
		if n, ok := d.table[d.key(addr)]; ok {
			n.token = append([]byte(nil), token...)
		}
		d.mu.Unlock()
	}
	// Peers found for our info hash are handled by the lookup itself;
	// here we only grow the routing table from the "nodes" field.
	if nodesRaw, ok := reply["nodes"].([]byte); ok {
		for _, n := range parseCompactNodes(nodesRaw) {
			d.addNode(n.addr, n.id)
		}
	}
}

// addNode adds or refreshes a node in the routing table.
func (d *DHT) addNode(addr *net.UDPAddr, id NodeID) {
	if addr.IP == nil || addr.Port == 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.key(addr)
	n, ok := d.table[k]
	if !ok {
		if len(d.table) >= maxTableSize {
			d.evictOldestLocked()
		}
		n = &node{addr: &net.UDPAddr{IP: append(net.IP(nil), addr.IP...), Port: addr.Port}}
		d.table[k] = n
	}
	if id != (NodeID{}) {
		n.id = id
	}
	n.seen = time.Now()
}

// evictOldestLocked removes the least recently seen node. Caller holds mu.
func (d *DHT) evictOldestLocked() {
	var oldestKey string
	var oldest time.Time
	first := true
	for k, n := range d.table {
		if first || n.seen.Before(oldest) {
			oldestKey, oldest, first = k, n.seen, false
		}
	}
	if oldestKey != "" {
		delete(d.table, oldestKey)
	}
}

// handleQuery answers an incoming KRPC query (BEP 5 section on KRPC).
func (d *DHT) handleQuery(txRaw []byte, msg map[string]interface{}, addr *net.UDPAddr) {
	q, _ := msg["q"].([]byte)
	a, _ := msg["a"].(map[string]interface{})
	if a == nil {
		d.sendError(addr, txRaw, 203, "protocol error: missing arguments")
		return
	}
	// Refresh the sender in our table so it participates in lookups.
	if idRaw, ok := a["id"].([]byte); ok && len(idRaw) == 20 {
		var id NodeID
		copy(id[:], idRaw)
		d.addNode(addr, id)
	}

	var reply map[string]interface{}
	switch string(q) {
	case queryPing:
		reply = map[string]interface{}{"id": d.Self[:]}
	case queryFindNode:
		targetRaw, ok := a["target"].([]byte)
		if !ok || len(targetRaw) != 20 {
			d.sendError(addr, txRaw, 203, "protocol error: bad target")
			return
		}
		var target NodeID
		copy(target[:], targetRaw)
		reply = map[string]interface{}{"id": d.Self[:], "nodes": d.compactClosest(target)}
	case queryGetPeers:
		ihRaw, ok := a["info_hash"].([]byte)
		if !ok || len(ihRaw) != 20 {
			d.sendError(addr, txRaw, 203, "protocol error: bad info_hash")
			return
		}
		var ih [20]byte
		copy(ih[:], ihRaw)
		reply = map[string]interface{}{
			"id":    d.Self[:],
			"token": d.newToken(addr),
			"nodes": d.compactClosest(NodeID(ih)),
		}
		if values := d.storedPeers(ih); len(values) > 0 {
			// values must be a list of byte strings.
			vi := make([]interface{}, len(values))
			for i, v := range values {
				vi[i] = v
			}
			reply["values"] = vi
		}
	case queryAnnounce:
		ihRaw, ok := a["info_hash"].([]byte)
		tokenRaw, hasToken := a["token"].([]byte)
		if !ok || len(ihRaw) != 20 || !hasToken {
			d.sendError(addr, txRaw, 203, "protocol error: bad announce arguments")
			return
		}
		if !d.validToken(addr, tokenRaw) {
			d.sendError(addr, txRaw, 203, "protocol error: bad token")
			return
		}
		var ih [20]byte
		copy(ih[:], ihRaw)
		port := addr.Port
		if implied, _ := a["implied_port"].(int64); implied == 0 {
			if p, ok := a["port"].(int64); ok && p > 0 && p < 65536 {
				port = int(p)
			}
		}
		d.storeAnnouncedPeer(ih, addr.IP, port)
		reply = map[string]interface{}{"id": d.Self[:]}
	default:
		d.sendError(addr, txRaw, 204, fmt.Sprintf("method %q unknown", q))
		return
	}
	d.sendReply(addr, txRaw, reply)
}

// newToken issues a fresh announce token for the given address.
func (d *DHT) newToken(addr *net.UDPAddr) []byte {
	token := make([]byte, 8)
	rand.Read(token)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.tokens[d.key(addr)+"#"+string(token)] = time.Now()
	// Opportunistically drop expired tokens.
	if len(d.tokens) > maxTableSize*4 {
		cutoff := time.Now().Add(-tokenTTL)
		for k, ts := range d.tokens {
			if ts.Before(cutoff) {
				delete(d.tokens, k)
			}
		}
	}
	return token
}

// validToken checks whether the announce token was issued by us recently.
func (d *DHT) validToken(addr *net.UDPAddr, token []byte) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.key(addr) + "#" + string(token)
	ts, ok := d.tokens[k]
	if !ok {
		return false
	}
	if time.Since(ts) > tokenTTL {
		delete(d.tokens, k)
		return false
	}
	return true
}

// storeAnnouncedPeer remembers a peer that announced for an info hash.
func (d *DHT) storeAnnouncedPeer(ih [20]byte, ip net.IP, port int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	set, ok := d.announced[ih]
	if !ok {
		set = map[string]time.Time{}
		d.announced[ih] = set
	}
	set[net.JoinHostPort(ip.String(), fmt.Sprintf("%d", port))] = time.Now()
	// Enforce a per-infohash cap.
	for len(set) > 64 {
		var oldestKey string
		var oldest time.Time
		first := true
		for k, ts := range set {
			if first || ts.Before(oldest) {
				oldestKey, oldest, first = k, ts, false
			}
		}
		delete(set, oldestKey)
	}
}

// storedPeers returns compact peer entries for the info hash, if any.
func (d *DHT) storedPeers(ih [20]byte) [][]byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	set, ok := d.announced[ih]
	if !ok {
		return nil
	}
	cutoff := time.Now().Add(-announcedTTL)
	var out [][]byte
	for k, ts := range set {
		if ts.Before(cutoff) {
			continue
		}
		host, portStr, err := net.SplitHostPort(k)
		if err != nil {
			continue
		}
		ip := net.ParseIP(host)
		port := 0
		fmt.Sscanf(portStr, "%d", &port)
		if ip == nil || port <= 0 || port > 65535 {
			continue
		}
		b := make([]byte, compactPeerSize)
		copy(b, ip.To4())
		b[4] = byte(port >> 8)
		b[5] = byte(port)
		out = append(out, b)
	}
	return out
}

// compactClosest encodes up to 2k known nodes nearest to target.
func (d *DHT) compactClosest(target NodeID) []byte {
	nodes := d.closest(target, bucketSize*2)
	buf := make([]byte, 0, len(nodes)*compactNodeSize)
	for _, n := range nodes {
		ip := n.addr.IP.To4()
		if ip == nil {
			continue
		}
		buf = append(buf, n.id[:]...)
		buf = append(buf, ip...)
		buf = append(buf, byte(n.addr.Port>>8), byte(n.addr.Port))
	}
	return buf
}

// parseCompactNodes decodes the "nodes" field of a KRPC reply.
func parseCompactNodes(b []byte) []*node {
	var out []*node
	for i := 0; i+compactNodeSize <= len(b); i += compactNodeSize {
		entry := b[i : i+compactNodeSize]
		var id NodeID
		copy(id[:], entry[:20])
		ip := net.IPv4(entry[20], entry[21], entry[22], entry[23])
		port := int(entry[24])<<8 | int(entry[25])
		if port == 0 {
			continue
		}
		out = append(out, &node{
			addr: &net.UDPAddr{IP: ip, Port: port},
			id:   id,
		})
	}
	return out
}

// query sends a KRPC query and waits for the matching response.
func (d *DHT) query(addr *net.UDPAddr, q string, args map[string]interface{}, timeout time.Duration) (map[string]interface{}, error) {
	d.queriesMu.Lock()
	d.nextTx++
	tx := uint32(d.nextTx)
	key := queryKey(addr, tx)
	ch := make(chan queryResult, 1)
	d.queries[key] = ch
	d.queriesMu.Unlock()
	defer func() {
		d.queriesMu.Lock()
		delete(d.queries, key)
		d.queriesMu.Unlock()
	}()

	txRaw := []byte{byte(tx >> 24), byte(tx >> 16), byte(tx >> 8), byte(tx)}
	msg := map[string]interface{}{
		"t": txRaw,
		"y": "q",
		"q": q,
		"a": args,
	}
	raw, err := bencode.Encode(msg)
	if err != nil {
		return nil, err
	}
	if _, err := d.conn.WriteToUDP(raw, addr); err != nil {
		return nil, err
	}
	select {
	case res := <-ch:
		return res.reply, res.err
	case <-time.After(timeout):
		return nil, fmt.Errorf("dht query %q to %s timed out", q, addr)
	case <-d.closed:
		return nil, fmt.Errorf("dht node closed")
	}
}

func (d *DHT) send(addr *net.UDPAddr, txRaw []byte, msg map[string]interface{}) {
	raw, err := bencode.Encode(msg)
	if err != nil {
		return
	}
	d.conn.WriteToUDP(raw, addr)
}

func (d *DHT) sendReply(addr *net.UDPAddr, txRaw []byte, reply map[string]interface{}) {
	msg := map[string]interface{}{"t": txRaw, "y": "r", "r": reply}
	d.send(addr, txRaw, msg)
}

func (d *DHT) sendError(addr *net.UDPAddr, txRaw []byte, code int, text string) {
	msg := map[string]interface{}{
		"t": txRaw,
		"y": "e",
		"e": []interface{}{int64(code), text},
	}
	d.send(addr, txRaw, msg)
}

// Bootstrap contacts the well-known routers in parallel to populate
// the routing table.
func (d *DHT) Bootstrap() {
	var wg sync.WaitGroup
	for _, addrStr := range BootstrapNodes {
		wg.Add(1)
		go func(addrStr string) {
			defer wg.Done()
			addr, err := net.ResolveUDPAddr("udp", addrStr)
			if err != nil {
				return
			}
			d.query(addr, queryPing, map[string]interface{}{"id": d.Self[:]}, 5*time.Second)
			d.query(addr, queryFindNode, map[string]interface{}{
				"id":     d.Self[:],
				"target": d.Self[:],
			}, 5*time.Second)
		}(addrStr)
	}
	wg.Wait()
}

// closest returns up to k known nodes nearest to target.
func (d *DHT) closest(target NodeID, k int) []*node {
	d.mu.Lock()
	defer d.mu.Unlock()
	nodes := make([]*node, 0, len(d.table))
	for _, n := range d.table {
		if n.id != (NodeID{}) {
			nodes = append(nodes, n)
		}
	}
	sort.Slice(nodes, func(i, j int) bool {
		return closer(nodes[i].id, nodes[j].id, target)
	})
	if len(nodes) > k {
		nodes = nodes[:k]
	}
	return nodes
}

// lookupResult accumulates state during an iterative lookup.
type lookupResult struct {
	peers   map[string]bool
	tokened []*node // nodes that returned an announce token
}

// DebugLog, if set, receives per-round lookup diagnostics.
var DebugLog func(format string, args ...interface{})

// getPeersRound queries one node for the info hash and returns any
// peers found plus the announce token it gave us.
func (d *DHT) getPeersRound(n *node, infoHash [20]byte) (peers [][]byte, token []byte, newNodes []*node, err error) {
	reply, err := d.query(n.addr, queryGetPeers, map[string]interface{}{
		"id":        d.Self[:],
		"info_hash": infoHash[:],
	}, 4*time.Second)
	if err != nil {
		return nil, nil, nil, err
	}
	if values, ok := reply["values"].([]interface{}); ok {
		for _, v := range values {
			if b, ok := v.([]byte); ok && len(b) >= compactPeerSize && len(b)%compactPeerSize == 0 {
				peers = append(peers, b)
			}
		}
	}
	if token, ok := reply["token"].([]byte); ok {
		token = append([]byte(nil), token...)
	}
	// learnFromReply already added reply nodes to the table; hand them
	// back so the lookup can consider them as fresh candidates.
	if nodesRaw, ok := reply["nodes"].([]byte); ok {
		newNodes = parseCompactNodes(nodesRaw)
	}
	return peers, token, newNodes, nil
}

// GetPeers performs an iterative get_peers lookup (BEP 5) for the info
// hash, returning the peers discovered.
func (d *DHT) GetPeers(infoHash [20]byte, maxPeers int, timeout time.Duration) ([]string, error) {
	return d.lookup(infoHash, maxPeers, timeout, false)
}

// AnnouncePeer performs a get_peers lookup and announces our port to
// the closest nodes that returned a token, so other peers can find us.
// Returns the peers discovered during the lookup.
func (d *DHT) AnnouncePeer(infoHash [20]byte, port int, maxPeers int, timeout time.Duration) ([]string, error) {
	return d.lookup(infoHash, maxPeers, timeout, true)
}

// lookup runs the iterative Kademlia get_peers algorithm.
func (d *DHT) lookup(infoHash [20]byte, maxPeers int, timeout time.Duration, announce bool) ([]string, error) {
	if maxPeers <= 0 {
		maxPeers = 50
	}
	deadline := time.Now().Add(timeout)
	target := NodeID(infoHash)
	res := lookupResult{peers: map[string]bool{}}
	queried := map[string]bool{}

	// Only bootstrap against the well-known routers when the routing
	// table is empty; otherwise existing nodes suffice for the lookup.
	if len(d.closest(target, 1)) == 0 {
		d.Bootstrap()
	}

	for time.Now().Before(deadline) && len(res.peers) < maxPeers {
		// Pick the closest unqueried nodes; replies may have added
		// closer ones to the table since the last round.
		var fresh []*node
		for _, n := range d.closest(target, bucketSize*2) {
			if !queried[n.addr.String()] {
				fresh = append(fresh, n)
				if len(fresh) >= bucketSize {
					break
				}
			}
		}
		if len(fresh) == 0 {
			// No new candidates: the lookup converged.
			break
		}

		type roundResult struct {
			addr  string
			peers [][]byte
			token []byte
		}
		results := make(chan roundResult, len(fresh))
		for _, n := range fresh {
			queried[n.addr.String()] = true
			go func(n *node) {
				peers, token, _, _ := d.getPeersRound(n, infoHash)
				r := roundResult{addr: n.addr.String(), peers: peers, token: token}
				results <- r
			}(n)
		}
		if DebugLog != nil {
			DebugLog("round: fresh=%d queried=%d table=%d peers=%d", len(fresh), len(queried), len(d.table), len(res.peers))
		}
		progressed := false
		for i := 0; i < len(fresh); i++ {
			r := <-results
			if r.token != nil {
				progressed = true
			}
			if len(r.peers) > 0 {
				progressed = true
			}
			for _, b := range r.peers {
				for j := 0; j+compactPeerSize <= len(b); j += compactPeerSize {
					key := net.JoinHostPort(
						net.IP(b[j:j+4]).String(),
						fmt.Sprintf("%d", uint16(b[j+4])<<8|uint16(b[j+5])),
					)
					res.peers[key] = true
				}
			}
			if len(res.peers) >= maxPeers {
				break
			}
			if announce && r.token != nil {
				// The token is only valid for the node that issued it.
				res.tokened = append(res.tokened, &node{addr: freshAddr(fresh, r.addr), token: r.token})
			}
		}
		if !progressed && len(queried) > bucketSize*8 {
			// Queried plenty of nodes with nothing to show; stop early.
			break
		}
	}

	if announce {
		d.announceBatch(infoHash, res.tokened)
	}

	out := make([]string, 0, len(res.peers))
	for p := range res.peers {
		out = append(out, p)
	}
	return out, nil
}

// freshAddr finds the UDP address of a node from the current round by
// its string form, so tokens stay bound to the node that issued them.
func freshAddr(fresh []*node, addrStr string) *net.UDPAddr {
	for _, n := range fresh {
		if n.addr.String() == addrStr {
			return n.addr
		}
	}
	return nil
}

// announceBatch sends announce_peer to nodes holding tokens, in parallel.
func (d *DHT) announceBatch(infoHash [20]byte, tokened []*node) {
	if len(tokened) == 0 {
		return
	}
	if len(tokened) > bucketSize {
		tokened = tokened[:bucketSize]
	}
	var wg sync.WaitGroup
	for _, n := range tokened {
		if n.addr == nil {
			continue
		}
		wg.Add(1)
		go func(n *node) {
			defer wg.Done()
			d.query(n.addr, queryAnnounce, map[string]interface{}{
				"id":        d.Self[:],
				"info_hash": infoHash[:],
				"port":      int64(d.Port),
				"token":     n.token,
			}, 4*time.Second)
		}(n)
	}
	wg.Wait()
}
