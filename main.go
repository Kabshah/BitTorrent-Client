// Command bittorrent is a CLI BitTorrent client.
//
// Usage:
//
//	bittorrent download <file.torrent> [-o outPath]
//	bittorrent magnet <magnet-uri> [-o outPath]
//
// Peers come from the torrent's trackers and, alongside them, the DHT
// (BEP 5): a magnet takes the metadata from whichever has it first, and
// a download the trackers' peers cannot deliver is tried again with the
// DHT's peers.
//
// A magnet download keeps the metadata it fetched as <outPath>/<name>.torrent,
// so the next run can start from that file instead.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"bittorrent/internal/dht"
	"bittorrent/internal/magnet"
	"bittorrent/internal/p2p"
	"bittorrent/internal/torrent"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "download":
		positional, out := parseArgs(os.Args[2:])
		if len(positional) != 1 {
			usage()
		}
		if err := cmdDownload(positional[0], out); err != nil {
			fatal(err)
		}
	case "magnet":
		positional, out := parseArgs(os.Args[2:])
		if len(positional) != 1 {
			usage()
		}
		if err := cmdMagnet(positional[0], out); err != nil {
			fatal(err)
		}
	default:
		usage()
	}
}

// parseArgs extracts "-o <path>" flags and returns the positional
// arguments plus the output path. Unlike the flag package, flags may
// appear anywhere (e.g. after the magnet URI, which the flag package
// would otherwise treat as the start of positional arguments).
func parseArgs(args []string) (positional []string, out string) {
	out = "."
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-o", "--o":
			if i+1 >= len(args) {
				usage()
			}
			out = args[i+1]
			i++
		case "-h", "--help":
			usage()
		default:
			positional = append(positional, args[i])
		}
	}
	return positional, out
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  bittorrent download <file.torrent> [-o outPath]
  bittorrent magnet <magnet-uri>     [-o outPath]`)
	os.Exit(2)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// collectPeers announces to every tracker of the torrent at once and
// returns the peers they reported.
func collectPeers(t *torrent.TorrentFile) ([]p2p.Peer, error) {
	req := newAnnounce(t.InfoHash, 0, uint64(t.TotalLength), "started")
	peers, answered := announceAll(t.AnnounceList, req, trackerWait)
	fmt.Printf("Trackers: %d of %d answered, %d peers\n", answered, len(t.AnnounceList), len(peers))
	if len(peers) == 0 {
		return nil, fmt.Errorf("the trackers gave no peers")
	}
	return peers, nil
}

func cmdDownload(path, out string) error {
	t, err := torrent.Open(path)
	if err != nil {
		return err
	}
	fmt.Printf("Torrent: %s\n", t.Name)
	fmt.Printf("Size: %s (%d pieces of %d bytes)\n", humanBytes(t.TotalLength), t.NumPieces(), t.PieceLength)
	fmt.Printf("Trackers: %d\n", len(t.AnnounceList))

	// The DHT lookup takes a while, so it starts now, in the background:
	// the trackers' peers are tried first, and the DHT's are waited for
	// only if those fall short.
	lookup := startDHTLookup(t.InfoHash)

	start := time.Now()
	fmt.Println("Contacting trackers...")
	peers, trackerErr := collectPeers(t)
	if trackerErr != nil {
		// No tracker gave a peer: the DHT (BEP 5) is all there is.
		peers = dhtFound(lookup)
		if len(peers) == 0 {
			return fmt.Errorf("no peers found: neither the trackers nor the DHT know this torrent")
		}
	}
	fmt.Printf("Found %d peers\n", len(peers))

	err = runDownload(newDownloader(t, peers, out), t.AnnounceList, t.InfoHash, t.TotalLength)
	if err != nil && trackerErr == nil {
		// The trackers' peers did not deliver the torrent. The DHT has
		// been asked all along: try once more with the peers it found,
		// if there are any we have not already tried.
		fmt.Println("The trackers' peers did not deliver the torrent")
		tried := len(peers)
		peers = addPeers(peers, dhtFound(lookup))
		if len(peers) > tried {
			// The first try ended with "stopped", so tell the trackers
			// we are back, and take whatever peers they list now.
			fmt.Println("Contacting trackers...")
			fresh, _ := collectPeers(t)
			peers = addPeers(peers, fresh)
			fmt.Printf("Trying again with %d peers\n", len(peers))
			err = runDownload(newDownloader(t, peers, out), t.AnnounceList, t.InfoHash, t.TotalLength)
		}
	}
	if err != nil {
		return err
	}
	fmt.Printf("Downloaded %s in %s\n", humanBytes(t.TotalLength), time.Since(start).Round(time.Second))
	return nil
}

func cmdMagnet(uri, out string) error {
	m, err := magnet.ParseMagnet(uri)
	if err != nil {
		return err
	}
	fmt.Printf("Magnet: %s\n", m.DisplayName)
	fmt.Printf("Info hash: %x\n", m.InfoHash)
	fmt.Printf("Trackers: %d\n", len(m.Trackers))

	// Started first thing: the lookup is slow, and the DHT's peers are
	// asked for the metadata the moment they turn up.
	lookup := startDHTLookup(m.InfoHash)

	peerStrs := discoverPeers(m)
	infoRaw, peerStrs, err := getMetadata(context.Background(), m.InfoHash, peerStrs, lookup)
	if err != nil {
		return err
	}
	fmt.Printf("Found %d peers\n", len(peerStrs))

	t, err := torrent.FromInfoDict(infoRaw)
	if err != nil {
		return err
	}
	fmt.Printf("Torrent: %s (%d pieces)\n", t.Name, t.NumPieces())

	// Keep the metadata as a .torrent file: the next run can start from
	// it with "bittorrent download" instead of going through the DHT.
	torrentPath, saved, err := torrent.SaveMetainfo(out, t.Name, infoRaw, m.Trackers)
	switch {
	case err != nil:
		fmt.Println("Could not save the .torrent file:", err)
	case saved:
		fmt.Printf("Saved %s\n", torrentPath)
	default:
		fmt.Printf("%s already exists, left as it is\n", torrentPath)
	}

	d := newDownloader(t, peerAddrs(peerStrs), out)
	start := time.Now()
	if err := runDownload(d, m.Trackers, m.InfoHash, t.TotalLength); err != nil {
		return err
	}
	fmt.Printf("Downloaded %s in %s\n", humanBytes(t.TotalLength), time.Since(start).Round(time.Second))
	return nil
}

// unknownLeft is what trackers are told while the metadata is still being
// fetched: the torrent's size is unknown, and left=0 would mean we are a
// seeder.
const unknownLeft = 16384

// discoverPeers asks the magnet's trackers for peers. The DHT lookup is
// up to the caller: it takes far longer, so it runs alongside.
func discoverPeers(m *magnet.Magnet) []string {
	req := newAnnounce(m.InfoHash, 0, unknownLeft, "started")
	peers, answered := announceAll(m.Trackers, req, trackerWait)
	fmt.Printf("Trackers: %d of %d answered, %d peers\n", answered, len(m.Trackers), len(peers))
	var addrs []string
	for _, p := range peers {
		addrs = append(addrs, p.String())
	}
	return addrs
}

// discoverViaDHT runs a BEP 5 get_peers lookup for the info hash.
// Returns whatever peer addresses the swarm reported (may be empty).
func discoverViaDHT(infoHash [20]byte) []string {
	node, err := dht.NewDHT(0)
	if err != nil {
		fmt.Println("DHT unavailable:", err)
		return nil
	}
	defer node.Close()
	node.Bootstrap()
	peerStrs, err := node.GetPeers(infoHash, 50, 90*time.Second)
	if err != nil {
		fmt.Println("DHT lookup:", err)
		return nil
	}
	return peerStrs
}

// dhtLookup asks the DHT for the peers of a torrent. A variable so tests
// can stand in for the real network.
var dhtLookup = discoverViaDHT

// startDHTLookup begins asking the DHT (BEP 5) for peers in the
// background and returns the channel its answer arrives on. A lookup
// takes a while, so it runs alongside the trackers and is waited for
// only by whoever needs it.
func startDHTLookup(infoHash [20]byte) <-chan []string {
	found := make(chan []string, 1)
	go func() { found <- dhtLookup(infoHash) }()
	return found
}

// dhtFound waits for the answer of the lookup startDHTLookup began and
// returns the peers the DHT has for the torrent.
func dhtFound(found <-chan []string) []p2p.Peer {
	fmt.Println("Asking the DHT for peers...")
	return peerAddrs(<-found)
}

// getMetadata fetches the info dict. The tracker peers are asked right
// away, and whatever the DHT lookup (running in the background) finds is
// asked as well the moment it arrives: for many swarms only one of the two
// can provide the metadata, and this way neither has to wait for the
// other. The peers the download should use are returned along with it.
func getMetadata(ctx context.Context, infoHash [20]byte, trackerPeers []string, dhtPeers <-chan []string) (infoRaw []byte, all []string, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // the attempt that loses the race stops asking peers

	type attempt struct {
		peers   []string // the peers that were asked
		infoRaw []byte
		err     error
	}
	attempts := make(chan attempt, 2)
	progress := func(msg string) { fmt.Printf("\r%s", msg) }
	ask := func(peers []string) {
		raw, err := magnet.FetchMetadata(ctx, infoHash, peers, progress)
		attempts <- attempt{peers, raw, err}
	}

	// The DHT is slow to answer, but its peers are often the ones that
	// have the metadata: tracker lists are full of addresses nobody can
	// reach.
	go func() {
		peers := unseenPeers(trackerPeers, <-dhtPeers)
		if ctx.Err() != nil {
			return // the trackers already delivered
		}
		if len(peers) == 0 {
			msg := "the DHT found no further peers"
			if len(trackerPeers) == 0 {
				msg = "could not discover any peers: neither the trackers nor the DHT know this torrent"
			}
			attempts <- attempt{err: errors.New(msg)}
			return
		}
		fmt.Printf("The DHT found %d more peers\n", len(peers))
		ask(peers)
	}()
	trying := 1
	if len(trackerPeers) > 0 {
		trying++
		go ask(trackerPeers)
	}

	fmt.Println("Fetching metadata...")
	defer fmt.Println()
	for ; trying > 0; trying-- {
		a := <-attempts
		if a.err == nil {
			all = append(append([]string(nil), trackerPeers...), unseenPeers(trackerPeers, a.peers)...)
			return a.infoRaw, all, nil
		}
		err = a.err
	}
	return nil, trackerPeers, err
}

// unseenPeers returns the addresses in candidates that known does not have.
func unseenPeers(known, candidates []string) []string {
	seen := make(map[string]bool, len(known))
	for _, p := range known {
		seen[p] = true
	}
	var fresh []string
	for _, p := range candidates {
		if !seen[p] {
			seen[p] = true
			fresh = append(fresh, p)
		}
	}
	return fresh
}

// addPeers returns known plus the peers in more that known does not
// already have.
func addPeers(known, more []p2p.Peer) []p2p.Peer {
	seen := make(map[string]bool, len(known))
	for _, p := range known {
		seen[p.String()] = true
	}
	for _, p := range more {
		if !seen[p.String()] {
			seen[p.String()] = true
			known = append(known, p)
		}
	}
	return known
}

func humanBytes(n int) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := unit, 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}

// newDownloader builds a Downloader that shows a progress bar.
func newDownloader(t *torrent.TorrentFile, peers []p2p.Peer, out string) *torrent.Downloader {
	return &torrent.Downloader{
		Torrent: t,
		Peers:   peers,
		OutPath: out,
		Workers: 32,
		Progress: func(done, total int) {
			pct := 100 * done / total
			fmt.Printf("\r[%-40s] %3d%% (%d/%d pieces)",
				strings.Repeat("=", 40*done/total)+strings.Repeat(" ", 40-(40*done/total)),
				pct, done, total)
			if done == total {
				fmt.Println()
			}
		},
	}
}

// peerAddrs converts "ip:port" strings (from DHT) into Peers.
func peerAddrs(addrs []string) []p2p.Peer {
	var out []p2p.Peer
	seen := map[string]bool{}
	for _, a := range addrs {
		host, portStr, err := net.SplitHostPort(a)
		if err != nil {
			continue
		}
		ip := net.ParseIP(host)
		if ip == nil {
			continue
		}
		port, err := net.LookupPort("tcp", portStr)
		if err != nil || port <= 0 {
			continue
		}
		p := p2p.Peer{IP: ip, Port: uint16(port)}
		if !seen[p.String()] {
			seen[p.String()] = true
			out = append(out, p)
		}
	}
	return out
}
