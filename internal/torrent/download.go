package torrent

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"sync"
	"time"

	"bittorrent/internal/p2p"
)

const (
	// maxWorkers caps concurrent peer connections.
	maxWorkers = 32
	// maxPieceAttempts is how many times a piece is retried within one round.
	maxPieceAttempts = 3
	// maxSkipStreak makes a worker give up if its peer lacks many wanted pieces.
	maxSkipStreak = 64
	// pieceGrace is the time a peer gets for a piece on top of what the
	// piece needs at minPieceSpeed.
	pieceGrace = 30 * time.Second
	// minPieceSpeed is the average speed, in bytes per second, a peer has
	// to keep up on a piece.
	minPieceSpeed = 20 * 1024
)

// How long a peer gets before we move on to another one. These are
// variables so tests can shorten them.
var (
	// unchokeWait is how long a choked peer gets to unchoke us.
	unchokeWait = 60 * time.Second
	// stallTimeout is how long an unchoked peer may go without
	// delivering a block.
	stallTimeout = 60 * time.Second
	// requestTimeout is how long a block request may go unanswered
	// before it is sent again.
	requestTimeout = 20 * time.Second
)

// workItem is a piece download task travelling through the work queue.
type workItem struct {
	index    int
	attempts int
}

// pieceResult is the outcome of a worker's attempt at a piece.
type pieceResult struct {
	index    int
	buf      []byte
	attempts int
	err      error
}

// Downloader coordinates parallel piece downloads from many peers
// using a worker pool pulling from a shared work queue.
type Downloader struct {
	Torrent  *TorrentFile
	Peers    []p2p.Peer
	OutPath  string
	Workers  int
	Progress func(completed, total int)

	fileIO     *FileIO
	mu         sync.Mutex
	doneCount  int
	doneBytes  int // bytes of verified pieces written to disk
	totalCount int
	badMu      sync.Mutex // guards badPeers, written by all workers
}

// markBad flags a peer as unusable.
func (d *Downloader) markBad(badPeers map[string]bool, peer p2p.Peer) {
	d.badMu.Lock()
	defer d.badMu.Unlock()
	badPeers[peer.String()] = true
}

// isBad reports whether a peer has been flagged unusable.
func (d *Downloader) isBad(badPeers map[string]bool, peer p2p.Peer) bool {
	d.badMu.Lock()
	defer d.badMu.Unlock()
	return badPeers[peer.String()]
}

// Download downloads all pieces and writes the result to disk.
func (d *Downloader) Download() error {
	if d.Workers <= 0 {
		d.Workers = maxWorkers
	}
	fileIO, err := NewFileIO(d.Torrent, d.OutPath)
	if err != nil {
		return fmt.Errorf("preparing output: %w", err)
	}
	defer fileIO.Close()
	d.fileIO = fileIO

	total := d.Torrent.NumPieces()
	missing := make([]int, 0, total)
	for i := 0; i < total; i++ {
		missing = append(missing, i)
	}
	d.totalCount = total
	d.doneCount = 0
	d.doneBytes = 0
	badPeers := map[string]bool{}

	for round := 0; round < 3 && len(missing) > 0; round++ {
		peers := make([]p2p.Peer, 0, len(d.Peers))
		for _, p := range d.Peers {
			if !badPeers[p.String()] {
				peers = append(peers, p)
			}
		}
		if len(peers) == 0 {
			break
		}
		completed := d.runRound(missing, peers, badPeers)
		next := missing[:0]
		for _, idx := range missing {
			if !completed[idx] {
				next = append(next, idx)
			}
		}
		missing = next
	}
	if len(missing) > 0 {
		return fmt.Errorf("failed to download %d of %d pieces", len(missing), total)
	}
	return nil
}

// BytesDone is how many bytes of verified pieces have been written to
// disk so far. Safe to call while Download is running.
func (d *Downloader) BytesDone() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.doneBytes
}

// runRound attempts to download the given pieces using a worker pool.
// Workers pull peers from a shared queue, so every peer gets tried
// (not just the first few), and piece tasks from a shared work queue.
// Returns the set of pieces successfully downloaded and verified.
func (d *Downloader) runRound(tasks []int, peers []p2p.Peer, badPeers map[string]bool) map[int]bool {
	work := make(chan workItem, len(tasks)*maxPieceAttempts)
	results := make(chan pieceResult, len(tasks)*maxPieceAttempts)
	quit := make(chan struct{})
	for _, idx := range tasks {
		work <- workItem{index: idx}
	}

	peerCh := make(chan p2p.Peer, len(peers))
	for _, p := range peers {
		peerCh <- p
	}
	close(peerCh)

	numWorkers := len(peers)
	if numWorkers > d.Workers {
		numWorkers = d.Workers
	}
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go d.worker(peerCh, badPeers, work, results, quit, &wg)
	}
	workersExited := make(chan struct{})
	go func() {
		wg.Wait()
		close(workersExited)
	}()

	completed := map[int]bool{}
	process := func(r pieceResult) {
		if r.err == nil && d.storePiece(r.index, r.buf) {
			if !completed[r.index] {
				completed[r.index] = true
				d.mu.Lock()
				d.doneCount++
				d.doneBytes += len(r.buf)
				done, total := d.doneCount, d.totalCount
				d.mu.Unlock()
				if d.Progress != nil {
					d.Progress(done, total)
				}
			}
			return
		}
		if r.attempts+1 < maxPieceAttempts {
			d.requeue(work, quit, workItem{index: r.index, attempts: r.attempts + 1})
		}
	}

	for len(completed) < len(tasks) {
		select {
		case r := <-results:
			process(r)
		case <-workersExited:
			// All peers exhausted. Drain whatever workers already
			// produced, then stop.
			draining := true
			for draining {
				select {
				case r := <-results:
					process(r)
				default:
					draining = false
				}
			}
			close(quit)
			wg.Wait()
			return completed
		}
	}
	close(quit)
	wg.Wait()
	return completed
}

// worker repeatedly pulls a peer from the queue, connects, and serves
// piece tasks until that peer proves useless, then moves on to the
// next peer. This way every discovered peer gets a chance, not just
// the first few in the list.
func (d *Downloader) worker(peerCh <-chan p2p.Peer, badPeers map[string]bool, work chan workItem, results chan<- pieceResult, quit chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	for peer := range peerCh {
		if d.isBad(badPeers, peer) {
			continue
		}
		select {
		case <-quit:
			return
		default:
		}
		client, err := p2p.NewClient(peer, d.Torrent.InfoHash)
		if err != nil {
			d.markBad(badPeers, peer)
			continue
		}
		if err := client.SendInterested(); err != nil {
			client.Close()
			d.markBad(badPeers, peer)
			continue
		}
		d.serveWork(client, peer, badPeers, work, results, quit)
		client.Close()
	}
}

// serveWork pulls piece tasks for one connected peer until the work
// runs out, the peer proves useless, or the round ends.
func (d *Downloader) serveWork(client *p2p.Client, peer p2p.Peer, badPeers map[string]bool, work chan workItem, results chan<- pieceResult, quit chan struct{}) {
	skips := 0
	for {
		var item workItem
		var ok bool
		select {
		case item, ok = <-work:
			if !ok {
				return
			}
		case <-quit:
			return
		}
		if !client.HasPiece(item.index) {
			// This peer does not have the piece; requeue for another
			// worker, and move on once this peer skipped too many.
			if skips++; skips > maxSkipStreak {
				d.requeue(work, quit, item)
				return
			}
			if !d.requeue(work, quit, item) {
				return
			}
			continue
		}
		skips = 0
		buf, err := d.attemptPiece(client, item.index)
		if err != nil {
			// A timeout or a dropped connection is usually temporary: the
			// piece goes back to the queue and the peer is left alone
			// until the next round rather than marked bad.
			results <- pieceResult{index: item.index, attempts: item.attempts, err: err}
			return
		}
		if !d.verifyPiece(item.index, buf) {
			// The piece does not hash: this peer is broken or hostile.
			// Drop it for good and hand the piece to someone else.
			d.markBad(badPeers, peer)
			d.requeue(work, quit, workItem{index: item.index, attempts: item.attempts})
			return
		}
		select {
		case results <- pieceResult{index: item.index, buf: buf, attempts: item.attempts}:
		case <-quit:
			return
		}
	}
}

// requeue puts a task back on the work queue. Returns false if quitting.
func (d *Downloader) requeue(work chan workItem, quit chan struct{}, item workItem) bool {
	select {
	case work <- item:
		return true
	case <-quit:
		return false
	}
}

// attemptPiece downloads all blocks of one piece from the peer. Running
// out of patience here is not held against the peer: busy ones are slow
// to unchoke and get another chance in a later round.
func (d *Downloader) attemptPiece(c *p2p.Client, index int) ([]byte, error) {
	size := d.Torrent.PieceSize(index)
	buf := make([]byte, size)
	numBlocks := d.Torrent.NumBlocks(index)
	// received[b]: block b is in buf. A non-zero requestedAt[b]: a request
	// for block b is outstanding since then. A peer that chokes us throws
	// those requests away, and one that ignores a request for
	// requestTimeout gets it again.
	received := make([]bool, numBlocks)
	requestedAt := make([]time.Time, numBlocks)
	doneBlocks, pending := 0, 0
	start := time.Now()
	// progress is when the peer last did something useful: unchoked us
	// or delivered a block.
	progress := start

	for {
		now := time.Now()
		// giveUp is when we move on to another peer; wake is when the
		// oldest unanswered request is due again, if that comes first.
		giveUp := start.Add(pieceLimit(size))
		var wake time.Time
		if c.IsChoked() {
			if l := progress.Add(unchokeWait); l.Before(giveUp) {
				giveUp = l
			}
		} else {
			for b := 0; b < numBlocks; b++ {
				if received[b] || requestedAt[b].IsZero() {
					continue
				}
				if due := requestedAt[b].Add(requestTimeout); now.Before(due) {
					if wake.IsZero() || due.Before(wake) {
						wake = due
					}
				}
			}
			for b := 0; b < numBlocks && pending < p2p.MaxBacklog; b++ {
				if received[b] {
					continue
				}
				if !requestedAt[b].IsZero() {
					if now.Before(requestedAt[b].Add(requestTimeout)) {
						continue // still outstanding
					}
					pending-- // ignored so far: asking again below
				}
				if err := c.SendRequest(index, b*p2p.BlockSize, d.Torrent.BlockSize(index, b)); err != nil {
					return nil, err
				}
				requestedAt[b] = now
				pending++
			}
			if l := progress.Add(stallTimeout); l.Before(giveUp) {
				giveUp = l
			}
		}
		if doneBlocks == numBlocks {
			return buf, nil
		}
		if !now.Before(giveUp) {
			if c.IsChoked() {
				return nil, fmt.Errorf("piece %d: peer did not unchoke us", index)
			}
			return nil, fmt.Errorf("piece %d: peer stalled", index)
		}
		if wake.IsZero() || wake.After(giveUp) {
			wake = giveUp
		}
		msg, err := c.ReadUntil(wake)
		if err != nil {
			if errors.Is(err, p2p.ErrReadWindow) {
				continue // the top of the loop asks again, or gives up
			}
			return nil, err
		}
		switch {
		case msg == nil:
			// Keep-alive from the peer.
		case msg.ID == p2p.MsgChoke:
			for b := range requestedAt {
				requestedAt[b] = time.Time{}
			}
			pending = 0
			progress = time.Now()
		case msg.ID == p2p.MsgUnchoke:
			progress = time.Now()
		case msg.ID != p2p.MsgPiece:
			// Nothing we act on here.
		default:
			begin, block, err := p2p.ParsePiece(index, msg.Payload)
			if err != nil {
				return nil, err
			}
			if begin%p2p.BlockSize != 0 {
				return nil, fmt.Errorf("piece %d: unaligned block offset %d", index, begin)
			}
			blockIdx := begin / p2p.BlockSize
			if blockIdx >= numBlocks || len(block) != d.Torrent.BlockSize(index, blockIdx) {
				return nil, fmt.Errorf("piece %d: bad block at offset %d", index, begin)
			}
			if received[blockIdx] {
				continue // a second copy of a block that was asked for twice
			}
			copy(buf[begin:], block)
			received[blockIdx] = true
			if !requestedAt[blockIdx].IsZero() {
				requestedAt[blockIdx] = time.Time{}
				pending--
			}
			doneBlocks++
			progress = time.Now()
		}
	}
}

// pieceLimit is how long a peer may take over a piece of this size: a
// grace period plus the time the piece needs at minPieceSpeed.
func pieceLimit(size int) time.Duration {
	return pieceGrace + time.Duration(size)*time.Second/minPieceSpeed
}

// verifyPiece checks a downloaded piece against its SHA-1 hash.
func (d *Downloader) verifyPiece(index int, buf []byte) bool {
	return sha1.Sum(buf) == d.Torrent.Pieces[index]
}

// storePiece writes a verified piece to disk.
func (d *Downloader) storePiece(index int, buf []byte) bool {
	return d.fileIO.WritePiece(index, buf) == nil
}
