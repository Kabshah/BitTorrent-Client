package main

import (
	"fmt"
	"os"
	"os/signal"
	"time"

	"bittorrent/internal/p2p"
	"bittorrent/internal/torrent"
	"bittorrent/internal/tracker"
)

// How long trackers get. Dead ones are common, and waiting for them made
// both the start and the end of a download slow. Variables so tests can
// shorten them.
var (
	// trackerWait is how long the trackers have to answer while we are
	// looking for peers.
	trackerWait = 10 * time.Second
	// announceTimeout is how long they have when we tell them we finished
	// or stopped, which is on our way out.
	announceTimeout = 5 * time.Second
)

// newAnnounce is the request we send to a tracker: the event (if any),
// what we have downloaded so far and what is still missing.
func newAnnounce(infoHash [20]byte, downloaded, left uint64, event string) tracker.AnnounceRequest {
	return tracker.AnnounceRequest{
		InfoHash:   infoHash,
		PeerID:     p2p.NewHandshake(infoHash).PeerID,
		Port:       6881,
		Downloaded: downloaded,
		Left:       left,
		Compact:    true,
		Event:      event,
	}
}

// announceAll announces to every tracker of the torrent at once and
// returns the peers they reported as soon as every tracker has either
// answered or given up, and never later than wait. answered is how many
// trackers did answer. Best effort: a tracker that fails is skipped.
func announceAll(trackers []string, req tracker.AnnounceRequest, wait time.Duration) (peers []p2p.Peer, answered int) {
	// A reply is nil when the tracker failed: that too ends its wait.
	replies := make(chan []p2p.Peer, len(trackers))
	for _, rawURL := range trackers {
		go func(rawURL string) {
			tr, err := tracker.NewTracker(rawURL)
			if err != nil {
				replies <- nil
				return
			}
			resp, err := tr.Announce(req)
			if err != nil {
				replies <- nil
				return
			}
			replies <- append([]p2p.Peer{}, resp.Peers...)
		}(rawURL)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	seen := map[string]bool{}
	for waiting := len(trackers); waiting > 0; waiting-- {
		select {
		case reported := <-replies:
			if reported == nil {
				continue // that tracker gave up; nothing is left to wait for
			}
			answered++
			for _, p := range reported {
				if !seen[p.String()] {
					seen[p.String()] = true
					peers = append(peers, p)
				}
			}
		case <-timer.C:
			return peers, answered // the rest are dead or too slow to matter
		}
	}
	return peers, answered
}

// tellTrackers announces an event to every tracker of the torrent.
func tellTrackers(trackers []string, infoHash [20]byte, downloaded, left uint64, event string) {
	if len(trackers) == 0 {
		return
	}
	fmt.Printf("Telling %d tracker(s): %s\n", len(trackers), event)
	req := newAnnounce(infoHash, downloaded, left, event)
	if _, answered := announceAll(trackers, req, announceTimeout); answered < len(trackers) {
		fmt.Println("Not every tracker answered in time")
	}
}

// runDownload downloads the torrent and keeps the trackers up to date
// about it (BEP 3 events): "stopped" when the download is given up or
// the user interrupts, "completed" followed by "stopped" when it ends.
func runDownload(d *torrent.Downloader, trackers []string, infoHash [20]byte, total int) error {
	stopWatching := watchInterrupt(func() {
		fmt.Println("\nInterrupted: telling the trackers we stopped")
		done := d.BytesDone()
		tellTrackers(trackers, infoHash, uint64(done), uint64(total-done), "stopped")
		os.Exit(130)
	})
	defer stopWatching()

	if err := d.Download(); err != nil {
		done := d.BytesDone()
		tellTrackers(trackers, infoHash, uint64(done), uint64(total-done), "stopped")
		return err
	}
	// Two announces, as they mean different things to a tracker: the
	// first counts a finished download, the second takes us out of the
	// swarm.
	tellTrackers(trackers, infoHash, uint64(total), 0, "completed")
	tellTrackers(trackers, infoHash, uint64(total), 0, "stopped")
	return nil
}

// watchInterrupt runs action when the user presses Ctrl+C — the process
// would otherwise end without a chance to say goodbye — and returns a
// function that stops watching, for a normal exit.
func watchInterrupt(action func()) (stop func()) {
	interrupted := make(chan os.Signal, 1)
	signal.Notify(interrupted, os.Interrupt)
	finished := make(chan struct{})
	go func() {
		select {
		case <-interrupted:
			// A second Ctrl+C ends the program at once, even mid-action.
			go func() {
				<-interrupted
				os.Exit(130)
			}()
			action()
		case <-finished:
		}
	}()
	return func() {
		signal.Stop(interrupted)
		close(finished)
	}
}
