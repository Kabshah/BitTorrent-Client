# Go BitTorrent Client

A CLI BitTorrent client written from scratch in **Go** with **zero external dependencies**. It supports both `.torrent` files and `magnet:` URIs, discovers peers concurrently via HTTP/HTTPS/UDP trackers and a Kademlia DHT, fetches metadata over the wire, and downloads pieces in parallel with SHA-1 verification.

![Go Version](https://img.shields.io/badge/Go-1.25.10-00ADD8?logo=go&logoColor=white)
![Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)
![Protocol](https://img.shields.io/badge/BitTorrent-BEP%203%20%7C%205%20%7C%209%20%7C%2010%20%7C%2015-blue)

---

## Features

- **Zero External Dependencies** — Built entirely using the Go standard library (custom bencode encoder/decoder, KRPC DHT, tracker protocols, and peer wire protocol).
- **`.torrent` & Magnet Link Support** — Download directly from `.torrent` files or `magnet:?xt=urn:btih:...` URIs (both 40-char hex and 32-char base32 info hashes).
- **Concurrent Peer Discovery** — Announces to all trackers simultaneously (HTTP/HTTPS & UDP) while running a Kademlia DHT lookup in the background.
- **Metadata Race & Caching** — For magnet links, races tracker peers against DHT peers to fetch the `info` dictionary via `ut_metadata` (BEP 9/10) as fast as possible, verifies its SHA-1 info hash, and saves `<outPath>/<name>.torrent` so future runs can skip metadata discovery.
- **Parallel Worker Pool Downloader** — Uses up to 32 concurrent peer workers pulling from a shared piece work queue, with automatic retry rounds, bad-peer tracking, and stall/request timeouts.
- **Smart DHT Fallback** — If trackers return no peers or their peers fail to deliver the torrent, seamlessly retries using peers discovered by the DHT.
- **Graceful Shutdown & Tracker Events** — Sends proper BEP 3 lifecycle events (`started`, `completed`, `stopped`). Pressing `Ctrl+C` notifies trackers that the client has stopped (press twice to exit immediately).
- **Live Terminal Progress** — Displays an ASCII progress bar with percentage and piece counts.

---

## Supported BEPs

| BEP | Description | Package |
| --- | --- | --- |
| **BEP 3** | The BitTorrent Protocol (peer wire, HTTP trackers, events) | `internal/p2p`, `internal/tracker`, `internal/torrent` |
| **BEP 5** | Kademlia DHT Protocol (`ping`, `find_node`, `get_peers`, `announce_peer`) | `internal/dht` |
| **BEP 9** | Extension for Peers to Send Metadata Files (`ut_metadata`) | `internal/magnet` |
| **BEP 10** | Extension Protocol (extended handshake & message IDs) | `internal/p2p`, `internal/magnet` |
| **BEP 15** | UDP Tracker Protocol | `internal/tracker` |

---

## How It Works

```mermaid
flowchart LR
    A[".torrent / magnet URI"] --> B["Trackers (HTTP/UDP)"]
    A --> C["DHT Lookup (BEP 5)"]
    B --> D{"Magnet?"}
    C --> D
    D -- Yes --> E["Metadata Exchange (BEP 9/10)"]
    E --> F["Save .torrent cache"]
    E --> G["Worker Pool (32 workers)"]
    D -- No --> G
    G --> H["Verify SHA-1 & Write to Disk"]
```

---

## Getting Started

### Build

```bash
go build -o bittorrent .
```

### Usage

```bash
# Download from a .torrent file
.\bittorrent.exe download .\bbb.torrent -o .\downloads


# Download from a magnet URI
.\bittorrent.exe magnet "<YAHAN_APNA_MAGNET_LINK_PASTE_KAREIN>" -o .\downloads
```


### Example Output


![alt text](static/image.png)


---

Invoke-WebRequest -Uri "https://webtorrent.io/torrents/big-buck-bunny.torrent" -OutFile "bbb.torrent"
.\bittorrent.exe download .\bbb.torrent -o .\downloads