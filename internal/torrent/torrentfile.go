// Package torrent parses .torrent files and drives downloads.
package torrent

import (
	"crypto/sha1"
	"fmt"
	"os"

	"bittorrent/internal/bencode"
	"bittorrent/internal/p2p"
)

// FileEntry is one file inside a multi-file torrent.
type FileEntry struct {
	Path   []string // path components relative to the torrent name
	Length int
}

// TorrentFile represents a parsed .torrent file.
type TorrentFile struct {
	AnnounceList []string // all tracker URLs (tier order flattened)
	InfoHash     [20]byte
	PieceLength  int
	Pieces       [][20]byte // SHA-1 hash per piece
	Name         string
	Files        []FileEntry // exactly one entry for single-file torrents
	TotalLength  int
	InfoDict     map[string]interface{} // raw info dict (for metadata saving)
	// multiFile is set when the info dict has a "files" list, even if it
	// lists a single file: such torrents still get their own folder.
	multiFile bool
}

// Open parses a .torrent file from disk.
func Open(path string) (*TorrentFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

// Parse decodes raw .torrent bytes.
func Parse(data []byte) (*TorrentFile, error) {
	v, err := bencode.Decode(data)
	if err != nil {
		return nil, fmt.Errorf("parsing torrent: %w", err)
	}
	root, ok := v.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("torrent root is not a dict")
	}
	if _, ok := root["info"].(map[string]interface{}); !ok {
		return nil, fmt.Errorf("torrent missing info dict")
	}
	// The info hash is the SHA-1 of the info dict's original bytes, so
	// slice them out of the file. Re-encoding the decoded dict gives
	// different bytes whenever the file's keys are not in sorted order.
	infoRaw, err := bencode.RawDictValue(data, "info")
	if err != nil {
		return nil, fmt.Errorf("parsing torrent: %w", err)
	}
	t, err := fromInfoDict(infoRaw)
	if err != nil {
		return nil, err
	}
	t.parseAnnounceList(root)
	return t, nil
}

// FromInfoDict builds a TorrentFile from a raw bencoded info dict,
// as obtained via magnet metadata exchange (BEP 9).
func FromInfoDict(infoRaw []byte) (*TorrentFile, error) {
	return fromInfoDict(infoRaw)
}

func fromInfoDict(infoRaw []byte) (*TorrentFile, error) {
	v, err := bencode.Decode(infoRaw)
	if err != nil {
		return nil, fmt.Errorf("parsing info dict: %w", err)
	}
	info, ok := v.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("info is not a dict")
	}
	t := &TorrentFile{
		InfoHash: sha1.Sum(infoRaw),
		InfoDict: info,
		Files:    []FileEntry{},
		Pieces:   [][20]byte{},
	}
	if err := t.parseInfo(info); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *TorrentFile) parseInfo(info map[string]interface{}) error {
	if name, ok := info["name"].([]byte); ok {
		t.Name = string(name)
	} else {
		t.Name = "torrent"
	}
	pl, ok := info["piece length"].(int64)
	if !ok {
		return fmt.Errorf("torrent missing piece length")
	}
	t.PieceLength = int(pl)

	piecesRaw, ok := info["pieces"].([]byte)
	if !ok {
		return fmt.Errorf("torrent missing pieces")
	}
	if len(piecesRaw)%20 != 0 {
		return fmt.Errorf("pieces length %d not a multiple of 20", len(piecesRaw))
	}
	for i := 0; i < len(piecesRaw); i += 20 {
		var hash [20]byte
		copy(hash[:], piecesRaw[i:i+20])
		t.Pieces = append(t.Pieces, hash)
	}

	if length, ok := info["length"].(int64); ok {
		// Single-file torrent.
		t.TotalLength = int(length)
		t.Files = append(t.Files, FileEntry{Path: []string{t.Name}, Length: int(length)})
		return nil
	}
	// Multi-file torrent.
	filesRaw, ok := info["files"].([]interface{})
	if !ok {
		return fmt.Errorf("torrent has neither length nor files")
	}
	t.multiFile = true
	for _, f := range filesRaw {
		fd, ok := f.(map[string]interface{})
		if !ok {
			return fmt.Errorf("bad file entry")
		}
		length, _ := fd["length"].(int64)
		entry := FileEntry{Length: int(length)}
		if pathList, ok := fd["path"].([]interface{}); ok {
			for _, comp := range pathList {
				if b, ok := comp.([]byte); ok {
					entry.Path = append(entry.Path, string(b))
				}
			}
		}
		if len(entry.Path) == 0 {
			return fmt.Errorf("file entry with empty path")
		}
		t.Files = append(t.Files, entry)
		t.TotalLength += int(length)
	}
	return nil
}

func (t *TorrentFile) parseAnnounceList(root map[string]interface{}) {
	seen := map[string]bool{}
	add := func(raw []byte) {
		u := string(raw)
		if u != "" && !seen[u] {
			seen[u] = true
			t.AnnounceList = append(t.AnnounceList, u)
		}
	}
	if announce, ok := root["announce"].([]byte); ok {
		add(announce)
	}
	if tiers, ok := root["announce-list"].([]interface{}); ok {
		for _, tier := range tiers {
			if urls, ok := tier.([]interface{}); ok {
				for _, u := range urls {
					if b, ok := u.([]byte); ok {
						add(b)
					}
				}
			}
		}
	}
}

// NumPieces returns the number of pieces in the torrent.
func (t *TorrentFile) NumPieces() int { return len(t.Pieces) }

// IsMultiFile reports whether the torrent has a "files" list, which gets
// its own folder (even when the list holds a single file).
func (t *TorrentFile) IsMultiFile() bool { return t.multiFile }

// PieceSize returns the size of piece i (last piece may be shorter).
func (t *TorrentFile) PieceSize(i int) int {
	if i < 0 || i >= len(t.Pieces) {
		return 0
	}
	if i == len(t.Pieces)-1 {
		return t.TotalLength - t.PieceLength*i
	}
	return t.PieceLength
}

// NumBlocks returns how many blocks piece i is divided into.
func (t *TorrentFile) NumBlocks(i int) int {
	return (t.PieceSize(i) + p2p.BlockSize - 1) / p2p.BlockSize
}

// BlockSize returns the size of block b inside piece i.
func (t *TorrentFile) BlockSize(i, b int) int {
	size := t.PieceSize(i)
	begin := b * p2p.BlockSize
	if begin >= size {
		return 0
	}
	if begin+p2p.BlockSize > size {
		return size - begin
	}
	return p2p.BlockSize
}
