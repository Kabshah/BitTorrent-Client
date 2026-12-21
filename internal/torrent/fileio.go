package torrent

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// FileIO writes downloaded pieces into their on-disk layout,
// supporting both single-file and multi-file torrents.
type FileIO struct {
	baseDir string
	torrent *TorrentFile
	handles map[string]*os.File
	offsets []int64 // start offset of each piece within the virtual byte stream
}

// fileKey is the map key used for a file's open handle.
func fileKey(path []string) string {
	if len(path) > 1 {
		return path[0] + "/" + filepath.Join(path[1:]...)
	}
	return path[0]
}

// safeRelPath validates the path components of a file inside a torrent,
// makes each of them a usable file name, and joins them. A torrent is
// untrusted input: a component such as ".." (or one containing a path
// separator) would let it write outside the output directory.
func safeRelPath(components []string) (string, error) {
	if len(components) == 0 {
		return "", fmt.Errorf("empty path")
	}
	names := make([]string, len(components))
	for i, c := range components {
		if c == "" || c == "." || c == ".." {
			return "", fmt.Errorf("unsafe path component %q", c)
		}
		if strings.ContainsAny(c, `/\`) || strings.ContainsRune(c, 0) {
			return "", fmt.Errorf("unsafe path component %q", c)
		}
		// Sanitising also takes care of "C:" and friends: without the
		// colon they are ordinary names.
		names[i] = safeComponent(c)
	}
	return filepath.Join(names...), nil
}

// windowsReserved lists the names Windows treats as devices whatever the
// extension, so "nul.txt" is the null device as well.
var windowsReserved = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true,
	"com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true,
	"lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// safeComponent turns one path component into a file name every platform
// can store. Windows forbids <>:"|?* in names, silently drops trailing
// dots and spaces (so "a." and "a " would be the same file), and treats
// CON, NUL and the like as devices. The rules are applied everywhere so
// the layout on disk does not depend on the OS.
func safeComponent(c string) string {
	var b strings.Builder
	for _, r := range c {
		if r < 0x20 || strings.ContainsRune(`<>:"|?*`, r) {
			b.WriteByte('_')
			continue
		}
		b.WriteRune(r)
	}
	name := strings.TrimRight(b.String(), ". ")
	if name == "" {
		return "_"
	}
	base := name
	if dot := strings.IndexByte(base, '.'); dot >= 0 {
		base = base[:dot]
	}
	if windowsReserved[strings.ToLower(base)] {
		name = "_" + name
	}
	return name
}

// NewFileIO creates the output directory structure and opens file handles.
func NewFileIO(torrent *TorrentFile, outPath string) (*FileIO, error) {
	base := outPath
	if torrent.IsMultiFile() {
		name, err := safeRelPath([]string{torrent.Name})
		if err != nil {
			return nil, fmt.Errorf("invalid torrent name: %w", err)
		}
		base = filepath.Join(outPath, name)
	}

	// Validate every path before anything is created on disk.
	paths := make([]string, len(torrent.Files))
	seen := make(map[string]bool, len(torrent.Files))
	for i, f := range torrent.Files {
		rel, err := safeRelPath(f.Path)
		if err != nil {
			return nil, fmt.Errorf("invalid path in torrent: %w", err)
		}
		if seen[rel] {
			return nil, fmt.Errorf("two files in the torrent both end up named %q", rel)
		}
		seen[rel] = true
		paths[i] = filepath.Join(base, rel)
	}

	if err := os.MkdirAll(base, 0o755); err != nil {
		return nil, err
	}
	io := &FileIO{
		baseDir: base,
		torrent: torrent,
		handles: map[string]*os.File{},
	}

	// Precompute piece offsets in the virtual concatenation of all files.
	var offset int64
	for i := 0; i < torrent.NumPieces(); i++ {
		io.offsets = append(io.offsets, offset)
		offset += int64(torrent.PieceSize(i))
	}

	// Truncate files to their final size so pieces can be written anywhere.
	for i, f := range torrent.Files {
		path := paths[i]
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			io.Close()
			return nil, err
		}
		handle, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			io.Close()
			return nil, err
		}
		if err := handle.Truncate(int64(f.Length)); err != nil {
			handle.Close()
			io.Close()
			return nil, err
		}
		io.handles[fileKey(f.Path)] = handle
	}
	return io, nil
}

// WritePiece stores a downloaded piece at the right offsets across files.
func (io *FileIO) WritePiece(index int, data []byte) error {
	if index < 0 || index >= len(io.offsets) {
		return fmt.Errorf("piece index %d out of range", index)
	}
	// Position of this piece in the virtual byte stream.
	var streamPos int64
	for _, f := range io.torrent.Files {
		fileLen := int64(f.Length)
		pieceStart := io.offsets[index]
		pieceEnd := pieceStart + int64(len(data))
		// Skip files entirely before this piece.
		if streamPos+fileLen <= pieceStart {
			streamPos += fileLen
			continue
		}
		// Files after this piece are irrelevant (files are ordered).
		if streamPos >= pieceEnd {
			break
		}
		// Overlap of [pieceStart, pieceEnd) with this file.
		overlapStart := max64(pieceStart, streamPos)
		overlapEnd := min64(pieceEnd, streamPos+fileLen)
		if overlapEnd > overlapStart {
			key := fileKey(f.Path)
			handle, ok := io.handles[key]
			if !ok {
				return fmt.Errorf("no handle for file %q", key)
			}
			fileOffset := overlapStart - streamPos
			dataOffset := overlapStart - pieceStart
			if _, err := handle.WriteAt(data[dataOffset:dataOffset+(overlapEnd-overlapStart)], fileOffset); err != nil {
				return err
			}
		}
		streamPos += fileLen
	}
	return nil
}

// Close flushes and closes all file handles.
func (io *FileIO) Close() error {
	var firstErr error
	for _, h := range io.handles {
		if err := h.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
