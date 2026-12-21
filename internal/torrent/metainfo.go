package torrent

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
)

// Metainfo builds the bytes of a .torrent file for an info dict that was
// fetched over the wire from a magnet link. The dict is embedded exactly
// as received (re-encoding it could change the info hash), and the
// trackers keep their order, one tier each.
func Metainfo(infoRaw []byte, trackers []string) []byte {
	var unique []string
	seen := map[string]bool{}
	for _, tr := range trackers {
		if tr != "" && !seen[tr] {
			seen[tr] = true
			unique = append(unique, tr)
		}
	}

	var buf bytes.Buffer
	buf.WriteByte('d')
	if len(unique) > 0 {
		buf.WriteString("8:announce")
		writeBencodeString(&buf, unique[0])
		buf.WriteString("13:announce-listl")
		for _, tr := range unique {
			buf.WriteByte('l')
			writeBencodeString(&buf, tr)
			buf.WriteByte('e')
		}
		buf.WriteByte('e')
	}
	buf.WriteString("4:info")
	buf.Write(infoRaw)
	buf.WriteByte('e')
	return buf.Bytes()
}

// SaveMetainfo writes dir/<name>.torrent for an info dict fetched over
// the wire and returns the file's path. A file that is already there is
// never replaced; saved is then false.
func SaveMetainfo(dir, name string, infoRaw []byte, trackers []string) (path string, saved bool, err error) {
	fileName, err := safeRelPath([]string{name + ".torrent"})
	if err != nil {
		fileName = "torrent.torrent" // the name is unusable as a file name
	}
	path = filepath.Join(dir, fileName)
	_, statErr := os.Stat(path)
	if statErr == nil {
		return path, false, nil // already there: leave it alone
	}
	if !os.IsNotExist(statErr) {
		return path, false, statErr
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return path, false, err
	}
	if err := os.WriteFile(path, Metainfo(infoRaw, trackers), 0o644); err != nil {
		return path, false, err
	}
	return path, true, nil
}

func writeBencodeString(buf *bytes.Buffer, s string) {
	buf.WriteString(strconv.Itoa(len(s)))
	buf.WriteByte(':')
	buf.WriteString(s)
}
