package transcript

import (
	"bytes"
	"fmt"
	"io"
	"os"
)

// CompletePrefix locates and counts the complete records at the given file
// snapshot. It uses a fixed buffer and does not decode or copy record bodies.
func CompletePrefix(path string, snapshot FileInfo) (offset, lines int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	before, err := StatOpen(f)
	if err != nil {
		return 0, 0, err
	}
	if before.Inode != snapshot.Inode || before.Device != snapshot.Device || before.Size < snapshot.Size {
		return 0, 0, fmt.Errorf("rollout changed before reading its prefix: %s", path)
	}
	r := io.NewSectionReader(f, 0, snapshot.Size)
	var chunk [128 << 10]byte
	var pos int64
	for pos < snapshot.Size {
		n, err := r.Read(chunk[:])
		if n > 0 {
			part := chunk[:n]
			if last := bytes.LastIndexByte(part, '\n'); last >= 0 {
				lines += int64(bytes.Count(part, []byte{'\n'}))
				offset = pos + int64(last) + 1
			}
			pos += int64(n)
		}
		if err != nil && (err != io.EOF || pos < snapshot.Size) {
			return 0, 0, err
		}
	}
	return offset, lines, nil
}
