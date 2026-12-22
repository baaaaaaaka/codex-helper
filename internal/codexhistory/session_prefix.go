package codexhistory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
)

func matchingAppendSource(current, previous fileCacheKey) bool {
	if current.Mode != previous.Mode || current.Size < previous.Size {
		return false
	}
	if current.Size == previous.Size && !matchesFileCacheKey(current, previous) {
		return false
	}
	if previous.HasFileID && current.HasFileID {
		return previous.DevKind == current.DevKind && previous.Dev == current.Dev && previous.Ino == current.Ino
	}
	return previous.HasCtime && current.HasCtime && previous.CtimeUnixNano == current.CtimeUnixNano
}

func sessionAppendDigest(ctx context.Context, path string, current, previous fileCacheKey, offset, end int64, digest string, size int64) (string, bool) {
	f, err := os.Open(path)
	if err != nil {
		return "", false
	}
	defer f.Close()
	return sessionAppendDigestFrom(ctx, f, current, previous, offset, end, digest, size)
}

func sessionAppendDigestFrom(ctx context.Context, f *os.File, current, previous fileCacheKey, offset, end int64, digest string, size int64) (string, bool) {
	// Older rows record a sparse digest size. Their exact hits stay valid, but
	// they cannot prove the entire committed prefix until the next replacement.
	if offset < 0 || offset > end || size != offset || !matchingAppendSource(current, previous) {
		return "", false
	}
	before, after, err := sessionPrefixDigests(ctx, f, offset, end)
	return after, err == nil && before == digest
}

func sessionPrefixDigest(ctx context.Context, path string, end int64) (string, error) {
	if end == 0 {
		return "", ctx.Err()
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	_, digest, err := sessionPrefixDigests(ctx, f, 0, end)
	return digest, err
}

// Verify the old prefix and produce the new digest in one streaming pass. A
// file can be edited in place before growing, so size and inode are insufficient.
func sessionPrefixDigests(ctx context.Context, f *os.File, offset, end int64) (string, string, error) {
	h := sha256.New()
	r := io.NewSectionReader(f, 0, end)
	buf := make([]byte, min(end, 128*1024))
	appendTo := func(start, stop int64) (string, error) {
		for remaining := stop - start; remaining > 0; {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			n, err := io.ReadFull(r, buf[:min(remaining, int64(len(buf)))])
			if err != nil {
				return "", err
			}
			_, _ = h.Write(buf[:n])
			remaining -= int64(n)
		}
		if stop == 0 {
			return "", ctx.Err()
		}
		return hex.EncodeToString(h.Sum(nil)), ctx.Err()
	}
	prefix, err := appendTo(0, offset)
	if err != nil {
		return "", "", err
	}
	if offset == end {
		return prefix, prefix, nil
	}
	whole, err := appendTo(offset, end)
	return prefix, whole, err
}
