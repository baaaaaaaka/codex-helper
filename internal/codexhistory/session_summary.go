package codexhistory

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"runtime"
)

const sessionSummaryMaxBytes int64 = 128 * 1024

var errSessionSummaryChanged = errors.New("session changed while reading summary")

type sessionSummaryReader struct {
	catalog *catalogSQLiteStore
	devices map[uint64]fileCacheKey
}

func summaryFileStamp(path string, info os.FileInfo) fileCacheKey {
	if runtime.GOOS == "windows" {
		return newFileCacheKey(path, info)
	}
	return nativeFileCacheKey(info)
}

// Linux identifies each Btrfs subvolume with a distinct native device number.
// This map is local to one scan; persisted keys use the filesystem identity.
func (r *sessionSummaryReader) persistentKey(path string, info os.FileInfo, stamp fileCacheKey) fileCacheKey {
	if runtime.GOOS != "linux" || r.devices == nil || !stamp.HasFileID {
		if runtime.GOOS == "windows" {
			return stamp
		}
		return newFileCacheKey(path, info)
	}
	device, ok := r.devices[stamp.Dev]
	if !ok {
		device = stamp
		platformFileCacheKey(path, info, &device)
		// Make sure a concurrent rename did not resolve statfs against a
		// different file before reusing this identity for other paths.
		current, err := os.Stat(path)
		if err != nil || summaryFileStamp(path, current) != stamp {
			return stamp
		}
		r.devices[stamp.Dev] = device
	}
	stamp.Dev, stamp.DevKind = device.Dev, device.DevKind
	return stamp
}

func readSessionFileSummaryCachedContext(ctx context.Context, path string) (sessionFileMeta, error) {
	store, _ := currentCatalogSQLiteStore(path)
	return (&sessionSummaryReader{catalog: store}).read(ctx, path)
}

func (r *sessionSummaryReader) read(ctx context.Context, path string) (sessionFileMeta, error) {
	if err := ctx.Err(); err != nil {
		return sessionFileMeta{}, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return sessionFileMeta{}, err
	}
	return r.readInfo(ctx, path, info, summaryFileStamp(path, info))
}

func (r *sessionSummaryReader) readInfo(ctx context.Context, path string, info os.FileInfo, stamp fileCacheKey) (sessionFileMeta, error) {
	if err := ctx.Err(); err != nil {
		return sessionFileMeta{}, err
	}
	key := r.persistentKey(path, info, stamp)
	if r.catalog != nil {
		cached, found, err := loadCatalogMetadata(ctx, r.catalog, path)
		if isContextError(err) {
			return sessionFileMeta{}, err
		}
		if err != nil {
			// A catalog failure affects this pass, not just one session. Avoid
			// paying the SQLite busy timeout for every remaining file.
			r.catalog = nil
		} else if found && (cached.parsedOffset == info.Size() || cached.isSummary) && matchesFileCacheKey(key, cached.fileKey) {
			meta := cached.meta
			meta.ModifiedAt = info.ModTime()
			return meta, nil
		}
	}
	f, err := openSessionMetaFile(path)
	if err != nil {
		return sessionFileMeta{}, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return sessionFileMeta{}, err
	}
	if !os.SameFile(info, opened) {
		return sessionFileMeta{}, errSessionSummaryChanged
	}
	meta, covered, err := readSessionSummary(ctx, f, info.Size())
	if err != nil {
		return meta, err
	}
	current, err := os.Stat(path)
	if err != nil {
		return sessionFileMeta{}, err
	}
	if !os.SameFile(opened, current) || summaryFileStamp(path, current) != stamp {
		return sessionFileMeta{}, errSessionSummaryChanged
	}
	// A directory only needs recency, not the timestamp of every event.
	meta.ModifiedAt = info.ModTime()
	cached := catalogSessionMetaEntry{path: path, fileKey: key, parsedOffset: covered, isSummary: true, meta: meta}
	if !stageCatalogSessionMeta(ctx, cached) {
		if err := writeCatalogSessionMeta(ctx, cached); isContextError(err) {
			return meta, err
		}
	}
	return meta, nil
}

func readSessionSummary(ctx context.Context, source io.Reader, size int64) (sessionFileMeta, int64, error) {
	var meta sessionFileMeta
	reader := bufio.NewReaderSize(io.LimitReader(source, min(size, sessionSummaryMaxBytes)), 4096)
	var consumed int64
	for {
		if err := ctx.Err(); err != nil {
			return meta, consumed, err
		}
		line, err := reader.ReadBytes('\n')
		consumed += int64(len(line))
		if err != nil && err != io.EOF {
			return meta, consumed, err
		}
		// Never decode a JSON record cut by the byte budget. A complete final
		// record without a newline is still supported for small sessions.
		if bytes.HasSuffix(line, []byte{'\n'}) || consumed == size {
			if line = bytes.TrimSpace(line); len(line) > 0 {
				processMetaLine(line, &meta)
			}
		}
		if err == io.EOF || meta.FirstPrompt != "" {
			break
		}
	}
	if consumed < size {
		meta.MessageCount = -1 // unknown, rather than an exact zero or partial count
	}
	return meta, consumed, ctx.Err()
}
