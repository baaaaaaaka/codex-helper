package codexhistory

import (
	"bytes"
	"context"
	"os"
	"strings"
	"time"
)

// SessionPreviewFilterVersion is shared with the TUI's in-memory cache metadata
// so a preview policy change invalidates both cache layers together.
const SessionPreviewFilterVersion = "user-status-answer-v5"
const sessionPreviewFilterVersion = SessionPreviewFilterVersion

// "off" is retained for diagnostics. Every other value, including the former
// "json" rollback value, selects SQLite so JSON cache writes cannot reappear.
const envSessionPreviewCacheBackend = "CODEX_HELPER_PREVIEW_CACHE_BACKEND"

const (
	sessionPreviewBackendSQLite = "sqlite"
	sessionPreviewBackendOff    = "off"
)

type persistentSessionPreviewFallbackMessage struct {
	Key        string
	Timestamp  time.Time
	SourceKind string
}

func readSessionPreviewMessagesCached(filePath string) ([]Message, error) {
	messages, _, err := readSessionPreviewCacheValue(context.Background(), filePath, true)
	return messages, err
}

func readSessionPreviewCacheValue(ctx context.Context, filePath string, wantMessages bool) ([]Message, string, error) {
	if sessionPreviewCacheBackend() == sessionPreviewBackendOff {
		return readSessionPreviewUncached(ctx, filePath)
	}
	messages, text, err := readSessionPreviewCacheValueSQLiteContext(ctx, filePath, wantMessages)
	if err == nil || isContextError(err) {
		return messages, text, err
	}
	// Cache state is disposable acceleration. Open, lock, permission, and
	// corruption failures must never hide the source session.
	return readSessionPreviewUncached(ctx, filePath)
}

func sessionPreviewCacheBackend() string {
	if strings.EqualFold(strings.TrimSpace(os.Getenv(envSessionPreviewCacheBackend)), sessionPreviewBackendOff) {
		return sessionPreviewBackendOff
	}
	return sessionPreviewBackendSQLite
}

func sessionPreviewCompleteOffset(path string, info os.FileInfo) (int64, bool) {
	if info == nil {
		return 0, false
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	return sessionPreviewCompleteOffsetFrom(f, info)
}

func sessionPreviewCompleteOffsetFrom(f *os.File, info os.FileInfo) (int64, bool) {
	return sessionPreviewCompleteOffsetContext(context.Background(), f, info)
}

func sessionPreviewCompleteOffsetContext(ctx context.Context, f *os.File, info os.FileInfo) (int64, bool) {
	if info == nil || ctx.Err() != nil {
		return 0, false
	}
	size := info.Size()
	if size <= 0 {
		return 0, true
	}
	var last [1]byte
	n, err := f.ReadAt(last[:], size-1)
	if err != nil && n <= 0 {
		return 0, false
	}
	if n == 1 && last[0] == '\n' {
		return size, true
	}

	const chunkSize int64 = 64 * 1024
	end := size
	for end > 0 {
		if ctx.Err() != nil {
			return 0, false
		}
		start := end - chunkSize
		if start < 0 {
			start = 0
		}
		buf := make([]byte, end-start)
		n, err := f.ReadAt(buf, start)
		if err != nil && n <= 0 {
			return 0, false
		}
		if idx := bytes.LastIndexByte(buf[:n], '\n'); idx >= 0 {
			return start + int64(idx) + 1, true
		}
		end = start
	}
	return 0, true
}

func readSessionPreviewUncached(ctx context.Context, filePath string) ([]Message, string, error) {
	messages, err := readSessionMessagesContext(ctx, filePath, 0, projectPreviewMessage)
	if err != nil {
		return nil, "", err
	}
	return messages, FormatPreviewMessages(messages, 0), nil
}

func appendPreviewText(base string, tail string) string {
	base = strings.TrimSpace(base)
	tail = strings.TrimSpace(tail)
	if base == "" {
		return tail
	}
	if tail == "" {
		return base
	}
	return base + "\n\n" + tail
}
