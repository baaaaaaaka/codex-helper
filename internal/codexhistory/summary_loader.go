package codexhistory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// ProjectSummaryLoader retains one window's last complete scan. Its published
// projects are immutable. A caller may cancel a scan without replacing them.
type ProjectSummaryLoader struct {
	codexDir     string
	watchChanges bool
	mu           sync.Mutex
	files        map[string]sessionSummaryRecord
	sources      [2]fileCacheKey
	history      historyIndex
	names        threadNameIndex
	projects     []Project
	watch        *summaryWatch
	watched      time.Time
	scanned      time.Time
}

type sessionSummaryRecord struct {
	stamp fileCacheKey
	meta  sessionFileMeta
}

func NewProjectSummaryLoader(codexDir string, watchChanges bool) *ProjectSummaryLoader {
	return &ProjectSummaryLoader{codexDir: codexDir, watchChanges: watchChanges}
}

// Load reports whether it replaced the previous complete snapshot. Recent
// results are a bounded initial subset and never replace the complete view.
func (l *ProjectSummaryLoader) Load(ctx context.Context, publishRecent func([]Project)) ([]Project, bool, error) {
	return l.load(ctx, publishRecent, false)
}

// Refresh can skip a scan while the local filesystem reports no changes. A
// periodic scan also checks sources that could change outside the watch tree.
func (l *ProjectSummaryLoader) Refresh(ctx context.Context) ([]Project, bool, error) {
	return l.load(ctx, nil, true)
}

func (l *ProjectSummaryLoader) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.watch != nil {
		l.watch.close()
		l.watch = nil
	}
}

func (l *ProjectSummaryLoader) load(ctx context.Context, publishRecent func([]Project), automatic bool) ([]Project, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	root, err := ResolveCodexDir(l.codexDir)
	if err != nil {
		return nil, false, err
	}
	const reconcileInterval = time.Minute
	full := !automatic || time.Since(l.scanned) >= reconcileInterval || l.watch == nil
	var notified map[string]struct{}
	if l.watch != nil {
		var rebuild bool
		notified, rebuild = l.watch.poll()
		if rebuild {
			l.watch.close()
			l.watch = nil
			l.watched = time.Time{}
			full = true
		}
	}

	if !full && len(notified) == 0 {
		return l.projects, false, nil
	}
	// Reconcile again if an error occurs after draining notifications.
	lastScan := l.scanned
	l.scanned = time.Time{}
	dir := filepath.Join(root, "sessions")
	if !isDir(dir) {
		return nil, false, fmt.Errorf("%w: %s", ErrSessionsDirNotFound, dir)
	}
	historyPath := filepath.Join(root, "history.jsonl")
	var sources [2]fileCacheKey
	for i, path := range [...]string{historyPath, filepath.Join(root, threadNameIndexFile)} {
		info, err := os.Stat(path)
		switch {
		case err == nil:
			sources[i] = summaryFileStamp(path, info)
		case !errors.Is(err, os.ErrNotExist):
			return nil, false, err
		}
	}

	reader := sessionSummaryReader{devices: make(map[uint64]fileCacheKey)}
	previous := l.files
	if previous == nil && publishRecent != nil {
		reader.catalog, _ = currentCatalogSQLiteStore(historyPath)
		previous = reader.loadRecent(ctx, dir, publishRecent)
	}
	if l.watchChanges && l.watch == nil && time.Since(l.watched) >= reconcileInterval {
		l.watch = watchSummaryChanges(ctx, root)
		l.watched = time.Now()
	}
	history, names := l.history, l.names
	if l.files == nil || sources[0] != l.sources[0] {
		history, err = loadHistoryIndexContext(ctx, root)
		if err != nil {
			return nil, false, err
		}
	}
	if l.files == nil || sources[1] != l.sources[1] {
		names, err = loadThreadNameIndexContext(ctx, root)
		if err != nil {
			return nil, false, err
		}
	}

	var paths []string
	var files map[string]sessionSummaryRecord
	if full {
		paths, err = collectSessionFilesContext(ctx, dir)
		if err != nil {
			return nil, false, err
		}
		files = make(map[string]sessionSummaryRecord, len(paths))
		lastScan = time.Now()
	} else {
		for path := range notified {
			if filepath.Dir(path) != root {
				paths = append(paths, path)
			}
		}
	}
	pending := make([]pendingSessionSummary, 0)
	var removed []string
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if parseSessionIDFromFilename(filepath.Base(path)) == "" {
			continue
		}
		info, err := os.Stat(path)
		record, known := previous[path]
		switch {
		case errors.Is(err, os.ErrNotExist) || (err == nil && !info.Mode().IsRegular()):
			if known {
				removed = append(removed, path)
			}
		case err != nil:
			return nil, false, err
		case known && record.stamp == summaryFileStamp(path, info):
			if full {
				files[path] = record
			}
		default:
			pending = append(pending, pendingSessionSummary{path, info})
		}
	}
	if l.files != nil && len(pending) == 0 && len(removed) == 0 && (!full || len(files) == len(l.files)) && sources == l.sources {
		l.scanned = lastScan
		return l.projects, false, nil
	}
	if !full {
		files = maps.Clone(previous)
		for _, path := range removed {
			delete(files, path)
		}
	}
	if len(pending) > 0 && reader.catalog == nil {
		reader.catalog, _ = currentCatalogSQLiteStore(historyPath)
	}
	var firstErr error
	const summaryBatchSize = 256
	for offset := 0; offset < len(pending); offset += summaryBatchSize {
		batch := pending[offset:min(offset+summaryBatchSize, len(pending))]
		if err := reader.loadSummaryBatch(ctx, batch, files, nil); err != nil {
			if isContextError(err) {
				return nil, false, err
			}
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if firstErr != nil && l.files != nil {
		return l.projects, false, firstErr
	}
	projects, err := projectsFromSummaryRecords(ctx, files, history, names, false)
	if err != nil {
		return nil, false, err
	}
	if firstErr != nil {
		return projects, true, firstErr
	}
	l.projects, l.files, l.sources = projects, files, sources
	l.history, l.names, l.scanned = history, names, lastScan
	return projects, true, nil
}

type pendingSessionSummary struct {
	path string
	info os.FileInfo
}

func projectsFromSummaryRecords(ctx context.Context, files map[string]sessionSummaryRecord, history historyIndex, names threadNameIndex, mainOnly bool) ([]Project, error) {
	paths := make([]string, 0, len(files))
	for path := range files {
		paths = append(paths, path)
	}
	// Keep the same tie order as the full directory walk.
	slices.SortFunc(paths, compareSummaryPaths)
	return discoverProjectsFromFiles(ctx, paths, func(_ context.Context, path string) (sessionFileMeta, error) {
		return files[path].meta, nil
	}, history, names, mainOnly)
}

func compareSummaryPaths(a, b string) int {
	// WalkDir orders sibling names before descending into each directory.
	for a != b {
		nameA, restA, _ := strings.Cut(a, string(filepath.Separator))
		nameB, restB, _ := strings.Cut(b, string(filepath.Separator))
		if order := cmp.Compare(nameA, nameB); order != 0 {
			return order
		}
		a, b = restA, restB
	}
	return 0
}

func (r *sessionSummaryReader) loadSummaryBatch(ctx context.Context, pending []pendingSessionSummary, files map[string]sessionSummaryRecord, publish func()) error {
	store := r.catalog
	batchCtx, batch := withCatalogSessionMetaBatch(ctx)
	if store != nil {
		paths := make([]string, 0, len(pending))
		for _, item := range pending {
			paths = append(paths, item.path)
		}
		batchCtx = store.prefetchSessionMeta(batchCtx, paths)
		if batchCtx.Value(catalogMetadataKey{}) == nil {
			r.catalog = nil
		}
	}
	var firstErr error
	for _, item := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		stamp := summaryFileStamp(item.path, item.info)
		meta, err := r.readInfo(batchCtx, item.path, item.info, stamp)
		if errors.Is(err, errSessionSummaryChanged) {
			if info, statErr := os.Stat(item.path); statErr == nil && info.Mode().IsRegular() {
				stamp = summaryFileStamp(item.path, info)
				meta, err = r.readInfo(batchCtx, item.path, info, stamp)
			} else if statErr != nil {
				err = statErr
			}
		}
		switch {
		case err == nil:
			files[item.path] = sessionSummaryRecord{stamp, meta}
		case errors.Is(err, os.ErrNotExist):
			delete(files, item.path)
		case isContextError(err):
			return err
		case firstErr == nil:
			firstErr = fmt.Errorf("read session %s: %w", item.path, err)
		}
	}
	if publish != nil {
		publish()
	}
	if store != nil && len(batch.updates) != 0 {
		if err := store.writeSessionMetaBatch(ctx, batch.updates, nil); isContextError(err) {
			return err
		}
	}
	return firstErr
}

func (r *sessionSummaryReader) loadRecent(ctx context.Context, dir string, publish func([]Project)) map[string]sessionSummaryRecord {
	files := make(map[string]sessionSummaryRecord)
	read := func(paths []string) bool {
		pending := make([]pendingSessionSummary, 0, len(paths))
		for _, path := range paths {
			if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
				pending = append(pending, pendingSessionSummary{path, info})
			}
		}
		published := false
		_ = r.loadSummaryBatch(ctx, pending, files, func() {
			// These records already have the fields needed for the same
			// visibility checks as the full list. Defer other candidates.
			ready := make(map[string]sessionSummaryRecord, len(files))
			for path, record := range files {
				if strings.TrimSpace(record.meta.FirstPrompt) != "" && strings.TrimSpace(record.meta.ProjectPath) != "" {
					ready[path] = record
				}
			}
			recent, err := projectsFromSummaryRecords(ctx, ready, historyIndex{}, threadNameIndex{}, true)
			if err == nil && len(recent) != 0 {
				published = true
				publish(recent)
			}
		})
		return published
	}
	if r.catalog == nil || !read(r.catalog.recentSummaryPaths(ctx, dir)) {
		if len(files) == 0 && ctx.Err() == nil {
			read(recentSessionFiles(ctx, sampleRecentSessionFiles(ctx, dir)))
		}
	}
	return files
}

func (store *catalogSQLiteStore) recentSummaryPaths(ctx context.Context, dir string) []string {
	// Leave ambiguous IDs to the complete pass, even when the duplicate is
	// older than the candidate window.
	rows, err := store.db.QueryContext(ctx, `SELECT candidate.path FROM (
		SELECT path,session_id FROM session_meta WHERE is_subagent=0
		ORDER BY source_mtime_ns DESC,path LIMIT ?
	) AS candidate WHERE candidate.session_id <> '' AND (
		SELECT count(*) FROM session_meta WHERE session_id=candidate.session_id
	)=1`, recentSessionFileLimit)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil
		}
		if rel, err := filepath.Rel(dir, path); err == nil && filepath.IsLocal(rel) {
			paths = append(paths, path)
		}
	}
	if rows.Err() != nil {
		return nil
	}
	return paths
}

// Sample a few directories on an empty cache, including the newest paths in
// the normal year/month/day layout. Full discovery handles every layout.
func sampleRecentSessionFiles(ctx context.Context, root string) []string {
	const directoryLimit, entryLimit = 12, 256
	dirs := []string{root}
	var paths []string
	for scanned := 0; len(dirs) != 0 && scanned < directoryLimit && len(paths) < entryLimit; scanned++ {
		if ctx.Err() != nil {
			break
		}
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]
		f, err := os.Open(dir)
		if err != nil {
			continue
		}
		entries, err := f.ReadDir(entryLimit)
		_ = f.Close()
		if err != nil && !errors.Is(err, io.EOF) {
			continue
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, entry := range entries {
			path := filepath.Join(dir, entry.Name())
			if entry.IsDir() {
				dirs = append(dirs, path)
			} else if strings.HasSuffix(entry.Name(), ".jsonl") {
				paths = append(paths, path)
			}
		}
	}
	return paths
}
