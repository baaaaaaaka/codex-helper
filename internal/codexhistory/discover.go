package codexhistory

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var ErrSessionsDirNotFound = errors.New("Codex sessions dir not found")

func DiscoverProjects(codexDir string) ([]Project, error) {
	return DiscoverProjectsContext(context.Background(), codexDir)
}

func DiscoverProjectsContext(ctx context.Context, codexDir string) (projects []Project, retErr error) {
	return discoverProjectsContext(ctx, codexDir, readSessionFileMetaCachedContext)
}

// DiscoverProjectSummariesContext builds the browser's directory without
// requiring complete transcripts or a usable persistent session catalog.
// MessageCount is -1 when only part of a transcript was examined.
func DiscoverProjectSummariesContext(ctx context.Context, codexDir string) ([]Project, error) {
	return DiscoverProjectSummariesWithRecent(ctx, codexDir, nil)
}

// DiscoverProjectSummariesWithRecent may publish one recent snapshot during a
// catalog load. Its return value is the same complete directory as
// DiscoverProjectSummariesContext. The loader never mutates a published snapshot.
func DiscoverProjectSummariesWithRecent(ctx context.Context, codexDir string, publishRecent func([]Project)) ([]Project, error) {
	projects, _, err := NewProjectSummaryLoader(codexDir, false).Load(ctx, publishRecent)
	return projects, err
}

const recentSessionFileLimit = 64

func discoverProjectsContext(ctx context.Context, codexDir string, readMeta func(context.Context, string) (sessionFileMeta, error)) (projects []Project, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := ResolveCodexDir(codexDir)
	if err != nil {
		return nil, err
	}
	sessionsDir := filepath.Join(root, "sessions")
	if !isDir(sessionsDir) {
		return nil, fmt.Errorf("%w: %s", ErrSessionsDirNotFound, sessionsDir)
	}

	ctx, sessionMetaBatch := withCatalogSessionMetaBatch(ctx)
	defer func() {
		if errors.Is(retErr, context.Canceled) || errors.Is(retErr, context.DeadlineExceeded) {
			return
		}
		if err := flushCatalogSessionMetaBatch(ctx, sessionMetaBatch); err != nil {
			if retErr == nil {
				retErr = err
			}
		}
	}()

	historyIdx, err := loadHistoryIndexContext(ctx, root)
	if err != nil {
		return nil, err
	}

	files, err := collectSessionFilesContext(ctx, sessionsDir)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("walk sessions dir: %w", err)
	}
	if len(files) == 0 {
		return nil, nil
	}
	threadNames, err := loadThreadNameIndexContext(ctx, root)
	if err != nil {
		return nil, err
	}

	ctx = prefetchCatalogMetadata(ctx, root, files)

	return discoverProjectsFromFiles(ctx, files, readMeta, historyIdx, threadNames, false)
}

func recentSessionFiles(ctx context.Context, files []string) []string {
	type candidate struct {
		path string
		id   string
		time time.Time
	}
	candidates := make([]candidate, 0, len(files))
	counts := make(map[string]int, len(files))
	for _, path := range files {
		if ctx.Err() != nil {
			return nil
		}
		id := parseSessionIDFromFilename(filepath.Base(path))
		if id == "" {
			continue
		}
		counts[id]++
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
			candidates = append(candidates, candidate{path: path, id: id, time: info.ModTime()})
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].time.After(candidates[j].time) })
	paths := make([]string, 0, recentSessionFileLimit)
	for _, item := range candidates[:min(len(candidates), recentSessionFileLimit)] {
		if counts[item.id] == 1 {
			paths = append(paths, item.path)
		}
	}
	return paths
}

func discoverProjectsFromFiles(ctx context.Context, files []string, readMeta func(context.Context, string) (sessionFileMeta, error), historyIdx historyIndex, threadNames threadNameIndex, mainOnly bool) ([]Project, error) {
	var firstErr error
	sessionIndex := make(map[string]int, len(files))
	sessions := make([]Session, 0, len(files))
	var pendingSubagents []SubagentSession

	for _, filePath := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := filepath.Base(filePath)
		sessionID := parseSessionIDFromFilename(name)
		if sessionID == "" {
			continue
		}

		meta, err := readMeta(ctx, filePath)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("read session %s: %w", filePath, err)
			}
			continue
		}

		if meta.SessionID == "" {
			meta.SessionID = sessionID
		}

		// Enrich from history.jsonl
		if info, ok := historyIdx.lookup(sessionID); ok {
			if meta.FirstPrompt == "" && info.FirstPrompt != "" {
				meta.FirstPrompt = info.FirstPrompt
			}
			if meta.CreatedAt.IsZero() && !info.FirstPromptTime.IsZero() {
				meta.CreatedAt = info.FirstPromptTime
			}
			if meta.ModifiedAt.IsZero() && !info.FirstPromptTime.IsZero() {
				meta.ModifiedAt = info.FirstPromptTime
			}
		}

		// Fallback timestamps from filename
		if meta.CreatedAt.IsZero() {
			if ts := parseTimestampFromFilename(name); !ts.IsZero() {
				meta.CreatedAt = ts
			}
		}
		if meta.ModifiedAt.IsZero() {
			meta.ModifiedAt = meta.CreatedAt
		}

		// Separate subagents from main sessions.
		if meta.IsSubagent {
			if mainOnly {
				continue
			}
			sub := SubagentSession{
				AgentID:         meta.SubagentType,
				ParentSessionID: meta.ParentThreadID,
				SessionID:       sessionID,
				ThreadName:      threadNames.lookup(sessionID),
				FirstPrompt:     meta.FirstPrompt,
				MessageCount:    meta.MessageCount,
				CreatedAt:       meta.CreatedAt,
				ModifiedAt:      meta.ModifiedAt,
				FilePath:        filePath,
			}
			pendingSubagents = append(pendingSubagents, sub)
			continue
		}

		sess := Session{
			SessionID:       sessionID,
			ParentSessionID: meta.ParentThreadID,
			ThreadName:      threadNames.lookup(sessionID),
			FirstPrompt:     meta.FirstPrompt,
			MessageCount:    meta.MessageCount,
			CreatedAt:       meta.CreatedAt,
			ModifiedAt:      meta.ModifiedAt,
			ProjectPath:     strings.TrimSpace(meta.ProjectPath),
			FilePath:        filePath,
		}

		// Deduplicate by session ID, keep the more recent
		if existingIdx, ok := sessionIndex[sessionID]; ok {
			if sess.ModifiedAt.After(sessions[existingIdx].ModifiedAt) {
				sessions[existingIdx] = mergeSessionMetadata(sessions[existingIdx], sess)
			}
			continue
		}
		sessionIndex[sessionID] = len(sessions)
		sessions = append(sessions, sess)
	}

	// Associate subagents with parent sessions; orphans become top-level.
	sessions = attachSubagents(sessions, sessionIndex, pendingSubagents)

	sessions = filterEmptySessions(sessions)

	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].ModifiedAt.After(sessions[j].ModifiedAt)
	})

	projects := groupByProject(sessions)

	sort.Slice(projects, func(i, j int) bool {
		return strings.ToLower(projects[i].Path) < strings.ToLower(projects[j].Path)
	})

	if firstErr != nil {
		return projects, firstErr
	}
	return projects, nil
}

// attachSubagents associates pending subagents with their parent sessions.
// Subagents with a ParentSessionID that matches a known session are attached
// to that session's Subagents slice. Orphan subagents (no parent or parent
// not found) are promoted to top-level sessions so they are not lost.
// Each parent's Subagents are sorted by ModifiedAt descending.
func attachSubagents(sessions []Session, sessionIndex map[string]int, pending []SubagentSession) []Session {
	if len(pending) == 0 {
		return sessions
	}

	// Build lookup by session ID for parent matching.
	sessionByID := make(map[string]int, len(sessions))
	for i, sess := range sessions {
		if sess.SessionID != "" {
			sessionByID[sess.SessionID] = i
		}
	}

	var orphans []SubagentSession
	for _, sub := range pending {
		if sub.ParentSessionID != "" {
			if idx, ok := sessionByID[sub.ParentSessionID]; ok {
				sessions[idx].Subagents = append(sessions[idx].Subagents, sub)
				continue
			}
		}
		orphans = append(orphans, sub)
	}

	// Sort each parent's subagents by ModifiedAt descending.
	for i := range sessions {
		if len(sessions[i].Subagents) > 1 {
			subs := sessions[i].Subagents
			sort.Slice(subs, func(a, b int) bool {
				return subs[a].ModifiedAt.After(subs[b].ModifiedAt)
			})
		}
	}

	// Promote orphan subagents to top-level sessions.
	for _, orphan := range orphans {
		summary := fmt.Sprintf("[%s subagent]", orphan.AgentID)
		if orphan.AgentID == "" {
			summary = "[subagent]"
		}
		sess := Session{
			SessionID:       orphan.SessionID,
			ThreadName:      orphan.ThreadName,
			Summary:         summary,
			FirstPrompt:     orphan.FirstPrompt,
			MessageCount:    orphan.MessageCount,
			CreatedAt:       orphan.CreatedAt,
			ModifiedAt:      orphan.ModifiedAt,
			FilePath:        orphan.FilePath,
			ParentSessionID: orphan.ParentSessionID,
			AgentID:         orphan.AgentID,
		}
		sessionIndex[orphan.SessionID] = len(sessions)
		sessions = append(sessions, sess)
	}

	return sessions
}

func groupByProject(sessions []Session) []Project {
	counts := map[string]int{}
	var keys []string
	keyFor := func(sess Session) string {
		key := strings.TrimSpace(sess.ProjectPath)
		if key == "" {
			return "(unknown)"
		}
		return key
	}
	for _, sess := range sessions {
		key := keyFor(sess)
		if counts[key] == 0 {
			keys = append(keys, key)
		}
		counts[key]++
	}
	groups := make(map[string][]Session, len(counts))
	for key, count := range counts {
		groups[key] = make([]Session, 0, count)
	}
	for _, sess := range sessions {
		key := keyFor(sess)
		groups[key] = append(groups[key], sess)
	}
	projects := make([]Project, 0, len(groups))
	for _, key := range keys {
		sessionsForKey := groups[key]
		path := key
		if path == "(unknown)" {
			path = ""
		}
		projectKey := path
		if projectKey == "" {
			projectKey = "(unknown)"
		}
		projects = append(projects, Project{
			Key:      projectKey,
			Path:     path,
			Sessions: sessionsForKey,
		})
	}
	return projects
}

func mergeSessionMetadata(base Session, other Session) Session {
	if base.ParentSessionID == "" && other.ParentSessionID != "" {
		base.ParentSessionID = other.ParentSessionID
	}
	if base.AgentID == "" && other.AgentID != "" {
		base.AgentID = other.AgentID
	}
	if base.ThreadName == "" && other.ThreadName != "" {
		base.ThreadName = other.ThreadName
	}
	if base.Summary == "" && other.Summary != "" {
		base.Summary = other.Summary
	}
	if base.FirstPrompt == "" && other.FirstPrompt != "" {
		base.FirstPrompt = other.FirstPrompt
	}
	if other.MessageCount > base.MessageCount {
		base.MessageCount = other.MessageCount
	}

	if base.CreatedAt.IsZero() {
		base.CreatedAt = other.CreatedAt
	} else if !other.CreatedAt.IsZero() && other.CreatedAt.Before(base.CreatedAt) {
		base.CreatedAt = other.CreatedAt
	}

	if base.ModifiedAt.IsZero() {
		base.ModifiedAt = other.ModifiedAt
	} else if !other.ModifiedAt.IsZero() && other.ModifiedAt.After(base.ModifiedAt) {
		base.ModifiedAt = other.ModifiedAt
	}

	basePath := strings.TrimSpace(base.FilePath)
	otherPath := strings.TrimSpace(other.FilePath)
	if !isFile(basePath) && isFile(otherPath) {
		base.FilePath = otherPath
	}

	baseProjectPath := strings.TrimSpace(base.ProjectPath)
	otherProjectPath := strings.TrimSpace(other.ProjectPath)
	if baseProjectPath == "" && otherProjectPath != "" {
		base.ProjectPath = other.ProjectPath
	}

	return base
}

func FindSessionByID(codexDir, sessionID string) (*Session, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("empty session ID")
	}

	root, err := ResolveCodexDir(codexDir)
	if err != nil {
		return nil, err
	}
	sessionsDir := filepath.Join(root, "sessions")

	// Fast path: glob for files containing the session ID
	pattern := filepath.Join(sessionsDir, "**", "*"+sessionID+".jsonl")
	matches, _ := filepath.Glob(pattern)
	if len(matches) == 0 {
		// Try without nested glob (filepath.Glob doesn't support **)
		matches = globRecursive(sessionsDir, sessionID)
	}
	for _, filePath := range matches {
		meta, err := readSessionFileMetaCached(filePath)
		if err != nil {
			continue
		}
		name := filepath.Base(filePath)
		fileSessionID := parseSessionIDFromFilename(name)
		if fileSessionID == sessionID || meta.SessionID == sessionID {
			historyIdx := loadHistoryIndex(root)
			if info, ok := historyIdx.lookup(sessionID); ok {
				if meta.FirstPrompt == "" && info.FirstPrompt != "" {
					meta.FirstPrompt = info.FirstPrompt
				}
			}
			threadNames, err := loadThreadNameIndexContext(context.Background(), root)
			if err != nil {
				return nil, err
			}
			sess := &Session{
				SessionID:       sessionID,
				ThreadName:      threadNames.lookup(sessionID),
				FirstPrompt:     meta.FirstPrompt,
				MessageCount:    meta.MessageCount,
				CreatedAt:       meta.CreatedAt,
				ModifiedAt:      meta.ModifiedAt,
				ProjectPath:     strings.TrimSpace(meta.ProjectPath),
				FilePath:        filePath,
				ParentSessionID: meta.ParentThreadID,
				AgentID:         meta.SubagentType,
			}
			return sess, nil
		}
	}

	// Fallback: full discovery
	projects, err := DiscoverProjects(codexDir)
	if err != nil && len(projects) == 0 {
		return nil, err
	}
	for _, project := range projects {
		for i := range project.Sessions {
			if project.Sessions[i].SessionID == sessionID {
				sess := project.Sessions[i]
				return &sess, nil
			}
		}
	}
	return nil, fmt.Errorf("session not found: %s", sessionID)
}

// FindSessionForOpen locates the selected session without parsing unrelated
// transcripts. The full discovery path handles subagent promotion and returns
// the established result for unusual session layouts.
func FindSessionForOpen(codexDir, sessionID string) (*Session, *Project, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, nil, fmt.Errorf("empty session ID")
	}
	root, err := ResolveCodexDir(codexDir)
	if err != nil {
		return nil, nil, err
	}
	ctx := context.Background()
	dir := filepath.Join(root, "sessions")
	if !isDir(dir) {
		return nil, nil, fmt.Errorf("%w: %s", ErrSessionsDirNotFound, dir)
	}
	paths, err := collectSessionFilesContext(ctx, dir)
	if err != nil {
		return nil, nil, err
	}
	var candidates []string
	for _, path := range paths {
		if parseSessionIDFromFilename(filepath.Base(path)) == sessionID {
			candidates = append(candidates, path)
		}
	}
	if len(candidates) == 0 {
		return nil, nil, fmt.Errorf("session not found: %s", sessionID)
	}
	records := make(map[string]sessionSummaryRecord, len(candidates))
	for _, path := range candidates {
		var meta sessionFileMeta
		var err error
		if len(candidates) == 1 {
			meta, err = readSessionFileSummaryCachedContext(ctx, path)
		}
		// Exact metadata preserves duplicate resolution, late prompts, and
		// unusual working-directory metadata without opening unrelated sessions.
		if err == nil && (len(candidates) > 1 || (meta.FirstPrompt == "" || meta.ProjectPath == "") && !meta.IsSubagent) {
			meta, err = readSessionFileMetaCachedContext(ctx, path)
		}
		if err != nil || meta.IsSubagent {
			return FindSessionWithProject(root, sessionID)
		}
		records[path] = sessionSummaryRecord{meta: meta}
	}
	history, err := loadHistoryIndexContext(ctx, root)
	if err != nil {
		return nil, nil, err
	}
	names, err := loadThreadNameIndexContext(ctx, root)
	if err != nil {
		return nil, nil, err
	}
	projects, err := projectsFromSummaryRecords(ctx, records, history, names, true)
	if err != nil {
		return nil, nil, err
	}
	if len(projects) != 0 && len(projects[0].Sessions) != 0 {
		return &projects[0].Sessions[0], &projects[0], nil
	}
	// Full discovery can make an otherwise empty parent visible by attaching
	// subagents.
	return FindSessionWithProject(root, sessionID)
}

func FindSessionWithProject(codexDir, sessionID string) (*Session, *Project, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, nil, fmt.Errorf("empty session ID")
	}

	projects, err := DiscoverProjects(codexDir)
	if err != nil && len(projects) == 0 {
		return nil, nil, err
	}
	for i := range projects {
		for j := range projects[i].Sessions {
			if projects[i].Sessions[j].SessionID == sessionID {
				sess := projects[i].Sessions[j]
				proj := projects[i]
				return &sess, &proj, nil
			}
		}
	}
	return nil, nil, fmt.Errorf("session not found: %s", sessionID)
}

func SessionWorkingDir(s Session) string {
	path := strings.TrimSpace(s.ProjectPath)
	if isDir(path) {
		return path
	}
	if path != "" {
		return path
	}
	return ""
}

// globRecursive walks sessionsDir and returns files whose name contains sessionID.
func globRecursive(sessionsDir, sessionID string) []string {
	var matches []string
	_ = filepath.WalkDir(sessionsDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if strings.Contains(d.Name(), sessionID) && strings.HasSuffix(d.Name(), ".jsonl") {
			matches = append(matches, path)
		}
		return nil
	})
	return matches
}

// ResetCache clears the process-local thread-name cache. Useful for testing.
func ResetCache() {
	resetThreadNameIndexCache()
}
