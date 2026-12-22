package codexhistory

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestProjectSummaryLoaderReusesSnapshotAndOnlyReadsChangedFiles(t *testing.T) {
	lockCodexHistoryTestHooks(t)
	root, dir, project := setupCodexDir(t)
	a := writeSessionFile(t, dir, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "2026-01-01T00:00:00Z", project, `"cli"`, "first task")
	b := writeSessionFile(t, dir, "bbbbbbbb-cccc-dddd-eeee-ffffffffffff", "2026-01-01T00:00:00Z", project, `"cli"`, "second task")
	loader := NewProjectSummaryLoader(root, false)
	defer loader.Close()

	var reads []string
	open := openSessionMetaFile
	t.Cleanup(func() { openSessionMetaFile = open })
	openSessionMetaFile = func(path string) (*os.File, error) {
		reads = append(reads, path)
		return open(path)
	}

	ctx := context.Background()
	initial, changed, err := loader.Load(ctx, nil)
	if err != nil || !changed || len(reads) != 2 || len(collectAllSessions(initial)) != 2 {
		t.Fatalf("initial: changed=%v reads=%v err=%v", changed, reads, err)
	}
	reads = nil
	same, changed, err := loader.Load(ctx, nil)
	if err != nil || changed || len(reads) != 0 || &same[0] != &initial[0] {
		t.Fatalf("unchanged: changed=%v reads=%v err=%v", changed, reads, err)
	}

	appendFile(t, a, "{}\n")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, changed, err = loader.Load(canceled, nil); changed || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: changed=%v err=%v", changed, err)
	}
	edited, changed, err := loader.Load(ctx, nil)
	if err != nil || !changed || !reflect.DeepEqual(reads, []string{a}) || len(collectAllSessions(edited)) != 2 {
		t.Fatalf("edited: changed=%v reads=%v err=%v", changed, reads, err)
	}
	if err := os.Remove(b); err != nil {
		t.Fatal(err)
	}
	reads = nil
	removed, changed, err := loader.Load(ctx, nil)
	if err != nil || !changed || len(reads) != 0 || len(collectAllSessions(removed)) != 1 {
		t.Fatalf("removed: changed=%v reads=%v err=%v", changed, reads, err)
	}
}

func TestProjectSummaryLoaderPersistsBatchesBeforeCancellation(t *testing.T) {
	lockCodexHistoryTestHooks(t)
	root, dir, project := setupCodexDir(t)
	for i := range 270 {
		id := fmt.Sprintf("aaaaaaaa-0000-0000-0000-%012x", i)
		writeSessionFile(t, dir, id, "2026-01-01T00:00:00Z", project, `"cli"`, "task")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	open := openSessionMetaFile
	t.Cleanup(func() { openSessionMetaFile = open })
	reads := 0
	openSessionMetaFile = func(path string) (*os.File, error) {
		reads++
		if reads == 264 {
			cancel()
		}
		return open(path)
	}
	loader := NewProjectSummaryLoader(root, false)
	defer loader.Close()
	if _, changed, err := loader.Load(ctx, nil); changed || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: changed=%v err=%v", changed, err)
	}
	reads = 0
	projects, changed, err := loader.Load(context.Background(), nil)
	if err != nil || !changed || reads != 14 || len(collectAllSessions(projects)) != 270 {
		t.Fatalf("retry: changed=%v reads=%d err=%v", changed, reads, err)
	}
}

func TestFindSessionForOpenReadsOnlyMatchingFiles(t *testing.T) {
	lockCodexHistoryTestHooks(t)
	root, dir, project := setupCodexDir(t)
	targetID := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	target := writeSessionFile(t, dir, targetID, "2026-01-01T00:00:00Z", project, `"cli"`, "find this")
	writeSessionFile(t, dir, "bbbbbbbb-cccc-dddd-eeee-ffffffffffff", "2026-01-01T00:00:00Z", project, `"cli"`, "unrelated")
	open := openSessionMetaFile
	t.Cleanup(func() { openSessionMetaFile = open })
	openSessionMetaFile = func(path string) (*os.File, error) {
		if path != target {
			t.Fatalf("opened unrelated session: %s", path)
		}
		return open(path)
	}
	session, group, err := FindSessionForOpen(root, targetID)
	if err != nil || session == nil || session.FilePath != target || group == nil || group.Path != filepath.Clean(project) {
		t.Fatalf("session=%+v project=%+v err=%v", session, group, err)
	}
}

func TestProjectSummaryLoaderKeepsExactAppendCheckpoint(t *testing.T) {
	lockCodexHistoryTestHooks(t)
	root, dir, project := setupCodexDir(t)
	path := writeSessionFile(t, dir, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "2026-01-01T00:00:00Z", project, `"cli"`, "original")
	if _, err := readSessionFileMetaCached(path); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "{}\n")
	if _, err := DiscoverProjectSummariesContext(context.Background(), root); err != nil {
		t.Fatal(err)
	}
	old := sessionMetaWindowReadHook
	t.Cleanup(func() { sessionMetaWindowReadHook = old })
	sessionMetaWindowReadHook = func(offset, _ int64) {
		if offset != info.Size() {
			t.Fatalf("exact checkpoint was discarded: got offset %d, want %d", offset, info.Size())
		}
	}
	if _, err := readSessionFileMetaCached(path); err != nil {
		t.Fatal(err)
	}
}

func TestProjectSummaryLoaderPublishesRecentBeforeEnrichingFullList(t *testing.T) {
	lockCodexHistoryTestHooks(t)
	root, dir, project := setupCodexDir(t)
	id := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	writeSessionFile(t, dir, id, "2026-01-01T00:00:00Z", project, `"cli"`, "task")
	historyOnly := "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
	writeSessionFile(t, dir, historyOnly, "2026-01-01T00:00:00Z", project, `"cli"`, "")
	history := fmt.Sprintf("{\"session_id\":%q,\"ts\":1767225600,\"text\":\"history-only prompt\"}\n", historyOnly)
	if err := os.WriteFile(filepath.Join(root, "history.jsonl"), []byte(history), 0600); err != nil {
		t.Fatal(err)
	}
	published := false
	open := openHistoryIndexFile
	t.Cleanup(func() { openHistoryIndexFile = open })
	openHistoryIndexFile = func(path string) (*os.File, error) {
		if !published {
			t.Fatal("opened the history index on the first-view path")
		}
		return open(path)
	}
	projects, err := DiscoverProjectSummariesWithRecent(context.Background(), root, func(recent []Project) {
		published = true
		if sessions := collectAllSessions(recent); len(sessions) != 1 || sessions[0].SessionID != id {
			t.Fatalf("unexpected recent title metadata: %+v", sessions)
		}
	})
	if err != nil || !published || len(collectAllSessions(projects)) != 2 {
		t.Fatalf("full result: published=%v projects=%v err=%v", published, projects, err)
	}
}
