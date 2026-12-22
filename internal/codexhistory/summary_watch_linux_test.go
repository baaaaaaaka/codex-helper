package codexhistory

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestProjectSummaryLoaderWatchReconcilesChanges(t *testing.T) {
	root, dir, project := setupCodexDir(t)
	first := writeSessionFile(t, dir, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "2026-01-01T00:00:00Z", project, `"cli"`, "initial")
	loader := NewProjectSummaryLoader(root, true)
	defer loader.Close()
	ctx := context.Background()
	check := func(wantChanged bool, wantSessions int) {
		t.Helper()
		projects, changed, err := loader.Refresh(ctx)
		if err != nil || changed != wantChanged || len(collectAllSessions(projects)) != wantSessions {
			t.Fatalf("got changed=%v sessions=%d err=%v, want changed=%v sessions=%d", changed, len(collectAllSessions(projects)), err, wantChanged, wantSessions)
		}
	}
	check(true, 1)
	if loader.watch == nil {
		t.Skip("inotify is unavailable on the test filesystem")
	}
	check(false, 1)

	appendFile(t, first, "{}\n")
	check(true, 1)
	check(false, 1)
	secondDir := filepath.Join(dir, "new-subdirectory")
	if err := os.Mkdir(secondDir, 0700); err != nil {
		t.Fatal(err)
	}
	second := writeSessionFile(t, secondDir, "bbbbbbbb-cccc-dddd-eeee-ffffffffffff", "2026-01-01T00:00:00Z", project, `"cli"`, "added")
	check(true, 2)
	appendFile(t, second, "{}\n")
	check(true, 2)
	if err := os.Remove(second); err != nil {
		t.Fatal(err)
	}
	check(true, 1)
	check(false, 1)
}

func BenchmarkProjectSummaryLoaderIdle(b *testing.B) {
	setBenchmarkUserCacheDir(b)
	root := os.Getenv(EnvCodexDir)
	dir := filepath.Join(root, "sessions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		b.Fatal(err)
	}
	for i := range 10000 {
		id := fmt.Sprintf("aaaaaaaa-0000-0000-0000-%012x", i)
		path := filepath.Join(dir, "rollout-2026-01-01T00-00-00-"+id+".jsonl")
		body := fmt.Sprintf("{\"type\":\"session_meta\",\"payload\":{\"id\":%q,\"cwd\":\"/project\"}}\n{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"task\"}]}}\n", id)
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			b.Fatal(err)
		}
	}
	ctx := context.Background()
	for _, mode := range []struct {
		name  string
		watch bool
	}{{"notification", true}, {"reconciliation", false}} {
		b.Run(mode.name, func(b *testing.B) {
			loader := NewProjectSummaryLoader(root, mode.watch)
			defer loader.Close()
			if projects, changed, err := loader.Refresh(ctx); err != nil || !changed || len(collectAllSessions(projects)) != 10000 {
				b.Fatalf("startup: changed=%v err=%v", changed, err)
			}
			if mode.watch && loader.watch == nil {
				b.Skip("inotify unavailable")
			}
			b.ResetTimer()
			for range b.N {
				if _, changed, err := loader.Refresh(ctx); err != nil || changed {
					b.Fatalf("unchanged: changed=%v err=%v", changed, err)
				}
			}
		})
	}
}
