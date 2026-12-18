package cli

import (
	"bytes"
	"context"
	"fmt"
	"github.com/baaaaaaaka/codex-helper/internal/codexhistory"
	"github.com/baaaaaaaka/codex-helper/internal/config"
	"github.com/baaaaaaaka/codex-helper/internal/tui"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHistoryExcludeCommands(t *testing.T) {
	base := t.TempDir()
	db := filepath.Join(base, "cxp.sqlite")
	dir := filepath.Join(base, "blocked project")
	run := func(args ...string) (string, error) {
		t.Helper()
		cmd := newRootCmd()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(append([]string{"--config", db, "history", "exclude"}, args...))
		err := cmd.Execute()
		return out.String(), err
	}
	for _, path := range []string{dir + string(filepath.Separator), dir} {
		if _, err := run("add", path); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := run("add", "relative"); err == nil {
		t.Fatal("relative path was accepted")
	}
	out, err := run("list")
	if err != nil || strings.Count(out, "shared\t"+dir+"\n") != 1 || !strings.Contains(out, "tui\t/tmp\n") {
		t.Fatalf("list = %q, %v", out, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := run("remove", dir); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := run("list"); err != nil || strings.Contains(out, "shared\t") {
		t.Fatalf("list after removal = %q, %v", out, err)
	}
}

func TestHistoryTuiUsesSharedExclusionForDiscoveredSessions(t *testing.T) {
	lockCLITestHooks(t)
	oldSelect := selectSession
	t.Cleanup(func() { selectSession = oldSelect })

	for _, entry := range [][]string{{"tui"}, {"history", "tui"}} {
		t.Run(strings.Join(entry, " "), func(t *testing.T) {
			dir := t.TempDir()
			sessions := filepath.Join(dir, "sessions")
			if err := os.MkdirAll(sessions, 0700); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = codexhistory.CloseCaches() })
			root := filepath.Join(filepath.VolumeName(dir)+string(filepath.Separator), "cxp-fixture", "private")
			for i := 0; i < 65; i++ {
				cwd := filepath.Join(root, "nested")
				if i%2 == 0 {
					cwd = root + "-copy"
				}
				id := fmt.Sprintf("aaaaaaaa-bbbb-cccc-dddd-%012x", i)
				writeHistoryTuiSessionFixture(t, sessions, id, cwd)
			}
			db := filepath.Join(t.TempDir(), "cxp.sqlite")
			s, err := config.NewStore(db)
			if err != nil {
				t.Fatal(err)
			}
			disabled := false
			if err := s.Save(config.Config{ProxyEnabled: &disabled}); err != nil {
				t.Fatal(err)
			}
			if err := s.ChangeSessionExclusion(root, true); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			check := func(projects []codexhistory.Project) {
				t.Helper()
				if len(projects) != 1 || projects[0].Path != root+"-copy" {
					t.Fatalf("projects = %#v", projects)
				}
			}
			opened := false
			selectSession = func(ctx context.Context, opts tui.Options) (*tui.Selection, error) {
				opened = true
				published := false
				projects, err := opts.LoadInitialProjects(ctx, func(recent []codexhistory.Project) {
					published = true
					check(recent)
				})
				if err != nil {
					t.Fatal(err)
				}
				if !published {
					t.Fatal("fixture did not trigger an early snapshot")
				}
				check(projects)
				projects, err = opts.LoadProjects(ctx)
				if err != nil {
					t.Fatal(err)
				}
				check(projects)
				return nil, nil
			}
			cmd := newRootCmd()
			args := append([]string{"--config", db}, entry...)
			cmd.SetArgs(append(args, "--codex-dir", dir))
			if err := cmd.Execute(); err != nil || !opened {
				t.Fatalf("TUI opened=%v: %v", opened, err)
			}
		})
	}
}
