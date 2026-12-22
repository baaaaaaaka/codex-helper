package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/baaaaaaaka/codex-helper/internal/appdirs"
	corestore "github.com/baaaaaaaka/codex-helper/internal/core/store"
)

func TestCheckTeamsRuntimeRecoveryRequiresCompatibleReader(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX probe executable fixture")
	}
	dir := t.TempDir()
	t.Setenv(appdirs.EnvStateDir, dir)
	path := filepath.Join(dir, "core.sqlite")
	t.Setenv(envTeamsCoreStore, path)
	ctx := context.Background()
	if err := CheckTeamsRuntimeRecovery(ctx, "unused", "v0.1.25"); err != nil {
		t.Fatalf("fresh install: %v", err)
	}
	db, err := corestore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	exe := filepath.Join(dir, "fixture")
	for _, test := range []struct {
		schema string
		want   string
	}{
		{"14", "uses schema"},
		{"unknown", "cannot prove"},
		{fmt.Sprint(corestore.SchemaVersion), ""},
	} {
		script := fmt.Sprintf("#!/bin/sh\n[ \"$1\" = '%s' ] || exit 2\nprintf '%%s\\n' '%s'\n", CoreSchemaProbeFlag, test.schema)
		if err := os.WriteFile(exe, []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		err := CheckTeamsRuntimeRecovery(ctx, exe, "v0.1.25")
		if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
			t.Fatalf("read limit %q: %v, want %q", test.schema, err, test.want)
		}
	}
}

func TestLaunchdLogRejectsSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX symlink fixture")
	}
	dir := t.TempDir()
	log := filepath.Join(dir, "service.log")
	if err := prepareLaunchdLog(log); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(log)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("log permissions: %v, %v", info, err)
	}
	link := filepath.Join(dir, "other.log")
	if err := os.Symlink(log, link); err != nil {
		t.Fatal(err)
	}
	if err := prepareLaunchdLog(link); err == nil {
		t.Fatal("launchd log setup followed a symlink")
	}
}
