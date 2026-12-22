package cli

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/baaaaaaaka/codex-helper/internal/appdirs"
	"github.com/baaaaaaaka/codex-helper/internal/appgateway"
)

const launchdLogEnv = appgateway.LaunchdLogEnv

func teamsLaunchdLogPath() (string, error) {
	return appdirs.StatePath("teams", "service", "teams.launchd.log")
}

func prepareLaunchdLog(path string) error {
	if err := ensureTeamsServiceLocalSupervisorDir(filepath.Dir(path)); err != nil {
		return err
	}
	if err := validateTeamsServiceLocalSupervisorRegularFile(path, "launchd log", true); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("prepare launchd log %s: %w", path, err)
	}
	defer file.Close()
	return file.Chmod(0o600)
}

func inheritedLaunchdLog() string {
	path := os.Getenv(launchdLogEnv)
	if !filepath.IsAbs(path) {
		return ""
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return ""
	}
	stderr, err := os.Stderr.Stat()
	if err != nil || !os.SameFile(info, stderr) {
		return ""
	}
	return path
}

// LaunchdLogCleanup rotates bootstrap output after the process exits its
// command. Long-running command output uses its own rotating writer.
func LaunchdLogCleanup() func() {
	path := inheritedLaunchdLog()
	return func() {
		if path != "" {
			_ = rotateTeamsServiceLocalSupervisorLogIfNeeded(path)
		}
	}
}

func writeTeamsLaunchdLogLocation(out io.Writer) {
	if teamsServiceGOOS() != "darwin" {
		return
	}
	if path, err := teamsLaunchdLogPath(); err == nil {
		if _, err := os.Stat(path); err == nil {
			_, _ = fmt.Fprintf(out, "Service startup log: %s\nService run log: %s.run\n", path, path)
		}
	}
}
