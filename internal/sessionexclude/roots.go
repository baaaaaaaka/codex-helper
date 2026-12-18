// Package sessionexclude matches Codex working directories against configured roots.
package sessionexclude

import (
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
)

// Root validates a user-supplied working directory.
func Root(path string) (string, error) {
	if !filepath.IsAbs(path) || strings.ContainsAny(path, "\x00\r\n") {
		return "", fmt.Errorf("expected an absolute directory path, got %q", path)
	}
	return filepath.Clean(path), nil
}

// Key is the comparison key for a normalized native path.
func Key(path string) string {
	if runtime.GOOS == "windows" {
		return strings.ToLower(path)
	}
	return path
}

type Roots []string

// Matches reports whether cwd names a root or a directory below it.
// Path comparison is lexical so it works for historical and missing directories.
func (roots Roots) Matches(cwd string) bool {
	if len(roots) == 0 || cwd == "" {
		return false
	}
	path := Key(filepath.Clean(cwd))
	for _, root := range roots {
		base := Key(filepath.Clean(root))
		if path == base || strings.HasPrefix(path, strings.TrimSuffix(base, string(filepath.Separator))+string(filepath.Separator)) {
			return true
		}
	}
	return false
}
