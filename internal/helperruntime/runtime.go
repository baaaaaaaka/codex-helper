package helperruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/helperpath"
	"github.com/gofrs/flock"
	"golang.org/x/mod/semver"
)

const (
	EnvRuntime        = "CXP_RUNTIME"
	EnvRuntimeRoot    = "CXP_RUNTIME_ROOT"
	EnvRuntimeVersion = "CXP_RUNTIME_VERSION"
	EnvEntryPath      = "CXP_ENTRY_PATH"
	EnvDisable        = "CXP_RUNTIME_DISABLE"
	EnvForce          = "CXP_RUNTIME_FORCE"
)

type Context struct {
	Root        string
	EntryPath   string
	Version     string
	RuntimePath string
}

var executablePath = helperpath.RawExecutable

// launchRuntimeFn is kept injectable for the runtime-selection tests. The
// production value is the platform-specific process replacement/runner.
var launchRuntimeFn = launchRuntime

func BinaryName(goos string) string {
	if strings.EqualFold(strings.TrimSpace(goos), "windows") {
		return "cxp.exe"
	}
	return "cxp"
}

func Current() (Context, bool) {
	if os.Getenv(EnvRuntime) != "1" {
		return Context{}, false
	}
	root := filepath.Clean(strings.TrimSpace(os.Getenv(EnvRuntimeRoot)))
	entry := filepath.Clean(strings.TrimSpace(os.Getenv(EnvEntryPath)))
	if root == "" || root == "." || entry == "" || entry == "." {
		return Context{}, false
	}
	version, ok := NormalizeVersion(os.Getenv(EnvRuntimeVersion))
	if !ok {
		// Compatibility fallback for a process entered by an older launcher.
		// New launchers always pin the exact running version so a concurrent
		// activation cannot make this process identify itself as a newer one.
		var err error
		version, err = ReadActive(root)
		if err != nil {
			return Context{}, false
		}
	}
	return Context{
		Root:        root,
		EntryPath:   entry,
		Version:     version,
		RuntimePath: VersionPath(root, version, runtime.GOOS),
	}, true
}

// Launch enters the active immutable runtime before normal CLI initialization.
// On Unix, a successful launch replaces the current process and never returns.
// On Windows, it waits for the cxp.exe runtime and returns its exit code.
func Launch(version string, args []string) (exitCode int, handled bool, err error) {
	if os.Getenv(EnvDisable) == "1" || os.Getenv(EnvRuntime) == "1" {
		return 0, false, nil
	}
	normalized, ok := NormalizeVersion(version)
	if !ok {
		return 0, false, nil
	}
	raw, err := executablePath()
	if err != nil {
		return 0, false, err
	}
	if shouldSkipDevelopmentExecutable(raw) && os.Getenv(EnvForce) != "1" {
		return 0, false, nil
	}
	physical, err := physicalExecutablePath(raw)
	if err != nil {
		return 0, false, err
	}
	versionDir := filepath.Dir(physical)
	versionsDir := filepath.Dir(versionDir)
	if filepath.Base(versionsDir) == "versions" && filepath.Base(filepath.Dir(versionsDir)) == ".cxp-runtime" {
		return 1, true, fmt.Errorf("%w: %s is an immutable runtime; launch the installation entry", ErrBootstrapState, physical)
	}
	root := filepath.Join(filepath.Dir(physical), ".cxp-runtime")
	entry := filepath.Join(filepath.Dir(physical), BinaryName(runtime.GOOS))
	if boot, bootErr := ReadBoot(root); bootErr == nil {
		return launchBoot(root, entry, args, boot)
	} else if !errors.Is(bootErr, os.ErrNotExist) {
		// Incompatible/corrupt state cannot fall through to application setup.
		return 0, false, fmt.Errorf("%w: %v", ErrBootstrapState, bootErr)
	}
	for _, legacy := range []string{"active", "previous"} {
		if _, err := os.Lstat(filepath.Join(root, legacy)); err == nil {
			return 0, false, ErrBootstrapState
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, false, fmt.Errorf("%w: %v", ErrBootstrapState, err)
		}
	}
	// Ordinary startup is read-only and never waits behind an installer. The
	// slow path below remains only for initial legacy migration/entry upgrades.
	if active, readErr := ReadActive(root); readErr == nil && !shouldActivateEntryVersion(normalized, active) {
		if target, targetErr := checkedRuntime(root, active); targetErr == nil {
			return launchRuntimeFn(target, append([]string{target}, args[1:]...), setRuntimeEnvironment(os.Environ(), root, entry, active))
		}
		return 0, false, nil
	}
	// First-install migration is optional at startup. If another process owns
	// it or this directory is read-only, run the complete stable CLI directly.
	if _, readErr := ReadActive(root); readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return 0, false, nil
	}
	if err := os.MkdirAll(root, 0755); err != nil {
		return 0, false, nil
	}
	lock := flock.New(filepath.Join(root, "runtime.lock"))
	if acquired, err := lock.TryLock(); err != nil || !acquired {
		return 0, false, nil
	}
	locked := true
	defer func() {
		if locked {
			_ = lock.Unlock()
		}
	}()

	if err := EnsureStableEntry(physical, entry, runtime.GOOS); err != nil {
		return 0, false, err
	}
	active, activeErr := ReadActive(root)
	if errors.Is(activeErr, os.ErrNotExist) {
		if _, err := InstallVersion(root, physical, normalized, runtime.GOOS, runtime.GOOS == "linux"); err != nil {
			return 0, false, err
		}
		if err := Activate(root, normalized); err != nil {
			return 0, false, err
		}
		active = normalized
	} else if activeErr != nil {
		return 0, false, activeErr
	} else if shouldActivateEntryVersion(normalized, active) {
		if _, err := InstallVersion(root, physical, normalized, runtime.GOOS, runtime.GOOS == "linux"); err != nil {
			return 0, false, err
		}
		if err := Activate(root, normalized); err != nil {
			return 0, false, err
		}
		active = normalized
	}
	target := VersionPath(root, active, runtime.GOOS)
	if info, statErr := os.Stat(target); statErr != nil || !info.Mode().IsRegular() {
		if statErr != nil {
			return 0, false, fmt.Errorf("active cxp runtime %s is unavailable: %w", target, statErr)
		}
		return 0, false, fmt.Errorf("active cxp runtime %s is not a regular file", target)
	}
	if err := lock.Unlock(); err != nil {
		return 0, false, err
	}
	locked = false
	launchArgs := append([]string{target}, args[1:]...)
	env := setRuntimeEnvironment(os.Environ(), root, entry, active)
	return launchRuntimeFn(target, launchArgs, env)
}

// shouldActivateEntryVersion decides whether the physical stable entry should
// become the active runtime. An explicit candidate-owned update can select a
// prerelease whose SemVer is lower than the stable entry that launched the
// update (for example v0.1.14-rc.19 while the stable entry is v0.1.14). The
// stable entry is a dispatcher in that state and must not silently undo the
// explicit selection. For unrelated versions, preserve the historical
// monotonic migration behavior used by older installations.
func shouldActivateEntryVersion(entryVersion string, activeVersion string) bool {
	if semver.Compare(entryVersion, activeVersion) <= 0 {
		return false
	}
	entryBase, entryPrerelease := splitVersionPrerelease(entryVersion)
	activeBase, activePrerelease := splitVersionPrerelease(activeVersion)
	if entryPrerelease == "" && activePrerelease != "" && entryBase == activeBase {
		return false
	}
	// A managed rollback can leave the stable dispatcher binary at a newer
	// prerelease than the active pointer. Do not silently undo that rollback
	// just because the dispatcher has a higher prerelease number. Explicit
	// candidate-owned updates activate their requested target directly.
	if entryPrerelease != "" && activePrerelease != "" && entryBase == activeBase {
		return false
	}
	return true
}

func splitVersionPrerelease(version string) (string, string) {
	parts := strings.SplitN(version, "-", 2)
	if len(parts) == 1 {
		return parts[0], ""
	}
	return parts[0], parts[1]
}

func RecoverPrevious(ctx context.Context, check func(context.Context, string, string) error) (string, error) {
	raw, err := executablePath()
	if err != nil {
		return "", err
	}
	physical, err := physicalExecutablePath(raw)
	if err != nil {
		return "", err
	}
	root := filepath.Join(filepath.Dir(physical), ".cxp-runtime")
	var recovered string
	err = WithRootLock(ctx, root, func() error {
		previous, err := ReadPrevious(root)
		if err != nil {
			return fmt.Errorf("read previous cxp runtime: %w", err)
		}
		target := VersionPath(root, previous, runtime.GOOS)
		info, err := os.Stat(target)
		if err != nil {
			return fmt.Errorf("previous cxp runtime %s is unavailable: %w", target, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("previous cxp runtime %s is not a regular file", target)
		}
		if err := check(ctx, target, previous); err != nil {
			return err
		}
		active, activeErr := ReadActive(root)
		if activeErr != nil && !errors.Is(activeErr, os.ErrNotExist) {
			return activeErr
		}
		if err := Activate(root, previous); err != nil {
			return err
		}
		if activeErr == nil && active != previous {
			if err := SetPrevious(root, active); err != nil {
				return err
			}
		}
		recovered = previous
		return nil
	})
	return recovered, err
}

func physicalExecutablePath(path string) (string, error) {
	physical := path
	if resolved, resolveErr := filepath.EvalSymlinks(path); resolveErr == nil && strings.TrimSpace(resolved) != "" {
		physical = resolved
	}
	return filepath.Abs(physical)
}

func NormalizeVersion(value string) (string, bool) {
	fields := strings.Fields(strings.TrimSpace(value))
	if len(fields) == 0 {
		return "", false
	}
	value = fields[0]
	if !strings.HasPrefix(value, "v") {
		value = "v" + value
	}
	if !semver.IsValid(value) {
		return "", false
	}
	return value, true
}

func VersionPath(root string, version string, goos string) string {
	normalized, ok := NormalizeVersion(version)
	if !ok {
		return ""
	}
	return filepath.Join(filepath.Clean(root), "versions", normalized, BinaryName(goos))
}

func ReadActive(root string) (string, error) {
	if s, err := ReadBoot(root); err == nil {
		return s.Good, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return "", os.ErrNotExist
}

func ReadPrevious(root string) (string, error) {
	if s, err := ReadBoot(root); err == nil {
		if s.Previous == "" {
			return "", os.ErrNotExist
		}
		return s.Previous, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return "", os.ErrNotExist
}

func Activate(root string, version string) error {
	return writeVersionPointer(root, "active", version)
}

func SetPrevious(root string, version string) error {
	return writeVersionPointer(root, "previous", version)
}

func writeVersionPointer(root string, name string, version string) error {
	normalized, ok := NormalizeVersion(version)
	if !ok {
		return fmt.Errorf("invalid cxp runtime version %q", version)
	}
	if s, err := ReadBoot(root); err == nil {
		// Explicit updates/rollbacks invalidate a pending automatic trial. All
		// existing callers hold the runtime mutation lock for these transitions.
		if name == "active" {
			if s.Good == normalized && s.Candidate == nil {
				return nil
			}
			if s.Good != normalized {
				s.Previous, s.Good = s.Good, normalized
			}
			s.Candidate = nil
		} else {
			if s.Previous == normalized {
				return nil
			}
			s.Previous = normalized
		}
		s.Generation++
		return writeBoot(root, s)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if name != "active" {
		return ErrBootstrapState
	}
	if err := os.MkdirAll(root, 0755); err != nil {
		return err
	}
	// Only a fresh installation may initialize here. Legacy selection belongs
	// to bootstrap migration and can never become a native rollback target.
	for _, legacy := range []string{"active", "previous"} {
		if _, err := os.Lstat(filepath.Join(root, legacy)); err == nil {
			return ErrBootstrapState
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return writeBoot(root, BootState{Schema: BootProtocol, Generation: 1, Good: normalized})
}

// WithRootLock serializes a complete managed-runtime state transition. The
// callback must not call helpers that acquire the same runtime lock.
func WithRootLock(ctx context.Context, root string, fn func() error) error {
	lock, err := lockRoot(ctx, root)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Unlock() }()
	return fn()
}

func InstallVersion(root string, source string, version string, goos string, preferHardlink bool) (string, error) {
	target := VersionPath(root, version, goos)
	if target == "" {
		return "", fmt.Errorf("invalid cxp runtime version %q", version)
	}
	if same, err := sameFileContent(source, target); err == nil && same {
		return target, syncVersionDirs(root, target)
	} else if err == nil {
		return "", fmt.Errorf("immutable cxp runtime %s already exists with different content", target)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(filepath.Dir(target), ".cxp-")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := os.Remove(tmpPath); err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if preferHardlink {
		err = os.Link(source, tmpPath)
	}
	if !preferHardlink || err != nil {
		if err := copyExecutable(source, tmpPath); err != nil {
			return "", err
		}
	}
	if err := os.Rename(tmpPath, target); err != nil {
		if same, sameErr := sameFileContent(source, target); sameErr == nil && same {
			return target, syncVersionDirs(root, target)
		}
		return "", err
	}
	cleanup = false
	return target, syncVersionDirs(root, target)
}

func syncVersionDirs(root, target string) error {
	if err := syncDir(filepath.Dir(target)); err != nil {
		return err
	}
	// A synced executable and leaf directory are insufficient when the
	// version directory was just created. Publish all directory entries before
	// any boot record can refer to them.
	if err := syncDir(filepath.Join(root, "versions")); err != nil {
		return err
	}
	return syncDir(root)
}

// PublishDownloaded atomically publishes an already validated candidate and
// only then switches active. Version directories are immutable.
func PublishDownloaded(root string, candidate string, version string, goos string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lock, err := lockRoot(ctx, root)
	if err != nil {
		return "", err
	}
	defer func() { _ = lock.Unlock() }()
	target := VersionPath(root, version, goos)
	if target == "" {
		return "", fmt.Errorf("invalid cxp runtime version %q", version)
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return "", err
	}
	if same, err := sameFileContent(candidate, target); err == nil && same {
		_ = os.Remove(candidate)
	} else if err == nil {
		return "", fmt.Errorf("immutable cxp runtime %s already exists with different content", target)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	} else if err := os.Rename(candidate, target); err != nil {
		return "", err
	}
	if err := Activate(root, version); err != nil {
		return "", err
	}
	return target, nil
}

// WithoutRuntimeMarkers removes the launch-only environment contract used to
// enter an immutable CXP runtime. These values belong to the helper process and
// must not leak into user workloads that may invoke the stable CXP entrypoint.
func WithoutRuntimeMarkers(env []string) []string {
	out := make([]string, 0, len(env))
	for _, value := range env {
		name, _, _ := strings.Cut(value, "=")
		blocked := false
		for _, runtimeName := range []string{EnvRuntime, EnvRuntimeRoot, EnvRuntimeVersion, EnvEntryPath, EnvDisable, EnvForce, EnvBootManaged, EnvProbeProtocol, envBootAddress, envBootToken} {
			if strings.EqualFold(name, runtimeName) {
				blocked = true
				break
			}
		}
		if blocked {
			continue
		}
		out = append(out, value)
	}
	return out
}

func LauncherEnvironment(env []string) []string {
	return WithoutRuntimeMarkers(env)
}

func EnsureStableEntry(source string, entry string, goos string) error {
	source = filepath.Clean(source)
	entry = filepath.Clean(entry)
	if source == entry {
		return nil
	}
	if _, err := os.Lstat(entry); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(entry), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(entry), ".cxp-entry-")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Remove(tmpPath); err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if !strings.EqualFold(goos, "windows") {
		err = os.Link(source, tmpPath)
	}
	if strings.EqualFold(goos, "windows") || err != nil {
		if err := copyExecutable(source, tmpPath); err != nil {
			return err
		}
	}
	if err := os.Rename(tmpPath, entry); err != nil {
		if _, statErr := os.Lstat(entry); statErr == nil {
			return nil
		}
		return err
	}
	cleanup = false
	return syncDir(filepath.Dir(entry))
}

func lockRoot(ctx context.Context, root string) (*flock.Flock, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	lock := flock.New(filepath.Join(root, "runtime.lock"))
	locked, err := lock.TryLockContext(ctx, 25*time.Millisecond)
	if err != nil {
		return nil, err
	}
	if !locked {
		return nil, fmt.Errorf("timed out waiting for cxp runtime lock at %s", root)
	}
	return lock, nil
}

func copyExecutable(source string, target string) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, info.Mode().Perm()|0o700)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(target)
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(target)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(target)
		return err
	}
	return nil
}

func sameFileContent(left string, right string) (bool, error) {
	leftHash, err := fileHash(left)
	if err != nil {
		return false, err
	}
	rightHash, err := fileHash(right)
	if err != nil {
		return false, err
	}
	return leftHash == rightHash, nil
}

func fileHash(path string) ([sha256.Size]byte, error) {
	var out [sha256.Size]byte
	f, err := os.Open(path)
	if err != nil {
		return out, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return out, err
	}
	copy(out[:], h.Sum(nil))
	return out, nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil && !strings.EqualFold(runtime.GOOS, "windows") {
		return err
	}
	return nil
}

func setRuntimeEnvironment(env []string, root string, entry string, version string) []string {
	out := LauncherEnvironment(env)
	return append(out, EnvRuntime+"=1", EnvRuntimeRoot+"="+root, EnvRuntimeVersion+"="+version, EnvEntryPath+"="+entry)
}

func shouldSkipDevelopmentExecutable(path string) bool {
	base := strings.ToLower(filepath.Base(path))
	if strings.HasSuffix(base, ".test") || strings.HasSuffix(base, ".test.exe") {
		return true
	}
	for _, part := range strings.FieldsFunc(filepath.Clean(path), func(r rune) bool { return r == '/' || r == '\\' }) {
		if strings.HasPrefix(part, "go-build") {
			return true
		}
	}
	return false
}
