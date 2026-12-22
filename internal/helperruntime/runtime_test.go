package helperruntime

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestRecoverPreviousSwapsActiveWithoutRunningActiveRuntime(t *testing.T) {
	dir := t.TempDir()
	entry := filepath.Join(dir, BinaryName(runtime.GOOS))
	writeExecutable(t, entry, "launcher")
	root := filepath.Join(dir, ".cxp-runtime")
	v1 := filepath.Join(dir, "v1")
	v2 := filepath.Join(dir, "v2")
	writeExecutable(t, v1, "v1")
	writeExecutable(t, v2, "v2")
	if _, err := InstallVersion(root, v1, "v1.0.0", runtime.GOOS, false); err != nil {
		t.Fatal(err)
	}
	if _, err := InstallVersion(root, v2, "v2.0.0", runtime.GOOS, false); err != nil {
		t.Fatal(err)
	}
	if err := Activate(root, "v2.0.0"); err != nil {
		t.Fatal(err)
	}
	if err := SetPrevious(root, "v1.0.0"); err != nil {
		t.Fatal(err)
	}
	previousExecutablePath := executablePath
	executablePath = func() (string, error) { return entry, nil }
	t.Cleanup(func() { executablePath = previousExecutablePath })
	denied := fmt.Errorf("incompatible Teams schema")
	if _, err := RecoverPrevious(context.Background(), func(_ context.Context, target, version string) error {
		got, gotErr := os.Stat(target)
		want, wantErr := os.Stat(VersionPath(root, version, runtime.GOOS))
		if version != "v1.0.0" || gotErr != nil || wantErr != nil || !os.SameFile(got, want) {
			t.Fatalf("recovery admission target = %s %s, stat errors = %v, %v", target, version, gotErr, wantErr)
		}
		return denied
	}); err != denied {
		t.Fatalf("recovery admission error = %v", err)
	}
	if active, err := ReadActive(root); err != nil || active != "v2.0.0" {
		t.Fatalf("rejected recovery changed active = %q, %v", active, err)
	}
	recovered, err := RecoverPrevious(context.Background(), func(context.Context, string, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if recovered != "v1.0.0" {
		t.Fatalf("recovered = %q", recovered)
	}
	if active, err := ReadActive(root); err != nil || active != "v1.0.0" {
		t.Fatalf("active = %q, %v", active, err)
	}
	if previous, err := ReadPrevious(root); err != nil || previous != "v2.0.0" {
		t.Fatalf("previous = %q, %v", previous, err)
	}
}

func TestNormalizeVersion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in   string
		want string
		ok   bool
	}{
		{in: "0.1.13", want: "v0.1.13", ok: true},
		{in: "v0.1.13-rc.28 (commit)", want: "v0.1.13-rc.28", ok: true},
		{in: "dev", ok: false},
		{in: "../escape", ok: false},
	} {
		got, ok := NormalizeVersion(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("NormalizeVersion(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestLauncherEnvironmentRemovesRuntimeMarkersCaseInsensitively(t *testing.T) {
	t.Parallel()
	input := []string{
		"PATH=/bin",
		"CXP_RUNTIME=1",
		"cxp_runtime_root=/tmp/runtime",
		"Cxp_Runtime_Version=v1.2.3",
		"Cxp_Entry_Path=/tmp/cxp",
		"CXP_RUNTIME_DISABLE=1",
		"cxp_runtime_force=1",
		"KEEP=yes",
	}
	want := []string{"PATH=/bin", "KEEP=yes"}
	got := WithoutRuntimeMarkers(input)
	if !slices.Equal(got, want) {
		t.Fatalf("WithoutRuntimeMarkers = %#v, want %#v", got, want)
	}
	if launcher := LauncherEnvironment(input); !slices.Equal(launcher, want) {
		t.Fatalf("LauncherEnvironment = %#v, want %#v", launcher, want)
	}
}

func TestCurrentKeepsLaunchedVersionAfterConcurrentActivation(t *testing.T) {
	root := t.TempDir()
	if err := Activate(root, "v2.0.0"); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvRuntime, "1")
	t.Setenv(EnvRuntimeRoot, root)
	t.Setenv(EnvRuntimeVersion, "v1.0.0")
	t.Setenv(EnvEntryPath, filepath.Join(filepath.Dir(root), BinaryName(runtime.GOOS)))

	current, ok := Current()
	if !ok {
		t.Fatal("Current rejected a pinned runtime context")
	}
	if current.Version != "v1.0.0" {
		t.Fatalf("current version = %q, want the launched v1.0.0 rather than active v2.0.0", current.Version)
	}
	wantPath := VersionPath(root, "v1.0.0", runtime.GOOS)
	if current.RuntimePath != wantPath {
		t.Fatalf("current runtime path = %q, want %q", current.RuntimePath, wantPath)
	}
}

func TestShouldActivateEntryVersionDoesNotUndoSameBasePrerelease(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		entry  string
		active string
		want   bool
	}{
		{entry: "v0.1.14", active: "v0.1.14-rc.19", want: false},
		{entry: "v0.1.14", active: "v0.1.14-rc.1", want: false},
		{entry: "v0.1.14", active: "v0.1.13-rc.99", want: true},
		{entry: "v0.1.14-rc.20", active: "v0.1.14-rc.19", want: false},
		{entry: "v0.1.15", active: "v0.1.14", want: true},
	} {
		t.Run(tc.entry+"-over-"+tc.active, func(t *testing.T) {
			if got := shouldActivateEntryVersion(tc.entry, tc.active); got != tc.want {
				t.Fatalf("shouldActivateEntryVersion(%q, %q) = %v, want %v", tc.entry, tc.active, got, tc.want)
			}
		})
	}
}

func TestLaunchKeepsExplicitSameBasePrereleaseActive(t *testing.T) {
	// This test mocks the actual launch. Its entry-path assertion must not
	// inherit the source-test harness's runtime-dispatch disable marker.
	t.Setenv(EnvDisable, "")
	t.Setenv(EnvRuntime, "")
	dir := t.TempDir()
	entry := filepath.Join(dir, BinaryName(runtime.GOOS))
	writeExecutable(t, entry, "stable-entry")
	root := filepath.Join(dir, ".cxp-runtime")
	prerelease := filepath.Join(t.TempDir(), "prerelease")
	writeExecutable(t, prerelease, "prerelease-runtime")
	wantTarget, err := InstallVersion(root, prerelease, "v0.1.14-rc.19", runtime.GOOS, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := Activate(root, "v0.1.14-rc.19"); err != nil {
		t.Fatal(err)
	}

	oldExecutablePath := executablePath
	oldLaunchRuntime := launchRuntimeFn
	t.Cleanup(func() {
		executablePath = oldExecutablePath
		launchRuntimeFn = oldLaunchRuntime
	})
	executablePath = func() (string, error) { return entry, nil }
	var gotTarget string
	launchRuntimeFn = func(target string, _ []string, _ []string) (int, bool, error) {
		gotTarget = target
		return 0, true, nil
	}

	code, handled, err := Launch("v0.1.14", []string{entry, "--version"})
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 || !handled {
		t.Fatalf("Launch = code %d handled %v, want successful handled launch", code, handled)
	}
	if !sameRuntimeFile(t, gotTarget, wantTarget) {
		t.Fatalf("launched target = %q, want explicit active prerelease %q", gotTarget, wantTarget)
	}
	if active, err := ReadActive(root); err != nil || active != "v0.1.14-rc.19" {
		t.Fatalf("active runtime = %q, %v; stable entry must not reactivate itself", active, err)
	}
}

func sameRuntimeFile(t *testing.T, left string, right string) bool {
	t.Helper()
	leftInfo, leftErr := os.Stat(left)
	rightInfo, rightErr := os.Stat(right)
	if leftErr == nil && rightErr == nil {
		return os.SameFile(leftInfo, rightInfo)
	}
	leftResolved, leftResolveErr := filepath.EvalSymlinks(left)
	rightResolved, rightResolveErr := filepath.EvalSymlinks(right)
	if leftResolveErr == nil && rightResolveErr == nil {
		return filepath.Clean(leftResolved) == filepath.Clean(rightResolved)
	}
	return filepath.Clean(left) == filepath.Clean(right)
}

func TestInstallVersionAndActivate(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	source := filepath.Join(root, "legacy-entry")
	writeExecutable(t, source, "v1")

	target, err := InstallVersion(filepath.Join(root, ".cxp-runtime"), source, "v1.2.3", runtime.GOOS, runtime.GOOS == "linux")
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(target) != BinaryName(runtime.GOOS) {
		t.Fatalf("target = %q", target)
	}
	if err := Activate(filepath.Join(root, ".cxp-runtime"), "v1.2.3"); err != nil {
		t.Fatal(err)
	}
	active, err := ReadActive(filepath.Join(root, ".cxp-runtime"))
	if err != nil || active != "v1.2.3" {
		t.Fatalf("ReadActive = %q, %v", active, err)
	}
	if runtime.GOOS == "linux" {
		sourceInfo, _ := os.Stat(source)
		targetInfo, _ := os.Stat(target)
		if !os.SameFile(sourceInfo, targetInfo) {
			t.Fatal("initial Linux runtime should use a zero-copy hardlink")
		}
	} else {
		sourceInfo, _ := os.Stat(source)
		targetInfo, _ := os.Stat(target)
		if os.SameFile(sourceInfo, targetInfo) {
			t.Fatal("non-Linux runtime must use an independent file identity")
		}
	}
}

func TestInstallVersionRejectsDifferentImmutableContent(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), ".cxp-runtime")
	first := filepath.Join(t.TempDir(), "first")
	second := filepath.Join(t.TempDir(), "second")
	writeExecutable(t, first, "first")
	writeExecutable(t, second, "second")
	if _, err := InstallVersion(root, first, "v1.2.3", runtime.GOOS, false); err != nil {
		t.Fatal(err)
	}
	if _, err := InstallVersion(root, second, "v1.2.3", runtime.GOOS, false); err == nil {
		t.Fatal("expected immutable version conflict")
	}
}

func TestPublishDownloadedSwitchesOnlyAfterPublish(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), ".cxp-runtime")
	v1 := filepath.Join(t.TempDir(), "v1")
	writeExecutable(t, v1, "v1")
	if _, err := InstallVersion(root, v1, "v1.0.0", runtime.GOOS, false); err != nil {
		t.Fatal(err)
	}
	if err := Activate(root, "v1.0.0"); err != nil {
		t.Fatal(err)
	}
	candidate := filepath.Join(root, "candidate")
	writeExecutable(t, candidate, "v2")
	target, err := PublishDownloaded(root, candidate, "v2.0.0", runtime.GOOS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(target); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(candidate); !os.IsNotExist(err) {
		t.Fatalf("candidate still exists: %v", err)
	}
	active, err := ReadActive(root)
	if err != nil || active != "v2.0.0" {
		t.Fatalf("ReadActive = %q, %v", active, err)
	}
}

func TestEnsureStableEntryPreservesExistingUserSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics are covered by native Windows CI")
	}
	t.Parallel()
	dir := t.TempDir()
	source := filepath.Join(dir, "legacy")
	entry := filepath.Join(dir, "cxp")
	writeExecutable(t, source, "source")
	if err := os.Symlink("legacy", entry); err != nil {
		t.Fatal(err)
	}
	before, _ := os.Readlink(entry)
	if err := EnsureStableEntry(source, entry, runtime.GOOS); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Readlink(entry)
	if before != after {
		t.Fatalf("user symlink changed: %q -> %q", before, after)
	}
}

func TestEnsureStableEntryPreservesMultiHopUserSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink semantics are covered by native Windows CI")
	}
	t.Parallel()
	dir := t.TempDir()
	physical := filepath.Join(dir, "physical")
	hopDir := filepath.Join(dir, "hop")
	if err := os.MkdirAll(physical, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(hopDir, 0o755); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(physical, "legacy")
	writeExecutable(t, source, "source")
	secondHop := filepath.Join(hopDir, "second")
	entry := filepath.Join(dir, "cxp")
	if err := os.Symlink(source, secondHop); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("hop", "second"), entry); err != nil {
		t.Fatal(err)
	}
	entryBefore, _ := os.Readlink(entry)
	hopBefore, _ := os.Readlink(secondHop)
	if err := EnsureStableEntry(source, entry, runtime.GOOS); err != nil {
		t.Fatal(err)
	}
	entryAfter, _ := os.Readlink(entry)
	hopAfter, _ := os.Readlink(secondHop)
	if entryBefore != entryAfter || hopBefore != hopAfter {
		t.Fatalf("multi-hop user topology changed: entry %q -> %q, hop %q -> %q", entryBefore, entryAfter, hopBefore, hopAfter)
	}
}

func TestPublishDownloadedConcurrentSameVersionIsIdempotent(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), ".cxp-runtime")
	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		candidate := filepath.Join(t.TempDir(), fmt.Sprintf("candidate-%02d", i))
		writeExecutable(t, candidate, "identical-runtime")
		wg.Add(1)
		go func(path string) {
			defer wg.Done()
			_, err := PublishDownloaded(root, path, "v1.2.3", runtime.GOOS)
			errs <- err
		}(candidate)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	active, err := ReadActive(root)
	if err != nil || active != "v1.2.3" {
		t.Fatalf("ReadActive = %q, %v", active, err)
	}
	target := VersionPath(root, active, runtime.GOOS)
	data, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "identical-runtime" {
		t.Fatalf("published runtime = %q", data)
	}
}

func TestPublishDownloadedKeepsPreviousRuntimeAvailable(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), ".cxp-runtime")
	v1 := filepath.Join(t.TempDir(), "v1")
	v2 := filepath.Join(t.TempDir(), "v2")
	writeExecutable(t, v1, "v1")
	writeExecutable(t, v2, "v2")
	v1Target, err := PublishDownloaded(root, v1, "v1.0.0", runtime.GOOS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PublishDownloaded(root, v2, "v2.0.0", runtime.GOOS); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(v1Target)
	if err != nil {
		t.Fatalf("previous runtime disappeared after activation: %v", err)
	}
	if string(data) != "v1" {
		t.Fatalf("previous runtime changed after activation: %q", data)
	}
}

func TestCurrentRejectsUnsafeActive(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "active"), []byte("../escape\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvRuntime, "1")
	t.Setenv(EnvRuntimeRoot, root)
	t.Setenv(EnvRuntimeVersion, "")
	t.Setenv(EnvEntryPath, filepath.Join(root, BinaryName(runtime.GOOS)))
	if _, ok := Current(); ok {
		t.Fatal("unsafe active pointer was accepted")
	}
}

func writeExecutable(t *testing.T, path string, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestVersionPointerReadsLongPath(t *testing.T) {
	root := t.TempDir()
	for len(root) < 320 {
		root = filepath.Join(root, strings.Repeat("runtime-", 8))
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Activate(root, "v1.2.3"); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadActive(root); err != nil || got != "v1.2.3" {
		t.Fatalf("long pointer: %q %v", got, err)
	}
}

func BenchmarkReadNativeRuntimeSelection(b *testing.B) {
	root := b.TempDir()
	const version = "v0.1.22-rc.75"
	if err := Activate(root, version); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got, err := ReadActive(root); err != nil || got != version {
			b.Fatalf("pointer %q %v", got, err)
		}
	}
}

func TestLaunchRefusesUnmanagedImmutableRuntime(t *testing.T) {
	t.Setenv(EnvRuntime, "")
	t.Setenv(EnvDisable, "")
	root := filepath.Join(t.TempDir(), ".cxp-runtime")
	path := VersionPath(root, "v2.0.0", runtime.GOOS)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	writeExecutable(t, path, "immutable executable")
	original := executablePath
	executablePath = func() (string, error) { return path, nil }
	t.Cleanup(func() { executablePath = original })
	if _, handled, err := Launch("v2.0.0", []string{path}); !handled || err == nil || !strings.Contains(err.Error(), "immutable runtime") {
		t.Fatalf("direct immutable launch = %v / %v", handled, err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(path), ".cxp-runtime")); !os.IsNotExist(err) {
		t.Fatalf("nested runtime directory: %v", err)
	}
}
