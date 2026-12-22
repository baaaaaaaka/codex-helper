package update

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/helperruntime"
)

func TestCheckForUpdateAvailable(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v1.2.3"
	ver := "1.2.3"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}

	server := newReleaseServer(t, tag, asset, []byte("payload"))
	defer server.Close()

	restore := overrideGitHubBases(server.URL)
	defer restore()

	st := CheckForUpdate(context.Background(), CheckOptions{
		Repo:             "owner/name",
		InstalledVersion: "1.0.0",
		Timeout:          time.Second,
	})

	if !st.Supported {
		t.Fatalf("expected supported update check, got error=%q", st.Error)
	}
	if !st.UpdateAvailable {
		t.Fatalf("expected update available")
	}
	if st.RemoteVersion != ver {
		t.Fatalf("expected remote version %s, got %s", ver, st.RemoteVersion)
	}
	if st.RemoteTag != tag {
		t.Fatalf("expected remote tag %s, got %s", tag, st.RemoteTag)
	}
}

func TestCheckForUpdateUsesRedirectBeforeAPI(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v1.4.0"
	ver := "1.4.0"

	apiCalls := 0
	server := newRedirectReleaseServer(t, "owner/name", tag, &apiCalls)
	defer server.Close()

	restore := overrideGitHubBases(server.URL)
	defer restore()

	st := CheckForUpdate(context.Background(), CheckOptions{
		Repo:             "owner/name",
		InstalledVersion: "1.0.0",
		Timeout:          time.Second,
	})

	if !st.Supported {
		t.Fatalf("expected supported update check, got error=%q", st.Error)
	}
	if st.RemoteVersion != ver {
		t.Fatalf("expected remote version %s, got %s", ver, st.RemoteVersion)
	}
	if st.RemoteTag != tag {
		t.Fatalf("expected remote tag %s, got %s", tag, st.RemoteTag)
	}
	if apiCalls != 0 {
		t.Fatalf("expected redirect-first latest lookup to skip GitHub API, got %d API calls", apiCalls)
	}
}

func TestCheckForUpdateIncludePrereleaseTreatsStableSameVersionAsNewer(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v1.2.4"
	ver := "1.2.4"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	payload := []byte("stable-binary")
	server := newReleaseListServer(t, []testReleaseAsset{{Tag: tag, Asset: asset, Payload: payload, Prerelease: false}})
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	st := CheckForUpdate(context.Background(), CheckOptions{
		Repo:              "owner/name",
		InstalledVersion:  "1.2.4-rc.1",
		Timeout:           time.Second,
		IncludePrerelease: true,
	})
	if !st.Supported {
		t.Fatalf("expected supported update check, got error=%q", st.Error)
	}
	if !st.UpdateAvailable || st.RemoteVersion != "1.2.4" {
		t.Fatalf("status = %#v, want stable 1.2.4 newer than 1.2.4-rc.1", st)
	}
}

func TestCheckForUpdateStableLatestDoesNotDowngradeHigherPrerelease(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v1.2.9"
	ver := "1.2.9"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	payload := []byte("stable-binary")
	server := newReleaseServer(t, tag, asset, payload)
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	st := CheckForUpdate(context.Background(), CheckOptions{
		Repo:             "owner/name",
		InstalledVersion: "1.3.0-rc.1",
		Timeout:          time.Second,
	})
	if !st.Supported {
		t.Fatalf("expected supported update check, got error=%q", st.Error)
	}
	if st.UpdateAvailable || st.RemoteVersion != ver {
		t.Fatalf("status = %#v, want stable %s not newer than installed 1.3.0-rc.1", st, ver)
	}
}

func TestCheckForUpdateRejectsDev(t *testing.T) {
	st := CheckForUpdate(context.Background(), CheckOptions{InstalledVersion: "dev"})
	if st.Supported {
		t.Fatalf("expected unsupported when local version is dev")
	}
}

func TestCheckForUpdateUnknownLocalVersion(t *testing.T) {
	st := CheckForUpdate(context.Background(), CheckOptions{InstalledVersion: " "})
	if st.Supported {
		t.Fatalf("expected unsupported when local version unknown")
	}
	if !strings.Contains(st.Error, "unknown local version") {
		t.Fatalf("expected unknown local version error, got %q", st.Error)
	}
}

func TestResolveInstallPathUsesStableSiblingForNFSSillyRename(t *testing.T) {
	t.Setenv(EnvInstallDir, "")
	prevExecutablePath := executablePath
	t.Cleanup(func() { executablePath = prevExecutablePath })

	dir := t.TempDir()
	stable := filepath.Join(dir, binaryName())
	if err := os.WriteFile(stable, []byte("stable"), 0o755); err != nil {
		t.Fatalf("write stable binary: %v", err)
	}
	running := filepath.Join(dir, ".nfs802014de01c482a800000492")
	executablePath = func() (string, error) {
		return running, nil
	}

	got, err := ResolveInstallPath("")
	if err != nil {
		t.Fatalf("ResolveInstallPath error: %v", err)
	}
	if got != stable {
		t.Fatalf("ResolveInstallPath = %q, want stable sibling %q", got, stable)
	}
}

func TestResolveInstallPathFallsBackToStableArgv0Last(t *testing.T) {
	t.Setenv(EnvInstallDir, "")
	prevExecutablePath := executablePath
	prevArgv0Path := argv0Path
	t.Cleanup(func() {
		executablePath = prevExecutablePath
		argv0Path = prevArgv0Path
	})

	dir := t.TempDir()
	stable := filepath.Join(dir, binaryName())
	if err := os.WriteFile(stable, []byte("stable"), 0o755); err != nil {
		t.Fatalf("write stable binary: %v", err)
	}
	executablePath = func() (string, error) {
		return filepath.Join(t.TempDir(), ".nfs802014de01c482a800000492"), nil
	}
	argv0Path = func() string { return stable }

	got, err := ResolveInstallPath("")
	if err != nil {
		t.Fatalf("ResolveInstallPath error: %v", err)
	}
	if got != stable {
		t.Fatalf("ResolveInstallPath = %q, want argv0 stable %q", got, stable)
	}
}

func TestResolveInstallPathUsesExactEnvInstallPathBeforeLegacyDir(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, "exact-helper")
	legacyDir := filepath.Join(dir, "legacy")
	t.Setenv(EnvInstallPath, envPath)
	t.Setenv(EnvInstallDir, legacyDir)

	got, err := ResolveInstallPath("")
	if err != nil {
		t.Fatalf("ResolveInstallPath error: %v", err)
	}
	if got != envPath {
		t.Fatalf("ResolveInstallPath = %q, want exact env path %q", got, envPath)
	}
}

func TestResolveInstallPathMapsEnvCXPShimToManagedSibling(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, "cxp")
	want := filepath.Join(dir, binaryName())
	t.Setenv(EnvInstallPath, envPath)
	t.Setenv(EnvInstallDir, "")

	got, err := ResolveInstallPath("")
	if err != nil {
		t.Fatalf("ResolveInstallPath error: %v", err)
	}
	if got != want {
		t.Fatalf("ResolveInstallPath = %q, want managed sibling %q", got, want)
	}
}

func TestResolveInstallPathMapsCurrentCXPEntrypointToManagedSibling(t *testing.T) {
	t.Setenv(EnvInstallDir, "")
	prevExecutablePath := executablePath
	prevArgv0Path := argv0Path
	t.Cleanup(func() {
		executablePath = prevExecutablePath
		argv0Path = prevArgv0Path
	})

	dir := t.TempDir()
	cxp := filepath.Join(dir, "cxp")
	want := filepath.Join(dir, binaryName())
	executablePath = func() (string, error) { return cxp, nil }
	argv0Path = func() string { return cxp }

	got, err := ResolveInstallPath("")
	if err != nil {
		t.Fatalf("ResolveInstallPath error: %v", err)
	}
	if got != want {
		t.Fatalf("ResolveInstallPath = %q, want managed sibling %q", got, want)
	}
}

func TestResolveInstallPathRejectsExplicitNFSSillyRename(t *testing.T) {
	dir := t.TempDir()
	stable := filepath.Join(dir, binaryName())
	if err := os.WriteFile(stable, []byte("stable"), 0o755); err != nil {
		t.Fatalf("write stable binary: %v", err)
	}
	running := filepath.Join(dir, ".nfs802014de01c482a800000492")
	_, err := ResolveInstallPath(running)
	if err == nil || !strings.Contains(err.Error(), "transient") {
		t.Fatalf("ResolveInstallPath explicit .nfs error = %v, want transient rejection", err)
	}
}

func TestStableInstallPathKeepsNFSSillyRenameWhenSiblingMissing(t *testing.T) {
	running := filepath.Join(t.TempDir(), ".nfs802014de01c482a800000492")
	if got := StableInstallPathFromExecutable(running); got != running {
		t.Fatalf("StableInstallPathFromExecutable = %q, want original %q", got, running)
	}
}

func TestPerformUpdateExplicitVersion(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v1.2.3"
	ver := "1.2.3"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	payload := []byte("binary-payload")

	server := newReleaseServer(t, tag, asset, payload)
	defer server.Close()

	restore := overrideGitHubBases(server.URL)
	defer restore()

	tmpDir := t.TempDir()
	dest := filepath.Join(tmpDir, "codex-proxy")
	if err := os.WriteFile(dest, []byte("old"), 0o755); err != nil {
		t.Fatalf("write dest: %v", err)
	}

	res, err := PerformUpdate(context.Background(), UpdateOptions{
		Repo:        "owner/name",
		Version:     tag,
		InstallPath: dest,
		Timeout:     time.Second,
	})
	if err != nil {
		t.Fatalf("PerformUpdate error: %v", err)
	}
	if res.Version != ver {
		t.Fatalf("expected version %s, got %s", ver, res.Version)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("expected payload to be installed")
	}
}

func TestPerformUpdatePublishesImmutableRuntimeAndSwitchesActive(t *testing.T) {
	requireRuntimeAsset(t)
	if runtime.GOOS == "windows" {
		t.Skip("POSIX protocol fixture; native update covered by boot E2E")
	}
	tag := "v1.2.6"
	ver := "1.2.6"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("#!/bin/sh\nif [ \"${1-}\" = \"--cxp-boot-protocol\" ]; then echo 2; else echo \"cxp version 1.2.6\"; fi\n")
	server := newReleaseServer(t, tag, asset, payload)
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	base := t.TempDir()
	root := filepath.Join(base, ".cxp-runtime")
	entry := filepath.Join(base, helperruntime.BinaryName(runtime.GOOS))
	stableEntry := []byte("#!/bin/sh\nif [ \"${1-}\" = \"--cxp-boot-protocol\" ]; then echo 2; else echo \"cxp version 1.2.5\"; fi\n")
	if err := os.WriteFile(entry, stableEntry, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := helperruntime.InstallVersion(root, entry, "v1.2.5", runtime.GOOS, false); err != nil {
		t.Fatal(err)
	}
	if err := helperruntime.Activate(root, "v1.2.5"); err != nil {
		t.Fatal(err)
	}
	res, err := PerformUpdate(context.Background(), UpdateOptions{
		Repo:             "owner/name",
		Version:          tag,
		Timeout:          time.Second,
		RuntimeRoot:      root,
		RuntimeEntryPath: entry,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.RuntimeActivated || res.InstallPath != entry {
		t.Fatalf("result = %#v", res)
	}
	wantRuntime := helperruntime.VersionPath(root, tag, runtime.GOOS)
	if res.RuntimePath != wantRuntime {
		t.Fatalf("runtime path = %q, want %q", res.RuntimePath, wantRuntime)
	}
	got, err := os.ReadFile(wantRuntime)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("runtime payload = %q, %v", got, err)
	}
	active, err := helperruntime.ReadActive(root)
	if err != nil || active != tag {
		t.Fatalf("active = %q, %v", active, err)
	}
	entryData, err := os.ReadFile(entry)
	if err != nil || string(entryData) != string(stableEntry) {
		t.Fatalf("stable entry changed: %q, %v", entryData, err)
	}
}

func TestPerformUpdateDelegatesManagedTransitionToCandidate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell candidate fixture is POSIX-only")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("synthetic candidate uses Python SQLite fixture")
	}
	tag := "v0.1.25-rc.36"
	ver := "0.1.25-rc.36"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	root := filepath.Join(base, ".cxp-runtime")
	entry := filepath.Join(base, helperruntime.BinaryName(runtime.GOOS))
	runtimePath := helperruntime.VersionPath(root, tag, runtime.GOOS)
	marker := filepath.Join(base, "candidate-applied")
	payload := []byte(fmt.Sprintf(`#!/bin/sh
set -eu
case "${1-}" in
  --cxp-boot-protocol) echo 2 ;;
  --version) echo 'codex-proxy version %s' ;;
  __internal-update-apply)
    mkdir -p %q
    cp "$0" %q
    chmod 700 %q
    : >%q
    python3 - "$@" <<'PYFIXTURE'
import json, pathlib, sqlite3, sys
args = dict(arg[2:].split("=",1) for arg in sys.argv[2:])
assert args["protocol"] == "2"
with sqlite3.connect(pathlib.Path(args["state-db"]).as_uri()+"?mode=ro", uri=True) as db:
    request = db.execute("SELECT target_version,runtime_root,entry_path FROM update_invocations WHERE request_id=?", (args["request-id"],)).fetchone()
assert request is not None
version, root, entry = request
version = "v" + version.lstrip("v")
with sqlite3.connect(pathlib.Path(root)/"boot.sqlite") as db:
    generation, good = db.execute("SELECT generation,good FROM boot WHERE id=1").fetchone()
    db.execute("UPDATE boot SET generation=?,previous=?,good=? WHERE id=1", (str(int(generation)+1),good,version))
print(json.dumps(dict(version=version.lstrip("v"),runtime_path=str(pathlib.Path(root)/"versions"/version/"cxp"),entry_path=entry,restart_required=False)))
PYFIXTURE
    ;;
  *) exit 2 ;;
esac
`, ver, filepath.Dir(runtimePath), runtimePath, runtimePath, marker))
	server := newReleaseServer(t, tag, asset, payload)
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()
	if err := os.WriteFile(entry, []byte("#!/bin/sh\ncase \"$1\" in\n--cxp-boot-protocol) echo 2;;\n--version) echo 'codex-proxy version 0.1.25-rc.35';;\n*) exit 2;;\nesac\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := helperruntime.Activate(root, "v0.1.25-rc.35"); err != nil {
		t.Fatal(err)
	}
	res, err := PerformUpdate(context.Background(), UpdateOptions{
		Repo:                "owner/name",
		Version:             tag,
		Timeout:             5 * time.Second,
		ValidateBinary:      true,
		RuntimeRoot:         root,
		RuntimeEntryPath:    entry,
		CandidateOwnedApply: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.RuntimeActivated || res.RuntimePath != runtimePath || res.InstallPath != entry {
		t.Fatalf("result = %#v", res)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("candidate apply marker: %v", err)
	}
}

func TestPerformUpdateUsesStableInstallTargetForTransientRuntimePath(t *testing.T) {
	requireRuntimeAsset(t)
	t.Setenv(EnvInstallDir, "")
	tag := "v1.2.5"
	ver := "1.2.5"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	payload := []byte("binary-payload")
	server := newReleaseServer(t, tag, asset, payload)
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	prevExecutablePath := executablePath
	prevArgv0Path := argv0Path
	t.Cleanup(func() {
		executablePath = prevExecutablePath
		argv0Path = prevArgv0Path
	})

	tmpDir := t.TempDir()
	dest := filepath.Join(tmpDir, binaryName())
	if err := os.WriteFile(dest, []byte("old"), 0o755); err != nil {
		t.Fatalf("write dest: %v", err)
	}
	raw := filepath.Join(tmpDir, ".nfs802014de01c482a800000492")
	executablePath = func() (string, error) { return raw, nil }
	argv0Path = func() string { return "" }

	res, err := PerformUpdate(context.Background(), UpdateOptions{
		Repo:    "owner/name",
		Version: tag,
		Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("PerformUpdate error: %v", err)
	}
	if res.InstallPath != dest {
		t.Fatalf("install path = %q, want stable %q", res.InstallPath, dest)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("expected payload to be installed at stable target, got %q", got)
	}
	if _, err := os.Stat(raw); !os.IsNotExist(err) {
		t.Fatalf("transient raw path should not be created or replaced, stat err=%v", err)
	}
}

func TestPerformUpdateChecksumMismatch(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v2.0.0"
	ver := "2.0.0"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	payload := []byte("binary-payload")

	server := newReleaseServerWithChecksum(t, tag, asset, payload, strings.Repeat("0", 64))
	defer server.Close()

	restore := overrideGitHubBases(server.URL)
	defer restore()

	dest := filepath.Join(t.TempDir(), "codex-proxy")
	_, err = PerformUpdate(context.Background(), UpdateOptions{
		Repo:        "owner/name",
		Version:     tag,
		InstallPath: dest,
		Timeout:     time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch error, got %v", err)
	}
}

func TestPerformUpdateKeepsCustomRepoCompatibilityWhenChecksumAssetIsMissing(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v2.0.1"
	ver := "2.0.1"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("binary-payload")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/checksums.txt"):
			_, _ = fmt.Fprintln(w, strings.Repeat("a", 64)+"  another-asset")
		case strings.Contains(r.URL.Path, "/"+asset):
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	dest := filepath.Join(t.TempDir(), "codex-proxy")
	res, err := PerformUpdate(context.Background(), UpdateOptions{
		Repo:        "owner/name",
		Version:     tag,
		InstallPath: dest,
		Timeout:     time.Second,
	})
	if err != nil {
		t.Fatalf("missing optional checksum rejected custom repository update: %v", err)
	}
	if res.InstallPath != dest {
		t.Fatalf("install path = %q, want %q", res.InstallPath, dest)
	}
	got, readErr := os.ReadFile(dest)
	if readErr != nil || string(got) != string(payload) {
		t.Fatalf("installed payload = %q, %v", got, readErr)
	}
}

func TestPerformUpdateValidateBinaryRejectsInvalidPayload(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v2.1.0"
	ver := "2.1.0"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	server := newReleaseServer(t, tag, asset, []byte("not a helper binary"))
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	dest := filepath.Join(t.TempDir(), binaryName())
	if err := os.WriteFile(dest, []byte("old"), 0o755); err != nil {
		t.Fatalf("write dest: %v", err)
	}
	_, err = PerformUpdate(context.Background(), UpdateOptions{
		Repo:           "owner/name",
		Version:        tag,
		InstallPath:    dest,
		Timeout:        time.Second,
		ValidateBinary: true,
	})
	if err == nil || !strings.Contains(err.Error(), "validate downloaded binary") {
		t.Fatalf("expected validation error, got %v", err)
	}
	got, readErr := os.ReadFile(dest)
	if readErr != nil {
		t.Fatalf("read dest: %v", readErr)
	}
	if string(got) != "old" {
		t.Fatalf("dest was replaced despite validation failure: %q", got)
	}
}

func TestValidateDownloadedBinaryRejectsRCWhenFinalRequested(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script validation fixture is POSIX-only")
	}
	path := filepath.Join(t.TempDir(), "codex-proxy")
	if err := os.WriteFile(path, []byte("#!/bin/sh\necho 'codex-proxy version 0.1.0-rc.133 (abc) 2026-05-13T00:00:00Z'\n"), 0o700); err != nil {
		t.Fatalf("write validation fixture: %v", err)
	}
	err := validateDownloadedBinary(context.Background(), path, "v0.1.0", time.Second)
	if err == nil {
		t.Fatal("validateDownloadedBinary accepted rc output for final target")
	}
	if !strings.Contains(err.Error(), `parsed as "0.1.0-rc.133"`) || !strings.Contains(err.Error(), `want "0.1.0"`) {
		t.Fatalf("validation error = %v, want parsed exact-version mismatch", err)
	}
}

func TestValidateDownloadedBinaryCleansInheritedRuntimeEnvironment(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell-script validation fixture is POSIX-only")
	}
	t.Setenv(helperruntime.EnvRuntime, "1")
	t.Setenv(helperruntime.EnvRuntimeRoot, "/stale/root")
	t.Setenv(helperruntime.EnvRuntimeVersion, "v0.0.1")
	t.Setenv(helperruntime.EnvEntryPath, "/stale/cxp")
	t.Setenv(helperruntime.EnvDisable, "stale")
	t.Setenv(helperruntime.EnvForce, "1")
	path := filepath.Join(t.TempDir(), "codex-proxy")
	script := "#!/bin/sh\n" +
		"test \"${CXP_RUNTIME-}${CXP_RUNTIME_ROOT-}${CXP_RUNTIME_VERSION-}${CXP_ENTRY_PATH-}${CXP_RUNTIME_FORCE-}\" = \"\" || exit 30\n" +
		"test \"${CXP_RUNTIME_DISABLE-}\" = \"1\" || exit 31\n" +
		"echo 'codex-proxy version 2.2.0'\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := validateDownloadedBinary(context.Background(), path, "v2.2.0", time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestPerformUpdateLatest(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v3.1.0"
	ver := "3.1.0"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}
	payload := []byte("latest-binary")

	server := newReleaseServer(t, tag, asset, payload)
	defer server.Close()

	restore := overrideGitHubBases(server.URL)
	defer restore()

	dest := filepath.Join(t.TempDir(), "codex-proxy")
	_, err = PerformUpdate(context.Background(), UpdateOptions{
		Repo:        "owner/name",
		Version:     "latest",
		InstallPath: dest,
		Timeout:     time.Second,
	})
	if err != nil {
		t.Fatalf("PerformUpdate latest error: %v", err)
	}
}

func TestPerformUpdateLatestIncludePrerelease(t *testing.T) {
	requireRuntimeAsset(t)
	stableVer := "3.1.0"
	stableAsset, err := assetName(stableVer, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName stable error: %v", err)
	}
	preTag := "v3.2.0-rc.10"
	preVer := "3.2.0-rc.10"
	preAsset, err := assetName(preVer, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName prerelease error: %v", err)
	}
	payload := []byte("latest-prerelease-binary")
	server := newReleaseListServer(t, []testReleaseAsset{
		{Tag: "v" + stableVer, Asset: stableAsset, Payload: []byte("stable-binary"), Prerelease: false},
		{Tag: preTag, Asset: preAsset, Payload: payload, Prerelease: true},
	})
	defer server.Close()
	restore := overrideGitHubBases(server.URL)
	defer restore()

	dest := filepath.Join(t.TempDir(), "codex-proxy")
	res, err := PerformUpdate(context.Background(), UpdateOptions{
		Repo:              "owner/name",
		Version:           "latest",
		InstallPath:       dest,
		Timeout:           time.Second,
		IncludePrerelease: true,
	})
	if err != nil {
		t.Fatalf("PerformUpdate latest prerelease error: %v", err)
	}
	if res.Version != preVer {
		t.Fatalf("result version = %q, want %s", res.Version, preVer)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("installed payload = %q, want prerelease payload", got)
	}
}

func TestPerformUpdateInvalidVersion(t *testing.T) {
	_, err := PerformUpdate(context.Background(), UpdateOptions{
		Version: "v",
	})
	if err == nil || !strings.Contains(err.Error(), "invalid version") {
		t.Fatalf("expected invalid version error, got %v", err)
	}
}

func TestPerformUpdateDownloadFailure(t *testing.T) {
	requireRuntimeAsset(t)
	tag := "v9.9.9"
	ver := "9.9.9"
	asset, err := assetName(ver, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		t.Fatalf("assetName error: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/checksums.txt"):
			_, _ = fmt.Fprintf(w, "%s  %s\n", strings.Repeat("0", 64), asset)
		case strings.Contains(r.URL.Path, "/"+asset):
			http.Error(w, "nope", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	restore := overrideGitHubBases(server.URL)
	defer restore()

	dest := filepath.Join(t.TempDir(), "codex-proxy")
	_, err = PerformUpdate(context.Background(), UpdateOptions{
		Repo:        "owner/name",
		Version:     tag,
		InstallPath: dest,
		Timeout:     time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "download failed") {
		t.Fatalf("expected download failed error, got %v", err)
	}
}

func TestAssetNameErrors(t *testing.T) {
	if _, err := assetName("1.0.0", "solaris", "amd64"); err == nil {
		t.Fatalf("expected error for unsupported os")
	}
	if _, err := assetName("1.0.0", "linux", "arm64"); err == nil {
		t.Fatalf("expected error for linux arm64 asset")
	}
}

func requireRuntimeAsset(t *testing.T) {
	t.Helper()
	if _, err := assetName("1.0.0", runtime.GOOS, runtime.GOARCH); err != nil {
		t.Skipf("runtime asset unsupported: %v", err)
	}
}

func newReleaseServer(t *testing.T, tag, asset string, payload []byte) *httptest.Server {
	sum := sha256.Sum256(payload)
	checksum := hex.EncodeToString(sum[:])
	return newReleaseServerWithChecksum(t, tag, asset, payload, checksum)
}

func newReleaseServerWithChecksum(t *testing.T, tag, asset string, payload []byte, checksum string) *httptest.Server {
	t.Helper()
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/releases/latest"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"tag_name": "%s"}`, tag)
		case strings.Contains(r.URL.Path, "/checksums.txt"):
			w.Header().Set("Content-Type", "text/plain")
			_, _ = fmt.Fprintf(w, "%s  %s\n", checksum, asset)
		case strings.HasSuffix(r.URL.Path, "/"+asset) || strings.Contains(r.URL.Path, "/"+asset):
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}
	return httptest.NewServer(http.HandlerFunc(handler))
}

type testReleaseAsset struct {
	Tag        string
	Asset      string
	Payload    []byte
	Prerelease bool
}

func newReleaseListServer(t *testing.T, releases []testReleaseAsset) *httptest.Server {
	t.Helper()
	payloadByAsset := make(map[string][]byte)
	checksumByAsset := make(map[string]string)
	for _, rel := range releases {
		payloadByAsset[rel.Asset] = rel.Payload
		sum := sha256.Sum256(rel.Payload)
		checksumByAsset[rel.Asset] = hex.EncodeToString(sum[:])
	}
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/repos/") && strings.Contains(r.URL.Path, "/releases"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `[`)
			for i, rel := range releases {
				if i > 0 {
					_, _ = fmt.Fprint(w, `,`)
				}
				_, _ = fmt.Fprintf(w, `{"tag_name":%q,"prerelease":%t,"published_at":"2026-05-04T00:00:00Z","assets":[{"name":%q}]}`, rel.Tag, rel.Prerelease, rel.Asset)
			}
			_, _ = fmt.Fprint(w, `]`)
		case strings.Contains(r.URL.Path, "/checksums.txt"):
			w.Header().Set("Content-Type", "text/plain")
			for _, rel := range releases {
				_, _ = fmt.Fprintf(w, "%s  %s\n", checksumByAsset[rel.Asset], rel.Asset)
			}
		default:
			for asset, payload := range payloadByAsset {
				if strings.HasSuffix(r.URL.Path, "/"+asset) || strings.Contains(r.URL.Path, "/"+asset) {
					w.Header().Set("Content-Type", "application/octet-stream")
					_, _ = w.Write(payload)
					return
				}
			}
			http.NotFound(w, r)
		}
	}
	return httptest.NewServer(http.HandlerFunc(handler))
}

func newRedirectReleaseServer(t *testing.T, repo, tag string, apiCalls *int) *httptest.Server {
	t.Helper()
	tagPath := "/" + repo + "/releases/tag/" + tag
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/repos/") && strings.Contains(r.URL.Path, "/releases/latest"):
			if apiCalls != nil {
				*apiCalls = *apiCalls + 1
			}
			http.Error(w, "api unavailable", http.StatusServiceUnavailable)
		case strings.Contains(r.URL.Path, "/releases/latest"):
			w.Header().Set("Location", tagPath)
			w.WriteHeader(http.StatusFound)
		case strings.Contains(r.URL.Path, tagPath):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		default:
			http.NotFound(w, r)
		}
	}
	return httptest.NewServer(http.HandlerFunc(handler))
}

func overrideGitHubBases(base string) func() {
	prevAPI := githubAPIBase
	prevRelease := githubReleaseBase
	githubAPIBase = base
	githubReleaseBase = base
	return func() {
		githubAPIBase = prevAPI
		githubReleaseBase = prevRelease
	}
}
