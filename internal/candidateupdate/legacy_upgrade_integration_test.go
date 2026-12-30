//go:build cxp_boot_e2e

package candidateupdate

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
	"github.com/baaaaaaaka/codex-helper/internal/helperpath"
	"github.com/baaaaaaaka/codex-helper/internal/helperruntime"
)

func legacyEnvironment(t *testing.T) string {
	t.Helper()
	fixture := os.Getenv("CXP_LEGACY_FIXTURE")
	if fixture == "" {
		t.Fatal("CXP_LEGACY_FIXTURE is required; use scripts/ci/test_legacy_upgrade.sh")
	}
	caches, err := exec.Command("go", "env", "GOMODCACHE", "GOCACHE").Output()
	if err != nil {
		t.Fatal(err)
	}
	paths := strings.Split(strings.TrimSpace(strings.ReplaceAll(string(caches), "\r\n", "\n")), "\n")
	if len(paths) != 2 {
		t.Fatalf("cache paths %q", caches)
	}
	t.Setenv("GOMODCACHE", paths[0])
	t.Setenv("GOCACHE", paths[1])
	home := t.TempDir()
	for key, value := range map[string]string{"HOME": home, "USERPROFILE": home, "APPDATA": filepath.Join(home, "AppData", "Roaming"), "LOCALAPPDATA": filepath.Join(home, "AppData", "Local"), "XDG_CONFIG_HOME": filepath.Join(home, "config"), "XDG_STATE_HOME": filepath.Join(home, "state"), "XDG_CACHE_HOME": filepath.Join(home, "cache"), "CODEX_HOME": filepath.Join(home, ".codex"), "CXP_AUTO_UPDATE": "0", "CODEX_PROXY_SKIP_BUILTIN_SKILLS": "1"} {
		t.Setenv(key, value)
	}
	return fixture
}

func buildUpgradeCandidate(t *testing.T, version string) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), helperruntime.BinaryName(runtime.GOOS))
	cmd := exec.Command("go", "build", "-trimpath", "-ldflags", "-X github.com/baaaaaaaka/codex-helper/internal/cli.version="+version, "-o", binary, "../../cmd/codex-proxy")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	return binary
}

func runUpgradeCLI(t *testing.T, binary string, allowFailure bool, args ...string) []byte {
	t.Helper()
	env := append(helperruntime.WithoutRuntimeMarkers(os.Environ()), helperruntime.EnvForce+"=1")
	return runUpgradeCLIWithEnv(t, binary, env, allowFailure, args...)
}

func runUpgradeCLIWithEnv(t *testing.T, binary string, env []string, allowFailure bool, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil || (err != nil && !allowFailure) {
		t.Fatalf("%s %v: %v %s", binary, args, err, out)
	}
	return out
}

func copyUpgradeBinary(t *testing.T, source, target string) {
	t.Helper()
	b, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(target, b, 0755); err != nil {
		t.Fatal(err)
	}
}

func TestCandidateLegacyOriginalUpdaterCompletesSQLiteCutover(t *testing.T) {
	fixture := legacyEnvironment(t)
	candidate := buildUpgradeCandidate(t, "v9.99.0")
	b, err := os.ReadFile(candidate)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(b)
	asset := "codex-proxy_9.99.0_" + runtime.GOOS + "_" + runtime.GOARCH
	if runtime.GOOS == "windows" {
		asset += ".exe"
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch filepath.Base(r.URL.Path) {
		case asset:
			w.Write(b)
		case "checksums.txt":
			fmt.Fprintf(w, "%x  %s\n", digest, asset)
		default:
			t.Errorf("unexpected download %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("CXP_LEGACY_RELEASE_ORIGIN", server.URL)
	nativeFixture := os.Getenv("CXP_SAFE_NATIVE_FIXTURE")
	unsafeFixture := os.Getenv("CXP_NATIVE_FIXTURE")
	if nativeFixture == "" || unsafeFixture == "" {
		t.Fatal("CXP_SAFE_NATIVE_FIXTURE and CXP_NATIVE_FIXTURE are required; use scripts/ci/test_legacy_upgrade.sh")
	}
	for _, tc := range []struct {
		name, source, version string
		safeBoot, native      bool
		refresh               bool
	}{
		{"legacy-active", fixture, "v0.1.22-rc.96", false, false, false},
		{"protocol-one", fixture, "v0.1.22-rc.96", true, false, false},
		{"native-predecessor", nativeFixture, "v0.1.23-rc.44", false, true, false},
		{"unsafe-native-predecessor", unsafeFixture, "v0.1.22-rc.104", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.safeBoot {
				t.Setenv("CODEX_PROXY_SKIP_BUILTIN_SKILLS", "")
			}
			dir := t.TempDir()
			entry := filepath.Join(dir, helperruntime.BinaryName(runtime.GOOS))
			root := filepath.Join(dir, ".cxp-runtime")
			copyUpgradeBinary(t, tc.source, entry)
			originalEntry, statErr := os.Stat(entry)
			if statErr != nil {
				t.Fatal(statErr)
			}
			out := runUpgradeCLI(t, entry, false, "--version")
			if !strings.Contains(string(out), strings.TrimPrefix(tc.version, "v")) {
				t.Fatal(string(out))
			}
			if tc.safeBoot {
				if err := os.WriteFile(filepath.Join(root, "boot.json"), []byte(`{"schema":1,"generation":8,"good":"v0.1.22-rc.96"}`), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.native {
				runUpgradeCLI(t, entry, false, "--cxp-install-bootstrap", "--target", entry)
			}
			config := filepath.Join(dir, "config.json")
			raw := []byte(`{"version":6,"minReader":1,"runtimeGeneration":1,"profiles":[{"id":"preserved","name":"preserved-profile","sshArgs":[]}],"instances":[]}`)
			if err := os.WriteFile(config, raw, 0600); err != nil {
				t.Fatal(err)
			}
			var held *exec.Cmd
			var release io.WriteCloser
			if runtime.GOOS == "windows" && tc.safeBoot {
				held = exec.Command(entry, "__fixture-hold-entry")
				held.Env = helperruntime.WithoutRuntimeMarkers(os.Environ())
				release, err = held.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
				ready, pipeErr := held.StdoutPipe()
				if pipeErr != nil {
					t.Fatal(pipeErr)
				}
				if err = held.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { release.Close(); held.Process.Kill() })
				if line, err := bufio.NewReader(ready).ReadString('\n'); err != nil || line != "mapped\n" {
					t.Fatal("hold entry did not map", line, err)
				}
			}
			args := []string{"--config", config, "upgrade", "--repo", "baaaaaaaka/codex-helper", "--version", "v9.99.0", "--install-path", entry}
			if tc.refresh && runtime.GOOS == "windows" {
				// Exercise the historical caller with its regular runtime
				// identity while leaving the physical image free to replace.
				env := append(helperruntime.WithoutRuntimeMarkers(os.Environ()),
					helperruntime.EnvRuntime+"=1", helperruntime.EnvRuntimeRoot+"="+root,
					helperruntime.EnvRuntimeVersion+"="+tc.version, helperruntime.EnvEntryPath+"="+entry)
				runUpgradeCLIWithEnv(t, helperruntime.VersionPath(root, tc.version, runtime.GOOS), env, false, args...)
			} else {
				runUpgradeCLI(t, entry, false, args...)
			}
			if _, err := os.Stat(filepath.Join(root, helperruntime.BootFile)); !tc.native && !os.IsNotExist(err) {
				t.Fatalf("native admission preceded old caller's final writes: %v", err)
			}
			core := filepath.Join(dir, "core.sqlite")
			if !tc.native {
				runUpgradeCLI(t, fixture, false, "__fixture-last-core-write", core)
			}
			runUpgradeCLI(t, entry, false, "--config", config, "proxy", "prune")
			boot, err := helperruntime.ReadBoot(root)
			previous := ""
			if tc.native {
				previous = tc.version
			}
			if err != nil || boot.Good != "v9.99.0" || boot.Previous != previous {
				t.Fatalf("boot %+v %v", boot, err)
			}
			if !tc.native {
				s, err := store.Open(core)
				if err != nil {
					t.Fatal(err)
				}
				err = s.Read(func(tx *store.Tx) error {
					pending, ok, err := tx.UpdatePending()
					if err == nil && (!ok || pending.Tag != "v9.99.0" || pending.From != "v0.1.22-rc.96") {
						return fmt.Errorf("last old-core write lost: %+v %v", pending, ok)
					}
					return err
				})
				s.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			if held != nil {
				// Native admission must work while a different terminal/service
				// still maps the old image. Repeated calls reuse one worker.
				for repeat := 0; repeat < 3; repeat++ {
					runUpgradeCLI(t, entry, false, "--config", config, "proxy", "prune")
				}
				if got, _ := fileSHA256(entry); got == hex.EncodeToString(digest[:]) {
					t.Fatal("mapped entry unexpectedly overwritten")
				}
				if _, err := migrationPending(root); err != nil {
					t.Fatal("lost migration while launcher still mapped", err)
				}
				release.Close()
				if err := held.Wait(); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.native {
				// Allow quiescence: launching the old image on every poll
				// would keep creating the mappings the Windows worker awaits.
				// Metadata avoids read handles racing its atomic replacement;
				// exact bytes are checked below after normal CLI cleanup.
				deadline := time.Now().Add(15 * time.Second)
				for {
					now, statErr := os.Stat(entry)
					if statErr != nil && !deferUpgradeEntry(statErr) {
						t.Fatal(statErr)
					}
					if statErr == nil && (now.Size() != originalEntry.Size() || !now.ModTime().Equal(originalEntry.ModTime())) {
						break
					}
					if time.Now().After(deadline) {
						log, _ := os.ReadFile(filepath.Join(root, "bootstrap-migration.log"))
						t.Fatalf("physical bootstrap did not converge after launcher exit; worker: %s", log)
					}
					time.Sleep(100 * time.Millisecond)
				}
				runUpgradeCLI(t, entry, false, "--config", config, "proxy", "prune")
			}
			if _, err := os.Stat(filepath.Join(root, "active")); !os.IsNotExist(err) {
				t.Fatal("migration cleanup did not converge", err)
			}
			wantHash := hex.EncodeToString(digest[:])
			if tc.native && !tc.refresh {
				wantHash, err = fileSHA256(tc.source)
				if err != nil {
					t.Fatal(err)
				}
			}
			if got, err := fileSHA256(entry); err != nil || got != wantHash {
				t.Fatalf("physical entry %s %v", got, err)
			}
			if _, err := migrationPending(root); !os.IsNotExist(err) {
				t.Fatalf("migration receipt retained: %v", err)
			}
			if !tc.native {
				// Simulate a crash after receipt deletion, before scalar cleanup.
				if err := os.WriteFile(filepath.Join(root, "active"), []byte("v9.99.0\n"), 0600); err != nil {
					t.Fatal(err)
				}
				runUpgradeCLI(t, entry, false, "--config", config, "proxy", "prune")
				if _, err := os.Stat(filepath.Join(root, "active")); !os.IsNotExist(err) {
					t.Fatal("orphan forwarding receipt retained", err)
				}
			}
			if tc.safeBoot {
				if _, err := os.Stat(filepath.Join(os.Getenv("HOME"), ".agents", "skills", "cxp", "SKILL.md")); err != nil {
					t.Fatal("deferred builtin refresh was lost", err)
				}
			}
			if err := os.WriteFile(config, []byte("poisoned legacy"), 0600); err != nil {
				t.Fatal(err)
			}
			runUpgradeCLI(t, entry, false, "--config", config, "proxy", "list")
		})
	}
}

func TestCandidateLegacyTUITrialTransfersBeforeNativeWrites(t *testing.T) {
	fixture := legacyEnvironment(t)
	candidate := buildUpgradeCandidate(t, "v9.99.0")
	dir := t.TempDir()
	entry := filepath.Join(dir, helperruntime.BinaryName(runtime.GOOS))
	root := filepath.Join(dir, ".cxp-runtime")
	copyUpgradeBinary(t, fixture, entry)
	runUpgradeCLI(t, entry, false, "--version")
	immutable := helperruntime.VersionPath(root, "v9.99.0", runtime.GOOS)
	copyUpgradeBinary(t, candidate, immutable)
	hash, err := fileSHA256(immutable)
	if err != nil {
		t.Fatal(err)
	}
	record, err := json.Marshal(helperruntime.BootState{Schema: 1, Generation: 8, Good: "v0.1.22-rc.96", Candidate: &helperruntime.BootCandidate{Version: "v9.99.0", SHA256: hash}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "boot.json"), record, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CXP_AUTO_UPDATE", "1")
	// An invalid profile exits after the migration handshake. The historical
	// supervisor must not replay that failure on its incompatible old Good.
	runUpgradeCLI(t, entry, true, "--profile", "missing-upgrade-fixture-profile")
	boot, err := helperruntime.ReadBoot(root)
	if err != nil || boot.Good != "v9.99.0" || boot.Previous != "" {
		t.Fatalf("trial did not migrate safely: %+v %v", boot, err)
	}
	runUpgradeCLI(t, entry, false, "proxy", "prune")
}

// Unlike a current binary with an old version string, this frozen entry has
// runtime dispatch but does not implement the protocol probe at all.
func TestCandidateLegacyPreProtocolEntryRecovery(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("native Windows installer contract")
	}
	newer := legacyEnvironment(t)
	outer := os.Getenv("CXP_PRE_PROTOCOL_FIXTURE")
	if outer == "" {
		t.Fatal("CXP_PRE_PROTOCOL_FIXTURE is required")
	}
	install := t.TempDir()
	entry := filepath.Join(install, "cxp.exe")
	root := filepath.Join(install, ".cxp-runtime")
	copyUpgradeBinary(t, outer, entry)
	copyUpgradeBinary(t, newer, helperruntime.VersionPath(root, "v0.1.22-rc.96", runtime.GOOS))
	if err := os.WriteFile(filepath.Join(root, "active"), []byte("v0.1.22-rc.96\n"), 0600); err != nil {
		t.Fatal(err)
	}
	// Normal dispatch sees the newer runtime. A disabled-runtime probe must
	// expose the true physical entry, including its diagnostic output.
	if got := runUpgradeCLI(t, entry, false, helperruntime.ProtocolProbeFlag); strings.TrimSpace(string(got)) != "1" {
		t.Fatalf("newer runtime probe: %s", got)
	}
	err := helperruntime.ProbeProtocol(context.Background(), entry)
	if err == nil || !strings.Contains(err.Error(), "unknown flag") || !strings.Contains(err.Error(), entry) {
		t.Fatalf("physical entry diagnostic: %v", err)
	}
	config := filepath.Join(install, "config.json")
	original := []byte(`{"profiles":[{"id":"preserved","name":"unchanged"}]}`)
	if err := os.WriteFile(config, original, 0600); err != nil {
		t.Fatal(err)
	}
	candidate := buildUpgradeCandidate(t, "v9.99.0")
	// Explicit installation is the supported bootstrap replacement path. The
	// ordinary updater must never skip protocol admission to mutate this entry.
	copyUpgradeBinary(t, candidate, entry)
	runUpgradeCLI(t, entry, false, "--cxp-install-bootstrap", "--target", entry)
	if err := helperruntime.ProbeProtocol(context.Background(), entry); err != nil {
		t.Fatal(err)
	}
	if got := runUpgradeCLI(t, entry, false, "--version"); !strings.Contains(string(got), "9.99.0") {
		t.Fatal(string(got))
	}
	if got, err := os.ReadFile(config); err != nil || !bytes.Equal(got, original) {
		t.Fatal("configuration changed", err)
	}
	if _, err := os.Stat(helperruntime.VersionPath(root, "v0.1.22-rc.96", runtime.GOOS)); err != nil {
		t.Fatal("old runtime data removed", err)
	}
}

// Runtime-only updates intentionally preserve the physical bootstrap. Installing
// the fixed entry must remove the old dispatcher's automatic rollback behavior.
func TestCandidateLegacyNativeReinstallFixesCommandRollback(t *testing.T) {
	legacyEnvironment(t)
	outer := os.Getenv("CXP_NATIVE_FIXTURE")
	if outer == "" {
		t.Fatal("CXP_NATIVE_FIXTURE is required")
	}
	install := t.TempDir()
	entry := filepath.Join(install, helperruntime.BinaryName(runtime.GOOS))
	root := filepath.Join(install, ".cxp-runtime")
	copyUpgradeBinary(t, outer, entry)
	runUpgradeCLI(t, entry, false, "--cxp-install-bootstrap", "--target", entry)
	fixed := buildUpgradeCandidate(t, "v9.99.0")
	copyUpgradeBinary(t, fixed, entry)
	runUpgradeCLI(t, entry, false, "--cxp-install-bootstrap", "--target", entry)
	// The pinned previous runtime understands schema 6. Keep actual current
	// business data present; successful dispatch must still read it afterward.
	storePath := filepath.Join(install, "core.sqlite")
	st, err := store.Open(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Acquire(store.Ident{Host: "reinstall-regression", PID: os.Getpid(), BootID: "isolated"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(func(tx *store.Tx) error { return tx.SetMeta("engine_running_version", "v9.99.0-regression") }); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_HELPER_TEAMS_CORE_STORE", storePath)
	before, err := os.ReadFile(filepath.Join(root, helperruntime.BootFile))
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(install, "config.json")
	if err := os.WriteFile(config, []byte(`{"proxyEnabled":false,"profiles":[{"id":"existing","name":"existing"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	out := runUpgradeCLI(t, entry, true, "--config", config, "version")
	if strings.Count(string(out), `profile "version" not found`) != 1 {
		t.Fatalf("expected one ordinary profile error: %s", out)
	}
	after, err := os.ReadFile(filepath.Join(root, helperruntime.BootFile))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("reinstalled bootstrap downgraded: %v", err)
	}
	boot, err := helperruntime.ReadBoot(root)
	if err != nil || boot.Good != "v9.99.0" || boot.Previous != "v0.1.22-rc.104" {
		t.Fatalf("selection %+v: %v", boot, err)
	}
	if out := runUpgradeCLI(t, entry, false, "--version"); !strings.Contains(string(out), "9.99.0") {
		t.Fatalf("next start: %s", out)
	}
	if out := runUpgradeCLI(t, entry, false, "--config", config, "teams", "status"); !strings.Contains(string(out), "Running version: v9.99.0-regression") {
		t.Fatalf("current store unreadable after failed command: %s", out)
	}
	if out := runUpgradeCLI(t, entry, true, "--recover-previous"); !strings.Contains(string(out), "cannot prove that it reads Teams schema") {
		t.Fatalf("recovery admitted an older reader: %s", out)
	}
	after, err = os.ReadFile(filepath.Join(root, helperruntime.BootFile))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("incompatible recovery changed the boot selection: %v", err)
	}
}

func TestCandidateLegacyRefreshesUnsafeNativeBootstrap(t *testing.T) {
	legacyEnvironment(t)
	fixture := os.Getenv("CXP_UNSAFE_NATIVE_FIXTURE")
	if fixture == "" {
		fixture = os.Getenv("CXP_NATIVE_FIXTURE")
	}
	if fixture == "" {
		t.Fatal("CXP_NATIVE_FIXTURE is required")
	}
	install := t.TempDir()
	entry := filepath.Join(install, helperruntime.BinaryName(runtime.GOOS))
	root := filepath.Join(install, ".cxp-runtime")
	copyUpgradeBinary(t, fixture, entry)
	runUpgradeCLI(t, entry, false, "--cxp-install-bootstrap", "--target", entry)
	compat := filepath.Join(install, helperpath.BinaryName(runtime.GOOS))
	if runtime.GOOS == "windows" {
		copyUpgradeBinary(t, fixture, compat)
	} else {
		if err := os.Rename(entry, compat); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Base(compat), entry); err != nil {
			t.Fatal(err)
		}
	}
	bootPath := filepath.Join(root, helperruntime.BootFile)
	before, err := os.ReadFile(bootPath)
	if err != nil {
		t.Fatal(err)
	}
	original, err := fileSHA256(entry)
	if err != nil {
		t.Fatal(err)
	}
	assertUnchanged := func() {
		t.Helper()
		if after, err := os.ReadFile(bootPath); err != nil || !bytes.Equal(before, after) {
			t.Fatalf("bootstrap failure changed installed selection: %v", err)
		}
		for _, path := range []string{entry, compat} {
			if hash, err := fileSHA256(path); err != nil || hash != original {
				t.Fatalf("bootstrap failure changed %s: %s, %v", path, hash, err)
			}
		}
	}
	candidate := buildUpgradeCandidate(t, "v9.99.0")
	ctx := context.Background()
	req := Context{
		TargetVersion: "v9.99.0", RuntimeRoot: root, EntryPath: entry, RequestID: "unsafe-native-entry",
	}
	if _, err := Invoke(ctx, fixture, req, time.Minute); !errors.Is(err, errBootstrapRefreshRequired) {
		t.Fatalf("historical candidate could activate an unsafe entry: %v", err)
	}
	assertUnchanged()
	req.SourceVersion = "v8.0.0"
	if _, err := Invoke(ctx, candidate, req, time.Minute); err == nil || !strings.Contains(err.Error(), "active runtime changed") {
		t.Fatalf("stale update request authorized a refresh: %v", err)
	}
	assertUnchanged()

	req.SourceVersion, err = helperruntime.ReadActive(root)
	if err != nil {
		t.Fatal(err)
	}
	active := helperruntime.VersionPath(root, req.SourceVersion, runtime.GOOS)
	if err := os.Rename(active, active+".saved"); err != nil {
		t.Fatal(err)
	}
	if _, err := Invoke(ctx, candidate, req, time.Minute); err == nil || !strings.Contains(err.Error(), "start current runtime through the replacement bootstrap") {
		t.Fatalf("replacement was not checked with the current runtime: %v", err)
	}
	assertUnchanged()
	if err := os.Rename(active+".saved", active); err != nil {
		t.Fatal(err)
	}
	// Model an interruption after replacing the entry and before writing the
	// new default. Retrying must activate without replacing the entry again.
	installed := helperruntime.VersionPath(root, req.TargetVersion, runtime.GOOS)
	if err := helperruntime.WithRootLock(ctx, root, func() error {
		return refreshBootstrap(ctx, req, installed, req.SourceVersion)
	}); err != nil {
		t.Fatal(err)
	}
	if after, err := os.ReadFile(bootPath); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("refresh changed the boot selection before activation: %v", err)
	}
	if out := runUpgradeCLI(t, entry, false, "--version"); !probeReportsVersion(out, req.SourceVersion) {
		t.Fatalf("refreshed entry could not launch the previous selection: %s", out)
	}
	refreshed, err := os.Stat(entry)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := Invoke(ctx, candidate, req, time.Minute); err != nil || result.Version != "9.99.0" {
		t.Fatalf("refresh failed: %+v %v", result, err)
	}
	if info, err := os.Stat(entry); err != nil || !os.SameFile(refreshed, info) {
		t.Fatalf("activation rewrote the already refreshed entry: %v", err)
	}
	wantHash, err := fileSHA256(candidate)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{entry, compat} {
		if hash, err := fileSHA256(path); err != nil || hash != wantHash {
			t.Fatalf("refreshed bootstrap %s = %s, %v", path, hash, err)
		}
	}
	if runtime.GOOS != "windows" {
		if link, err := os.Readlink(entry); err != nil || link != filepath.Base(compat) {
			t.Fatalf("entry symlink changed: %s %v", link, err)
		}
	}
	if boot, err := helperruntime.ReadBoot(root); err != nil || boot.Good != "v9.99.0" || boot.Previous != req.SourceVersion {
		t.Fatalf("refreshed boot selection: %+v %v", boot, err)
	}
}
