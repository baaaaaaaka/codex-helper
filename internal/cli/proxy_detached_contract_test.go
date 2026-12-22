package cli

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/appgateway"
	"github.com/baaaaaaaka/codex-helper/internal/config"
	"github.com/baaaaaaaka/codex-helper/internal/helperpath"
	"github.com/baaaaaaaka/codex-helper/internal/helperruntime"
)

const detachedContractChildEnv = "CODEX_HELPER_DETACHED_CONTRACT_CHILD"

func TestProxyStartBackgroundConfiguresDetachedCommand(t *testing.T) {
	if os.Getenv(detachedContractChildEnv) == "proxy" {
		os.Exit(0)
	}
	lockCLITestHooks(t)
	configureDetachedContractStablePathForWindows(t)
	store := newTempStore(t)
	if err := store.Save(config.Config{
		Version: config.CurrentVersion,
		Profiles: []config.Profile{{
			ID: "p1", Name: "dev", Host: "host", Port: 22, User: "alice",
		}},
	}); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	prevExecutable, prevCommand := proxyExecutable, proxyCommand
	t.Cleanup(func() {
		proxyExecutable = prevExecutable
		proxyCommand = prevCommand
	})
	proxyExecutable = func() (string, error) { return exe, nil }
	var launched *exec.Cmd
	proxyCommand = func(_ string, _ ...string) *exec.Cmd {
		launched = exec.Command(exe, "-test.run=^TestProxyStartBackgroundConfiguresDetachedCommand$")
		launched.Env = append(os.Environ(), detachedContractChildEnv+"=proxy")
		return launched
	}

	cmd := newProxyStartCmd(&rootOptions{configPath: store.Path()})
	cmd.SetContext(context.Background())
	cmd.SetArgs([]string{})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("execute proxy start: %v", err)
	}
	assertDetachedCommandConfigured(t, launched)
}

func TestAppProxyLaunchConfiguresDetachedCommand(t *testing.T) {
	if os.Getenv(detachedContractChildEnv) == "app" {
		os.Exit(0)
	}
	lockCLITestHooks(t)
	configureDetachedContractStablePathForWindows(t)
	store := newTempStore(t)
	if err := store.Save(config.Config{Version: config.CurrentVersion}); err != nil {
		t.Fatalf("seed config: %v", err)
	}
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	prevExecutable, prevCommand := proxyExecutable, proxyCommand
	t.Cleanup(func() {
		proxyExecutable = prevExecutable
		proxyCommand = prevCommand
	})
	proxyExecutable = func() (string, error) { return exe, nil }
	var launched *exec.Cmd
	proxyCommand = func(_ string, _ ...string) *exec.Cmd {
		launched = exec.Command(exe, "-test.run=^TestAppProxyLaunchConfiguresDetachedCommand$")
		launched.Env = append(os.Environ(), detachedContractChildEnv+"=app")
		return launched
	}
	if _, err := startCodexAppProxyDaemon(context.Background(), store, config.Profile{ID: "p1", Name: "dev"}); err != nil {
		t.Fatalf("start app proxy daemon: %v", err)
	}
	assertDetachedCommandConfigured(t, launched)
}

func TestAppGatewayDetachedStartsThroughCleanEntry(t *testing.T) {
	if os.Getenv(detachedContractChildEnv) == "gateway" {
		os.Exit(0)
	}
	lockCLITestHooks(t)
	dir := t.TempDir()
	entry := filepath.Join(dir, helperruntime.BinaryName(runtime.GOOS))
	if err := os.WriteFile(entry, []byte("unused fixture entry"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv(helperruntime.EnvRuntime, "1")
	t.Setenv(helperruntime.EnvRuntimeRoot, filepath.Join(dir, ".cxp-runtime"))
	t.Setenv(helperruntime.EnvRuntimeVersion, "v1.0.0")
	t.Setenv(helperruntime.EnvEntryPath, entry)
	t.Setenv(helperruntime.EnvDisable, "1")
	resolved, err := filepath.EvalSymlinks(entry)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	store := newTempStore(t)
	profile := config.Profile{ID: "p1"}
	wantArgs := appgateway.ServiceSpec{ConfigPath: store.Path(), ProfileID: profile.ID, StateDir: dir}.Args()
	previous := proxyCommand
	t.Cleanup(func() { proxyCommand = previous })
	proxyCommand = func(path string, args ...string) *exec.Cmd {
		if path != resolved || !slices.Equal(args, wantArgs) {
			t.Fatalf("Gateway invocation = %s %v, want %s %v", path, args, resolved, wantArgs)
		}
		cmd := exec.Command(exe, "-test.run=^TestAppGatewayDetachedStartsThroughCleanEntry$")
		cmd.Env = append(os.Environ(), detachedContractChildEnv+"=gateway")
		return cmd
	}
	proc, err := startAppGatewayDetached(store, profile, nil, appgateway.Registration{}, dir, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.wait(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(proc.cmd.Env, helperruntime.LauncherEnvironment(proc.cmd.Env)) {
		t.Fatal("Gateway inherited runtime-only environment")
	}
}

func configureDetachedContractStablePathForWindows(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "windows" {
		return
	}
	path := filepath.Join(t.TempDir(), helperpath.BinaryName(runtime.GOOS))
	if err := os.WriteFile(path, []byte("test helper"), 0o755); err != nil {
		t.Fatalf("write stable helper path: %v", err)
	}
	restartArgv0 = func() string { return path }
}

func TestProxyStartForegroundDoesNotLaunchDetachedCommand(t *testing.T) {
	lockCLITestHooks(t)
	store := newTempStore(t)
	if err := store.Save(config.Config{
		Version: config.CurrentVersion,
		Profiles: []config.Profile{{
			ID: "p1", Name: "dev", Host: "host", Port: 22, User: "alice",
		}},
	}); err != nil {
		t.Fatalf("seed config: %v", err)
	}
	prevRunDaemon, prevCommand := runProxyDaemonOwnedFunc, proxyCommand
	t.Cleanup(func() {
		runProxyDaemonOwnedFunc = prevRunDaemon
		proxyCommand = prevCommand
	})
	runProxyDaemonOwnedFunc = func(context.Context, *config.Store, string, string) error { return nil }
	called := false
	proxyCommand = func(string, ...string) *exec.Cmd {
		called = true
		return exec.Command("false")
	}

	cmd := newProxyStartCmd(&rootOptions{configPath: store.Path()})
	cmd.SetContext(context.Background())
	cmd.SetArgs([]string{"--foreground"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("execute foreground proxy start: %v", err)
	}
	if called {
		t.Fatal("foreground proxy start unexpectedly launched a detached child")
	}
}
