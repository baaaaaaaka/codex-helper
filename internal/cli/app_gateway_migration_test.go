package cli

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/baaaaaaaka/codex-helper/internal/appgateway"
	"github.com/baaaaaaaka/codex-helper/internal/config"
)

func TestEnsureCodexAppGatewayURLPreservesHealthyLegacyPort(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	server, port := startLegacyHealthServer(t, "legacy-instance")
	defer server.Close()
	store, profile := appGatewayTestStore(t, []config.Instance{{ID: "legacy-instance", ProfileID: "profile-a", HTTPPort: port}})

	var serviceCalls atomic.Int32
	var startCalls atomic.Int32
	appGatewayEnsureServiceFn = func(context.Context, *config.Store, config.Profile, appgateway.Registration, string, bool) (bool, error) {
		serviceCalls.Add(1)
		return false, nil
	}
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		startCalls.Add(1)
		return nil, nil
	}

	got, err := ensureCodexAppGatewayURL(context.Background(), store, profile, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("http://127.0.0.1:%d", port); got != want {
		t.Fatalf("gateway URL = %q, want %q", got, want)
	}
	registry, err := appgateway.NewRegistry(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	reg, err := registry.Load(profile.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reg.HTTPPort != port || reg.ReplacedInstanceID != "legacy-instance" {
		t.Fatalf("legacy migration registration = %#v", reg)
	}
	if serviceCalls.Load() != 1 || startCalls.Load() != 1 {
		t.Fatalf("legacy takeover calls = service %d/start %d", serviceCalls.Load(), startCalls.Load())
	}
}

func TestEnsureCodexAppGatewayURLKeepsProfilesOnSeparatePorts(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	server, otherPort := startAppGatewayHealthServer(t, "other-profile-owner", true)
	defer server.Close()
	store, profile := appGatewayTestStore(t, []config.Instance{{
		ID: "other-profile-owner", ProfileID: "other-profile", Kind: config.InstanceKindDaemon, HTTPPort: otherPort,
	}})
	appGatewayWaitFn = func(context.Context, int, string) error { return nil }

	if _, err := ensureCodexAppGatewayURL(context.Background(), store, profile, nil, nil); err != nil {
		t.Fatal(err)
	}
	reg, err := appgateway.LoadReadOnly(stateDir, profile.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reg.HTTPPort == otherPort || reg.ReplacedInstanceID != "" {
		t.Fatalf("registration claimed another profile's listener: %#v", reg)
	}
}

func TestEnsureCodexAppGatewayURLRejectsUnverifiedPendingMigration(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	store, profile := appGatewayTestStore(t, nil)
	registry, err := appgateway.NewRegistry(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	reg, err := registry.Ensure(context.Background(), profile.ID, appGatewayProfileFingerprint(profile))
	if err != nil {
		t.Fatal(err)
	}
	reg.ReplacedInstanceID = "unknown-legacy-owner"
	if err := registry.Save(reg); err != nil {
		t.Fatal(err)
	}
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		t.Fatal("attempted to take over an unverified legacy port")
		return nil, nil
	}
	if _, err := ensureCodexAppGatewayURL(context.Background(), store, profile, nil, nil); err == nil || !strings.Contains(err.Error(), "cannot verify the previous owner") {
		t.Fatalf("legacy port error = %v", err)
	}
}

func TestEnsureCodexAppGatewayURLAcceptsPendingStableGatewayWithoutDuplicate(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	store, profile := appGatewayTestStore(t, nil)
	registry, err := appgateway.NewRegistry(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	reg, err := registry.Ensure(context.Background(), profile.ID, "fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	frontend, err := appgateway.NewFrontend(reg.ID, reg.HTTPPort)
	if err != nil {
		t.Fatal(err)
	}
	defer frontend.Close(context.Background())
	var serviceCalls atomic.Int32
	var startCalls atomic.Int32
	appGatewayEnsureServiceFn = func(context.Context, *config.Store, config.Profile, appgateway.Registration, string, bool) (bool, error) {
		serviceCalls.Add(1)
		return false, nil
	}
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		startCalls.Add(1)
		return nil, nil
	}

	got, err := ensureCodexAppGatewayURL(context.Background(), store, profile, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != fmt.Sprintf("http://127.0.0.1:%d", reg.HTTPPort) || serviceCalls.Load() != 0 || startCalls.Load() != 0 {
		t.Fatalf("pending gateway reuse = %q, service %d/start %d", got, serviceCalls.Load(), startCalls.Load())
	}
}

func TestEnsureCodexAppGatewayURLRejectsWrongStableGatewayIdentity(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	store, profile := appGatewayTestStore(t, nil)
	registry, err := appgateway.NewRegistry(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	reg, err := registry.Ensure(context.Background(), profile.ID, "fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	frontend, err := appgateway.NewFrontend("wrong-owner", reg.HTTPPort)
	if err != nil {
		t.Fatal(err)
	}
	defer frontend.Close(context.Background())
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		t.Fatal("wrong gateway identity must not start a replacement")
		return nil, nil
	}
	if _, err := ensureCodexAppGatewayURL(context.Background(), store, profile, nil, nil); err == nil || !strings.Contains(err.Error(), "owned by") {
		t.Fatalf("wrong identity error = %v", err)
	}
}

func TestEnsureAppGatewayProcessDoesNotDuplicatePartialServiceInstall(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	oldGOOS := appGatewayServiceGOOS
	t.Cleanup(func() { appGatewayServiceGOOS = oldGOOS })
	appGatewayServiceGOOS = func() string { return "windows" }
	store, profile := appGatewayTestStore(t, nil)
	registry, err := appgateway.NewRegistry(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	reg, err := registry.Ensure(context.Background(), profile.ID, "fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	var startCalls atomic.Int32
	appGatewayEnsureServiceFn = func(context.Context, *config.Store, config.Profile, appgateway.Registration, string, bool) (bool, error) {
		return true, fmt.Errorf("launcher write failed after task registration")
	}
	appGatewayWaitFn = func(context.Context, int, string) error { return nil }
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		startCalls.Add(1)
		return nil, nil
	}
	got, err := ensureAppGatewayProcess(context.Background(), store, profile, registry, reg, stateDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != fmt.Sprintf("http://127.0.0.1:%d", reg.HTTPPort) || startCalls.Load() != 0 {
		t.Fatalf("partial service install fallback = %q/start calls %d", got, startCalls.Load())
	}
	appGatewayServiceGOOS = func() string { return "darwin" }
	if _, err := ensureAppGatewayProcess(context.Background(), store, profile, registry, reg, stateDir, nil); err == nil || !strings.Contains(err.Error(), "launcher write failed") {
		t.Fatalf("macOS launchd failure = %v", err)
	}
	if startCalls.Load() != 0 {
		t.Fatalf("macOS launchd failure started %d detached processes", startCalls.Load())
	}
}

func TestEnsureCodexAppGatewayURLConcurrentCallsReuseOnePendingGateway(t *testing.T) {
	stateDir := t.TempDir()
	resetAppGatewayEnsureHooks(t, stateDir)
	store, profile := appGatewayTestStore(t, nil)
	registry, err := appgateway.NewRegistry(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close() })
	reg, err := registry.Ensure(context.Background(), profile.ID, "fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	frontend, err := appgateway.NewFrontend(reg.ID, reg.HTTPPort)
	if err != nil {
		t.Fatal(err)
	}
	defer frontend.Close(context.Background())
	var starts atomic.Int32
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		starts.Add(1)
		return nil, nil
	}
	const callers = 8
	results := make([]string, callers)
	errorsSeen := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], errorsSeen[index] = ensureCodexAppGatewayURL(context.Background(), store, profile, nil, nil)
		}(i)
	}
	wg.Wait()
	for i := range results {
		if errorsSeen[i] != nil || results[i] != fmt.Sprintf("http://127.0.0.1:%d", reg.HTTPPort) {
			t.Fatalf("concurrent call %d = %q/%v", i, results[i], errorsSeen[i])
		}
	}
	if starts.Load() != 0 {
		t.Fatalf("concurrent pending reuse started %d replacement daemons", starts.Load())
	}
}

func resetAppGatewayEnsureHooks(t *testing.T, stateDir string) {
	t.Helper()
	oldRegistryDir := appGatewayRegistryDirFn
	oldEnsureService := appGatewayEnsureServiceFn
	oldStart := appGatewayStartDetachedFn
	oldWait := appGatewayWaitFn
	t.Cleanup(func() {
		appGatewayRegistryDirFn = oldRegistryDir
		appGatewayEnsureServiceFn = oldEnsureService
		appGatewayStartDetachedFn = oldStart
		appGatewayWaitFn = oldWait
	})
	appGatewayRegistryDirFn = func() (string, error) { return stateDir, nil }
	appGatewayEnsureServiceFn = func(context.Context, *config.Store, config.Profile, appgateway.Registration, string, bool) (bool, error) {
		return false, nil
	}
	appGatewayStartDetachedFn = func(*config.Store, config.Profile, *appgateway.Registry, appgateway.Registration, string, io.Writer) (*detachedProcess, error) {
		return nil, nil
	}
	appGatewayWaitFn = waitForAppGateway
}

func appGatewayTestStore(t *testing.T, instances []config.Instance) (*config.Store, config.Profile) {
	t.Helper()
	store, err := config.NewStore(filepath.Join(t.TempDir(), "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	profile := config.Profile{ID: "profile-a", Name: "profile-a", Host: "host", Port: 22}
	if err := store.Save(config.Config{Version: config.CurrentVersion, Profiles: []config.Profile{profile}, Instances: instances}); err != nil {
		t.Fatal(err)
	}
	return store, profile
}

func startLegacyHealthServer(t *testing.T, instanceID string) (*httptest.Server, int) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_codex_proxy/health" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"ok":true,"instanceId":%q}`, instanceID)
	}))
	return server, server.Listener.Addr().(*net.TCPAddr).Port
}

func startAppGatewayHealthServer(t *testing.T, instanceID string, ok bool) (*httptest.Server, int) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_codex_proxy/health" {
			http.NotFound(w, r)
			return
		}
		status := http.StatusOK
		if !ok {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"ok":%t,"instanceId":%q}`, ok, instanceID)
	}))
	return server, server.Listener.Addr().(*net.TCPAddr).Port
}
