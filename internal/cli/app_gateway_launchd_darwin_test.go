package cli

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/appgateway"
)

func TestAppGatewayNativeLaunchdReloadsAlreadyWrittenPlist(t *testing.T) {
	if os.Getenv("CXP_TEST_NATIVE_APP_GATEWAY") != "1" {
		t.Skip("requires an isolated macOS GUI launchd domain")
	}
	lockCLITestHooks(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	domain := teamsServiceLaunchctlUserTarget()
	if out, err := exec.CommandContext(ctx, "launchctl", "print", domain).CombinedOutput(); err != nil {
		t.Fatalf("isolated GUI launchd domain %s: %v: %s", domain, err, out)
	}

	home := t.TempDir()
	oldHome := appGatewayServiceUserHome
	t.Cleanup(func() { appGatewayServiceUserHome = oldHome })
	appGatewayServiceUserHome = func() (string, error) { return home, nil }
	spec := serviceTestSpec(t, appgateway.ServiceLaunchd, t.TempDir())
	spec.Name = fmt.Sprintf("codex-helper-test-gateway-%d-%d", os.Getpid(), time.Now().UnixNano())
	spec.Executable = filepath.Join(spec.StateDir, "fixture")
	spec.LogPath = appGatewayLaunchdLogPath(spec.StateDir, spec.ProfileID)
	if err := os.WriteFile(spec.Executable, []byte("#!/bin/sh\nprintf 'config=%s\\n' \"$2\"\nexec /bin/sleep 180\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = exec.CommandContext(stop, "launchctl", "bootout", domain+"/"+spec.Name).Run()
	})
	waitForLog := func(path string) {
		t.Helper()
		for {
			data, _ := os.ReadFile(spec.LogPath)
			if strings.Contains(string(data), "config="+path+"\n") {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("launchd did not execute the job with %s: %q", path, data)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	if _, err := ensureAppGatewayLaunchAgent(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	waitForLog(spec.ConfigPath)
	spec.ConfigPath = filepath.Join(spec.StateDir, "config.sqlite")
	data, err := spec.Render()
	if err != nil {
		t.Fatal(err)
	}
	plist := filepath.Join(home, "Library", "LaunchAgents", spec.Name+".plist")
	if err := writeAppGatewayPrivateFile(plist, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ensureAppGatewayLaunchAgent(ctx, spec, true); err != nil {
		t.Fatal(err)
	}
	waitForLog(spec.ConfigPath)
}
