//go:build windows

package cli

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/helperpath"
)

func TestWindowsManagedAppLaunchGuardProcessIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, image, match string
	}{
		{"cli", `C:\npm\node_modules\@openai\codex\codex.exe`, "LAUNCH_ALLOWED"},
		{"bundled cli", `C:\Program Files\WindowsApps\OpenAI.Codex_26.803.5235.0_x64__example\app\resources\codex.exe`, "LAUNCH_ALLOWED"},
		{"other app", `C:\tools\ChatGPT.exe`, "LAUNCH_ALLOWED"},
		{"managed older version", `C:\managed\versions\previous\app\ChatGPT.exe`, "CXP_MANAGED_CONFLICT"},
		{"Store app", `C:\Program Files\WindowsApps\OpenAI.Codex_26.803.5235.0_x64__example\app\Codex.exe`, "CXP_MANAGED_CONFLICT"},
		{"explicit executable", `C:\custom\desktop.exe`, "CXP_MANAGED_CONFLICT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			prefix := `function Get-CimInstance { param($ClassName, $Filter, $Property)
				if ($Filter -notmatch '^SessionId = \d+$') { throw 'missing session filter' }
				[pscustomobject]@{ProcessId = 4242; Name = [IO.Path]::GetFileName($fixture); ExecutablePath = $fixture}
			}; $fixture = ` + powershellSingleQuote(tc.image) + "; "
			script := codexWindowsDesktopGuardedScript(`C:\managed`, `C:\custom\desktop.exe`, "Write-Output 'LAUNCH_ALLOWED'")
			cmd := windowsDesktopTestCommand(ctx, prefix+windowsDesktopTestMutex(script, t.Name()))
			out, err := cmd.CombinedOutput()
			if (err == nil) != (tc.match == "LAUNCH_ALLOWED") || !strings.Contains(string(out), tc.match) {
				t.Fatalf("launch guard output %q, error %v, want %q", out, err, tc.match)
			}
		})
	}
}

func TestWindowsManagedAppLaunchGuardSerializesProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const fixture = "function Get-CimInstance {}; "
	first := windowsDesktopTestMutex(codexWindowsDesktopGuardedScript("", "", "Write-Output 'LOCK_HELD'; [Console]::ReadLine() | Out-Null"), t.Name())
	holder := windowsDesktopTestCommand(ctx, fixture+first)
	in, err := holder.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = in.Close()
		_ = holder.Wait()
	}()
	scanner := bufio.NewScanner(out)
	if !scanner.Scan() || scanner.Text() != "LOCK_HELD" {
		t.Fatalf("holder did not acquire launch mutex: %q, %v", scanner.Text(), scanner.Err())
	}

	second := windowsDesktopTestMutex(codexWindowsDesktopGuardedScript("", "", "Write-Output 'LAUNCH_ALLOWED'"), t.Name())
	result, err := windowsDesktopTestCommand(ctx, fixture+second).CombinedOutput()
	if err == nil || strings.Contains(string(result), "LAUNCH_ALLOWED") ||
		!strings.Contains(string(result), "another CXP desktop launch is in progress") {
		t.Fatalf("concurrent launch output %q, error %v", result, err)
	}
}

func TestWindowsManagedAppLaunchGuardAllowsRunningCLI(t *testing.T) {
	const fixtureEnv = "CXP_TEST_WINDOWS_DESKTOP_CLI_PROCESS"
	if os.Getenv(fixtureEnv) == "1" {
		fmt.Println("CLI_RUNNING")
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}

	fixtureDir := t.TempDir()
	cli := filepath.Join(fixtureDir, "codex.exe")
	self, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	if err := copyExecutableAtomically(self, cli); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	process := exec.CommandContext(ctx, cli, "-test.run=^TestWindowsManagedAppLaunchGuardAllowsRunningCLI$")
	process.Env = append(os.Environ(), fixtureEnv+"=1")
	in, err := process.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := process.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = in.Close()
		_ = process.Wait()
	}()
	scanner := bufio.NewScanner(out)
	if !scanner.Scan() || scanner.Text() != "CLI_RUNNING" {
		t.Fatalf("CLI fixture did not start: %q, %v", scanner.Text(), scanner.Err())
	}

	// Query the real Windows process table, scoped to the fixture PID so
	// developers can run this test with their desktop app open.
	prefix := fmt.Sprintf(`function Get-CimInstance {
		param($ClassName, $Filter, $Property)
		$candidate = CimCmdlets\Get-CimInstance -ClassName $ClassName -Filter ($Filter + ' AND ProcessId = %d') -Property $Property
		if ($null -eq $candidate -or $candidate.ExecutablePath -ine %s) { throw 'CLI fixture missing from the process table' }
		$candidate
	}; `, process.Process.Pid, powershellSingleQuote(cli))
	script := codexWindowsDesktopGuardedScript(filepath.Join(fixtureDir, "managed"), "", "Write-Output 'LAUNCH_ALLOWED'")
	result, err := windowsDesktopTestCommand(ctx, prefix+windowsDesktopTestMutex(script, t.Name())).CombinedOutput()
	if err != nil || !strings.Contains(string(result), "LAUNCH_ALLOWED") {
		t.Fatalf("desktop launch guard rejected a running CLI: %v, %s", err, result)
	}
}

func TestWindowsManagedAppAppXWaitsForPackageProcess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fixture := `
		$script:activationRequested = $false
		$script:polls = 0
		function Get-AppxPackage {
			[CmdletBinding()] param($Name)
			[pscustomobject]@{InstallLocation = 'C:\fixture'; PackageFamilyName = 'OpenAI.Codex_fixture'; PackageFullName = 'fixture'}
		}
		function Get-AppxPackageManifest {
			param($Package)
			[pscustomobject]@{Package = @{Applications = @{Application = [pscustomobject]@{Id = 'App'; Executable = 'app\ChatGPT.exe'}}}}
		}
		function Test-Path { param($LiteralPath) $true }
		function Start-Process {
			param($FilePath, $WorkingDirectory)
			if ($FilePath -notlike 'shell:AppsFolder*') { throw 'fixture only supports AppX activation' }
			$script:activationRequested = $true
		}
		function Get-CimInstance {
			param($ClassName, $Filter, $Property)
			if ($script:activationRequested) {
				$script:polls++
				if ($script:polls -ge 2) {
					[Console]::WriteLine('APPX_PROCESS_OBSERVED')
					[pscustomobject]@{ProcessId = 4242; Name = 'ChatGPT.exe'; ExecutablePath = 'C:\fixture\app\ChatGPT.exe'}
				}
			}
		}
	`
	script := codexDesktopWindowsInstallAndLaunchScript(codexDesktopAppOptions{Cwd: `C:\fixture`})
	out, err := windowsDesktopTestCommand(ctx, fixture+windowsDesktopTestMutex(script, t.Name())).CombinedOutput()
	if err != nil || !strings.Contains(string(out), "APPX_PROCESS_OBSERVED") {
		t.Fatalf("AppX activation did not wait for the desktop process: %v, %s", err, out)
	}
}

func TestWindowsManagedAppProxyProbeAcceptsPendingOnlyFromExpectedListener(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodConnect {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprint(w, `{"instanceId":"expected","ok":false}`)
	}))
	defer server.Close()
	host, port, err := codexAppAuthProxyHostPort(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"expected", "other"} {
		t.Run(id, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			script := codexAppAuthWindowsProxyReachabilityScript(host, port, id)
			out, err := windowsDesktopTestCommand(ctx, script).CombinedOutput()
			if id == "expected" && err != nil {
				t.Fatalf("pending proxy probe failed: %v, %s", err, out)
			}
			if id != "expected" && (err == nil || !strings.Contains(string(out), "different proxy")) {
				t.Fatalf("wrong proxy probe result: %v, %s", err, out)
			}
		})
	}
}

func windowsDesktopTestMutex(script, suffix string) string {
	name := fmt.Sprintf("CXP.CodexDesktopApp.Test.%d.%s", os.Getpid(), strings.ReplaceAll(suffix, "/", "."))
	return strings.Replace(script, "CXP.CodexDesktopApp.Launch", name, 1)
}

func windowsDesktopTestCommand(ctx context.Context, script string) *exec.Cmd {
	return exec.CommandContext(ctx, defaultTeamsServicePowerShellExecutable(), "-NoProfile", "-NonInteractive", "-Command", script)
}
