package cli

import (
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Both launchers use the same Windows session mutex, including launches from
// WSL. The installer lock protects the runtime on disk and has a different scope.
func codexWindowsDesktopGuardedScript(managedRoot, executable, launch string) string {
	return "$cxpManagedRoot = " + powershellSingleQuote(managedRoot) +
		"; $cxpExpectedExe = " + powershellSingleQuote(executable) + "; " +
		codexWindowsDesktopLaunchGuard + "\n" + launch +
		"\n} finally { if ($cxpLockHeld) { $cxpLaunchLock.ReleaseMutex() }; $cxpLaunchLock.Dispose() }"
}

const codexWindowsDesktopLaunchGuard = `
$ErrorActionPreference = 'Stop'
$cxpLaunchLock = [System.Threading.Mutex]::new($false, 'Local\CXP.CodexDesktopApp.Launch')
$cxpLockHeld = $false
try {
    try { $cxpLockHeld = $cxpLaunchLock.WaitOne(0) }
    catch [System.Threading.AbandonedMutexException] { $cxpLockHeld = $true }
    if (-not $cxpLockHeld) { throw 'another CXP desktop launch is in progress' }

    $sessionId = [System.Diagnostics.Process]::GetCurrentProcess().SessionId
    if (-not $cxpManagedRoot -and $env:LOCALAPPDATA) {
        $cxpManagedRoot = Join-Path $env:LOCALAPPDATA 'cxp\apps\chatgpt'
    }
    $managedVersions = if ($cxpManagedRoot) { [IO.Path]::GetFullPath((Join-Path $cxpManagedRoot 'versions')) + '\' } else { '' }
    $desktopNames = @('ChatGPT.exe', 'Codex.exe')
    if ($cxpExpectedExe) {
        $cxpExpectedExe = [IO.Path]::GetFullPath($cxpExpectedExe)
        $desktopNames += [IO.Path]::GetFileName($cxpExpectedExe)
    }
    function Get-CXPWindowsSessionProcesses {
        Get-CimInstance -ClassName Win32_Process -Filter ('SessionId = ' + $sessionId) -Property Name,ProcessId,ExecutablePath
    }
    foreach ($candidate in @(Get-CXPWindowsSessionProcesses | Where-Object { $desktopNames -contains $_.Name })) {
        $image = [string]$candidate.ExecutablePath
        if (-not $image) {
            if (-not (Get-Process -Id $candidate.ProcessId -ErrorAction SilentlyContinue)) { continue }
            throw ('cannot identify desktop process candidate ' + $candidate.Name + ' (PID ' + $candidate.ProcessId + '): executable path unavailable')
        }
        $image = [IO.Path]::GetFullPath($image)
        $managed = $managedVersions -and $image.StartsWith($managedVersions, [StringComparison]::OrdinalIgnoreCase) -and $image -match '\\app\\(ChatGPT|Codex)\.exe$'
        $packaged = $image -match '\\WindowsApps\\OpenAI\.Codex_[^\\]+\\(?:app\\)?(ChatGPT|Codex)\.exe$'
        if ($image -ieq $cxpExpectedExe -or $managed -or $packaged) {
            throw ('CXP_MANAGED_CONFLICT: Codex desktop app is already running (PID ' + $candidate.ProcessId + '): ' + $image)
        }
    }
`

func codexWindowsDesktopCommandError(output []byte, err error) error {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if detail := strings.TrimSpace(string(output)); detail != "" {
			return fmt.Errorf("Windows desktop launch failed: %w\n%s", exitErr, detail)
		}
		return fmt.Errorf("Windows desktop launch failed: %w", exitErr)
	}
	return fmt.Errorf("Windows desktop launch failed: %w", err)
}
