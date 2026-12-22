package cli

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

var (
	version = "v0.1.26"
	commit  = ""
	date    = ""
)

type rootOptions struct {
	configPath       string
	upgradeCodex     bool
	upgradeCodexApp  bool
	upgradeCodexPath string
}

func Execute() int {
	if handled, err := runEarlyUserPathProbe(os.Args[1:]); handled {
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			return 1
		}
		return 0
	}
	cmd := newRootCmd()
	if path := inheritedLaunchdLog(); path != "" {
		// Keep runtime output in a file whose writer can reopen when it rotates.
		// The inherited launchd file remains available for bootstrap diagnostics.
		log, err := openTeamsServiceLocalSupervisorLogWriter(path + ".run")
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "Error: open service log: %v\n", err)
		} else {
			log.component = "launchd"
			defer log.Close()
			cmd.SetOut(log)
			cmd.SetErr(log)
		}
	}
	_ = os.Unsetenv(launchdLogEnv)
	return exitCodeFor(cmd.Execute())
}

// exitCodeFor is the process exit code for a command's error.
func exitCodeFor(err error) int {
	if err == nil {
		return 0
	}
	var ec *exitCodeError
	if errors.As(err, &ec) {
		return ec.code
	}
	return 1
}

func newRootCmd() *cobra.Command {
	opts := &rootOptions{}

	cmd := &cobra.Command{
		Use:           "cxp [profile]",
		Short:         "Browse Codex history in a terminal UI",
		SilenceErrors: false,
		SilenceUsage:  true,
		Version:       buildVersion(),
		Args:          cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_ = args
			if opts.upgradeCodex && opts.upgradeCodexApp {
				return fmt.Errorf("--upgrade-codex and --upgrade-codex-app cannot be used together")
			}
			if strings.TrimSpace(opts.upgradeCodexPath) != "" && !opts.upgradeCodex {
				return fmt.Errorf("--upgrade-codex-path requires --upgrade-codex")
			}
			if opts.upgradeCodexApp && strings.TrimSpace(opts.upgradeCodexPath) != "" {
				return fmt.Errorf("--upgrade-codex-app cannot be used with --upgrade-codex-path")
			}
			if opts.upgradeCodexApp {
				return runUpgradeCodexAppFromRoot(cmd, opts)
			}
			if opts.upgradeCodex {
				return runUpgradeCodexFromRoot(cmd, opts)
			}
			return runDefaultTui(cmd, opts)
		},
	}

	cmd.PersistentFlags().StringVar(&opts.configPath, "config", "", "Override config file path (default: OS user config dir)")
	cmd.Flags().BoolVar(&opts.upgradeCodex, "upgrade-codex", false, "Install or upgrade the CXP-managed Codex CLI")
	cmd.Flags().BoolVar(&opts.upgradeCodexApp, "upgrade-codex-app", false, "Install or upgrade the CXP-managed Codex desktop app")
	cmd.Flags().StringVar(&opts.upgradeCodexPath, "upgrade-codex-path", "", "Upgrade an explicit external Codex executable instead (requires --upgrade-codex)")

	cmd.AddCommand(
		newInternalNpmWrapperCmd(),
		newInternalUserPathProbeCmd(),
		newAppCmd(opts),
		newInitCmd(opts),
		newDelegateCmd(opts),
		newRunCmd(opts),
		newTuiCmd(opts),
		newTeamsCmd(opts),
		newProxyCmd(opts),
		newSkillsCmd(opts),
		newUpgradeCmd(opts),
		newHistoryCmd(opts),
		newSelftestCmd(opts),
	)

	return cmd
}

// RuntimeVersion is the build identity used by the immutable cxp runtime
// launcher before Cobra or any user configuration is initialized.
func RuntimeVersion() string {
	return buildVersion()
}

func buildVersion() string {
	v := version
	if commit != "" {
		v += " (" + commit + ")"
	}
	if date != "" {
		v += " " + date
	}
	return v
}
