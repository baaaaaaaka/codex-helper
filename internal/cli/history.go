package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/baaaaaaaka/codex-helper/internal/codexhistory"
	"github.com/baaaaaaaka/codex-helper/internal/config"
	"github.com/baaaaaaaka/codex-helper/internal/helperruntime"
	"github.com/baaaaaaaka/codex-helper/internal/sessionexclude"
	"github.com/baaaaaaaka/codex-helper/internal/tui"
	"github.com/baaaaaaaka/codex-helper/internal/update"
)

var (
	selectSession              = tui.SelectSession
	runCodexSessionFunc        = runCodexSession
	runCodexNewSessionFn       = runCodexNewSession
	runCodexForkSessionFn      = runCodexForkSession
	findSessionWithProjectFunc = codexhistory.FindSessionForOpen
	ensureProxyPreferenceFunc  = ensureProxyPreference
	ensureProfileFunc          = ensureProfile
	persistProxyPreferenceFunc = persistProxyPreference
	initProfileInteractiveFunc = initProfileInteractive
	startTUIAutoUpdateFn       = startTUIAutoUpdate
)

const defaultRefreshInterval = 5 * time.Second

var historyTuiExcludedProjectRoots = [...]string{
	"/tmp",
	// macOS exposes /tmp as a symlink to /private/tmp, and Codex may record
	// either spelling as the session working directory.
	"/private/tmp",
}

func loadHistoryTuiProjects(ctx context.Context, codexDir string, excluded ...string) ([]codexhistory.Project, error) {
	projects, err := codexhistory.DiscoverProjectSummariesContext(ctx, codexDir)
	return filterHistoryTuiProjects(projects, excluded...), err
}

func filterHistoryTuiProjects(projects []codexhistory.Project, excluded ...string) []codexhistory.Project {
	if len(projects) == 0 {
		return projects
	}

	filtered := make([]codexhistory.Project, 0, len(projects))
	for _, project := range projects {
		path := historyTuiProjectPath(project)
		if historyTuiPathUnderExcludedRoot(path) || sessionexclude.Roots(excluded).Matches(path) {
			continue
		}
		filtered = append(filtered, project)
	}
	return filtered
}

func historyTuiProjectPath(project codexhistory.Project) string {
	if path := strings.TrimSpace(project.Path); path != "" {
		return path
	}
	for _, session := range project.Sessions {
		if path := strings.TrimSpace(session.ProjectPath); path != "" {
			return path
		}
	}
	return ""
}

func historyTuiPathUnderExcludedRoot(path string) bool {
	path = strings.TrimSpace(path)
	if path == "" {
		return false
	}

	return sessionexclude.Roots(historyTuiExcludedProjectRoots[:]).Matches(path)
}

func newHistoryCmd(root *rootOptions) *cobra.Command {
	var codexDir string
	var codexPath string
	var profileRef string

	cmd := &cobra.Command{
		Use:   "history",
		Short: "Inspect Codex history",
	}
	cmd.PersistentFlags().StringVar(&codexDir, "codex-dir", "", "Override Codex data dir (default: ~/.codex)")
	cmd.PersistentFlags().StringVar(&codexPath, "codex-path", "", "Override Codex CLI path (default: search PATH)")
	cmd.PersistentFlags().StringVar(&profileRef, "profile", "", "Proxy profile id or name")

	cmd.AddCommand(
		newHistoryTuiCmd(root, &codexDir, &codexPath, &profileRef),
		newHistoryExcludeCmd(root),
		newHistoryListCmd(root, &codexDir),
		newHistoryShowCmd(root, &codexDir),
		newHistoryOpenCmd(root, &codexDir, &codexPath, &profileRef),
	)
	return cmd
}

func newHistoryTuiCmd(root *rootOptions, codexDir *string, codexPath *string, profileRef *string) *cobra.Command {
	var refreshInterval time.Duration
	cmd := &cobra.Command{
		Use:   "tui",
		Short: "Browse history in a terminal UI",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runHistoryTui(cmd, root, *profileRef, *codexDir, *codexPath, refreshInterval)
		},
	}
	cmd.Flags().DurationVar(&refreshInterval, "refresh-interval", defaultRefreshInterval, "Auto-refresh interval (0 to disable)")
	return cmd
}

func newHistoryListCmd(root *rootOptions, codexDir *string) *cobra.Command {
	var pretty bool
	var includeHelper bool

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List discovered projects and sessions as JSON",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			defer func() { _ = codexhistory.CloseCaches() }()
			paths, err := resolveEffectivePaths(root.configPath, *codexDir, "")
			if err != nil {
				return err
			}
			projects, err := codexhistory.DiscoverProjects(paths.CodexDir)
			if err != nil && len(projects) == 0 {
				return err
			}
			if !includeHelper {
				projects = codexhistory.FilterUserVisibleProjects(projects)
			}
			payload := map[string]any{"projects": projects}
			out, err := json.MarshalIndent(payload, "", "  ")
			if err != nil {
				return err
			}
			if !pretty {
				out, err = json.Marshal(payload)
				if err != nil {
					return err
				}
			}
			_, _ = fmt.Fprintln(cmd.OutOrStdout(), string(out))
			return nil
		},
	}
	cmd.Flags().BoolVar(&pretty, "pretty", false, "Pretty-print JSON")
	cmd.Flags().BoolVar(&includeHelper, "include-helper", false, "Include codex-helper control/debug sessions")
	return cmd
}

func newHistoryShowCmd(root *rootOptions, codexDir *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "show <session-id>",
		Short: "Print full history for a session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			defer func() { _ = codexhistory.CloseCaches() }()
			sessionID := args[0]
			paths, err := resolveEffectivePaths(root.configPath, *codexDir, "")
			if err != nil {
				return err
			}
			session, err := codexhistory.FindSessionByID(paths.CodexDir, sessionID)
			if err != nil {
				return err
			}
			if session == nil {
				return fmt.Errorf("session %q not found", sessionID)
			}
			txt := codexhistory.FormatSession(*session)
			_, _ = fmt.Fprintln(cmd.OutOrStdout(), txt)
			return nil
		},
	}
	return cmd
}

func newHistoryOpenCmd(root *rootOptions, codexDir *string, codexPath *string, profileRef *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "open <session-id>",
		Short: "Open a session in Codex",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			defer func() { _ = codexhistory.CloseCaches() }()
			ctx, stop := withSignalContext(cmd.Context())
			defer stop()

			store, paths, err := newRootStore(root, *codexDir)
			if err != nil {
				return err
			}
			defer store.Close()

			useProxy, cfg, err := historyProxyPreference(ctx, store, *profileRef, cmd.ErrOrStderr())
			if err != nil {
				return err
			}

			var profile *config.Profile
			if useProxy {
				p, cfgWithProfile, err := ensureProfileFunc(ctx, store, *profileRef, true, cmd.OutOrStdout())
				if err != nil {
					return err
				}
				cfg = cfgWithProfile
				if cfg.ProxyEnabled == nil {
					enabled := true
					if err := persistProxyPreferenceFunc(store, enabled); err != nil {
						return err
					}
					cfg.ProxyEnabled = &enabled
				}
				profile = &p
			}
			sessionID := args[0]
			session, project, err := findSessionWithProjectFunc(paths.CodexDir, sessionID)
			if err != nil {
				return err
			}
			if session == nil {
				return fmt.Errorf("session %q not found", sessionID)
			}
			proj := codexhistory.Project{}
			if project != nil {
				proj = *project
			}
			return runCodexSessionFunc(
				ctx,
				root,
				store,
				profile,
				cfg.Instances,
				*session,
				proj,
				*codexPath,
				*codexDir,
				useProxy,
				cmd.ErrOrStderr(),
			)
		},
	}
	return cmd
}

func runHistoryTui(cmd *cobra.Command, root *rootOptions, profileRef string, codexDir string, codexPath string, refreshInterval time.Duration) error {
	ctx, stop := withSignalContext(cmd.Context())
	var skillsDone <-chan struct{}
	defer func() { _ = codexhistory.CloseCaches() }()
	defer func() {
		if ctx.Err() != nil {
			helperruntime.CancelStartup()
		}
		stop()
		if skillsDone != nil {
			<-skillsDone // The background owner closes SQLite before exit.
		}
	}()

	store, paths, err := newRootStore(root, codexDir)
	if err != nil {
		return err
	}
	defer store.Close()
	excluded, err := store.SessionExclusions()
	if err != nil {
		return err
	}
	backgroundStarted := false

	for {
		useProxy, cfg, err := historyProxyPreference(ctx, store, profileRef, cmd.ErrOrStderr())
		if err != nil {
			return err
		}
		var profile *config.Profile
		if useProxy {
			p, cfgWithProfile, err := ensureProfileFunc(ctx, store, profileRef, true, cmd.OutOrStdout())
			if err != nil {
				return err
			}
			cfg = cfgWithProfile
			if cfg.ProxyEnabled == nil {
				enabled := true
				if err := persistProxyPreferenceFunc(store, enabled); err != nil {
					return err
				}
				cfg.ProxyEnabled = &enabled
			}
			profile = &p
		}
		agentAutoApprove := resolveAAAEnabled(cfg)

		defaultCwd, _ := os.Getwd()
		var checkUpdate func(context.Context) update.Status
		if _, managed := helperruntime.Current(); !managed && helperruntime.AutoUpdateAllowed() {
			checkUpdate = func(ctx context.Context) update.Status {
				return update.CheckForUpdate(ctx, update.CheckOptions{InstalledVersion: version, Timeout: 8 * time.Second})
			}
		}
		loader := codexhistory.NewProjectSummaryLoader(paths.CodexDir, refreshInterval > 0)
		selection, err := selectSession(ctx, tui.Options{
			LoadProjects: func(ctx context.Context) ([]codexhistory.Project, error) {
				projects, _, err := loader.Load(ctx, nil)
				return filterHistoryTuiProjects(projects, excluded...), err
			},
			LoadChangedProjects: func(ctx context.Context) ([]codexhistory.Project, bool, error) {
				projects, changed, err := loader.Refresh(ctx)
				if !changed || err != nil {
					return nil, changed, err
				}
				return filterHistoryTuiProjects(projects, excluded...), true, nil
			},
			LoadInitialProjects: func(ctx context.Context, publish func([]codexhistory.Project)) ([]codexhistory.Project, error) {
				projects, _, err := loader.Load(ctx, func(recent []codexhistory.Project) {
					recent = filterHistoryTuiProjects(recent, excluded...)
					if len(codexhistory.FilterUserVisibleProjects(recent)) > 0 {
						publish(recent)
					}
				})
				return filterHistoryTuiProjects(projects, excluded...), err
			},
			Version:         version,
			ProxyEnabled:    useProxy,
			ProxyConfigured: len(cfg.Profiles) > 0,
			AAAEnabled:      agentAutoApprove,
			RefreshInterval: refreshInterval,
			DefaultCwd:      defaultCwd,
			OnReady: func() error {
				if err := helperruntime.Ready(); err != nil {
					return err
				}
				if !backgroundStarted {
					backgroundStarted = true
					skillsDone = startSkillsDailyAutoSync(ctx, paths)
					startTUIAutoUpdateFn(ctx)
				}
				return nil
			},
			PersistAAA: func(enabled bool) error {
				return persistAAAEnabled(store, enabled)
			},
			CheckUpdate: checkUpdate,
		})
		loader.Close()
		if err != nil {
			var upd tui.UpdateRequested
			if errors.As(err, &upd) {
				return handleUpdateAndRestart(ctx, cmd)
			}
			var skillsReq tui.SkillsRequested
			if errors.As(err, &skillsReq) {
				if err := runSkillsTextMenu(ctx, root, codexDir, cmd.InOrStdin(), cmd.OutOrStdout()); err != nil {
					return err
				}
				continue
			}
			var toggle tui.ProxyToggleRequested
			if errors.As(err, &toggle) {
				if toggle.Enable && toggle.RequireConfig {
					if _, err := initProfileInteractiveFunc(ctx, store); err != nil {
						return err
					}
				}
				if err := persistProxyPreferenceFunc(store, toggle.Enable); err != nil {
					return err
				}
				continue
			}
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		if selection == nil {
			return nil
		}
		if selection.Recent {
			// A duplicate outside the bounded startup view can change the
			// canonical file. Confirm the displayed target before dispatch.
			session, project, err := findSessionWithProjectFunc(paths.CodexDir, selection.SourceThreadID)
			if err != nil {
				return err
			}
			if session == nil || project == nil || session.FilePath != selection.Session.FilePath ||
				len(codexhistory.FilterUserVisibleProjects(filterHistoryTuiProjects([]codexhistory.Project{*project}, excluded...))) == 0 {
				return fmt.Errorf("session %q changed while loading history", selection.SourceThreadID)
			}
			selection.Session, selection.Project = *session, *project
		}
		if selection.Action == tui.SelectionActionFork {
			if selection.RowKind != tui.SelectionRowKindMain || strings.TrimSpace(selection.SourceThreadID) == "" || selection.SourceThreadID != strings.TrimSpace(selection.Session.SessionID) {
				return fmt.Errorf("fork selection is not bound to a main Codex thread")
			}
			return runCodexForkSessionFn(
				ctx,
				root,
				store,
				profile,
				cfg.Instances,
				selection.Session,
				selection.Project,
				codexPath,
				codexDir,
				selection.UseProxy,
				cmd.ErrOrStderr(),
			)
		}
		if selection.Cwd != "" {
			return runCodexNewSessionFn(
				ctx,
				root,
				store,
				profile,
				cfg.Instances,
				selection.Cwd,
				codexPath,
				codexDir,
				selection.UseProxy,
				cmd.ErrOrStderr(),
			)
		}
		return runCodexSessionFunc(
			ctx,
			root,
			store,
			profile,
			cfg.Instances,
			selection.Session,
			selection.Project,
			codexPath,
			codexDir,
			selection.UseProxy,
			cmd.ErrOrStderr(),
		)
	}
}

func historyProxyPreference(ctx context.Context, store *config.Store, profileRef string, out io.Writer) (bool, config.Config, error) {
	if strings.TrimSpace(profileRef) == "" {
		return ensureProxyPreferenceFunc(ctx, store, profileRef, out)
	}
	cfg, err := store.Load()
	if err != nil {
		return false, cfg, err
	}
	return true, cfg, nil
}
