package tui

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/mattn/go-runewidth"

	"github.com/baaaaaaaka/codex-helper/internal/codexhistory"
	"github.com/baaaaaaaka/codex-helper/internal/update"
)

type UpdateRequested struct{}

func (UpdateRequested) Error() string { return "update requested" }

type SkillsRequested struct{}

func (SkillsRequested) Error() string { return "skills requested" }

type ProxyToggleRequested struct {
	Enable        bool
	RequireConfig bool
}

func (ProxyToggleRequested) Error() string { return "proxy toggle requested" }

var errQuit = errors.New("quit")

const updateErrorDisplayDuration = 4 * time.Second
const previewLinesCacheMaxEntries = 6
const previewLinesCacheMaxBytes = 24 * 1024 * 1024

var newScreen = tcell.NewScreen
var loadingFrames = []string{"-", "\\", "|", "/"}

type Selection struct {
	Action         SelectionAction
	RowKind        SelectionRowKind
	SourceThreadID string
	Recent         bool
	Project        codexhistory.Project
	Session        codexhistory.Session
	Cwd            string
	UseProxy       bool
	UseAAA         bool
}

type SelectionAction string

const (
	SelectionActionOpen SelectionAction = "open"
	SelectionActionFork SelectionAction = "fork"
)

type SelectionRowKind string

const (
	SelectionRowKindNew      SelectionRowKind = "new"
	SelectionRowKindMain     SelectionRowKind = "main"
	SelectionRowKindSubagent SelectionRowKind = "subagent"
)

type Options struct {
	// LoadProjects returns a snapshot; callers must not mutate its slices after return.
	LoadProjects func(context.Context) ([]codexhistory.Project, error)
	// LoadChangedProjects lets an automatic refresh keep the current revision
	// when the source did not change.
	LoadChangedProjects func(context.Context) ([]codexhistory.Project, bool, error)
	// LoadInitialProjects can publish one usable recent snapshot before returning
	// the complete snapshot. It is called only at selector startup.
	LoadInitialProjects func(context.Context, func([]codexhistory.Project)) ([]codexhistory.Project, error)
	Version             string
	CheckUpdate         func(context.Context) update.Status
	PreviewMessages     int
	ProxyEnabled        bool
	ProxyConfigured     bool
	AAAEnabled          bool
	RefreshInterval     time.Duration
	PersistAAA          func(bool) error
	DefaultCwd          string
	// OnReady runs once after drawing the first frame, before handling input.
	OnReady func() error
}

type uiEvent struct {
	when time.Time
	kind string
}

func (e *uiEvent) When() time.Time { return e.when }

func postUIEventWithRetry(ctx context.Context, done <-chan struct{}, screen tcell.Screen, event *uiEvent) {
	for {
		err := screen.PostEvent(event)
		if err == nil || !errors.Is(err, tcell.ErrEventQFull) {
			return
		}

		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-done:
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-timer.C:
		}
	}
}

type previewEvent struct {
	cacheKey string
	meta     previewCacheMeta
	text     string
	err      error
}

const previewFilterVersion = codexhistory.SessionPreviewFilterVersion

type previewCacheMeta struct {
	path          string
	size          int64
	modTime       time.Time
	filterVersion string
	maxMessages   int
	revision      codexhistory.SessionFileRevision
}

func (m previewCacheMeta) equal(other previewCacheMeta) bool {
	return m.path == other.path &&
		m.size == other.size &&
		m.modTime.Equal(other.modTime) &&
		m.filterVersion == other.filterVersion &&
		m.maxMessages == other.maxMessages && m.revision == other.revision
}

type previewCacheEntry struct {
	text     string
	meta     previewCacheMeta
	revision string
}

type previewErrorEntry struct {
	message string
	meta    previewCacheMeta
}

type previewLinesCacheEntry struct {
	body      string
	bodyLines []string
	width     int
	key       string
	lines     []string
	cost      int
}

type projectLoadEvent struct {
	projects []codexhistory.Project
	err      error
	recent   bool
}

type updateEvent struct {
	checking bool
	status   *update.Status
}

type rect struct {
	y int
	x int
	h int
	w int
}

type layout struct {
	projects rect
	sessions rect
	preview  rect
	mode     string
}

type listState struct {
	selected int
	scroll   int
}

type previewState struct {
	scroll int
}

type projectItem struct {
	searchLabel   string
	label         string
	project       codexhistory.Project
	isCurrent     bool
	alwaysVisible bool
}

type sessionItem struct {
	searchLabel   string
	label         string
	session       codexhistory.Session
	subagent      codexhistory.SubagentSession
	parentSession codexhistory.Session
	kind          sessionItemKind
	alwaysVisible bool
}

type sessionItemKind string

const (
	sessionItemNew      sessionItemKind = "new"
	sessionItemMain     sessionItemKind = "main"
	sessionItemSubagent sessionItemKind = "subagent"
)

type selectionIdentity struct {
	project projectSelectionIdentity
	session sessionSelectionIdentity
}

type projectSelectionIdentity struct {
	path string
	key  string
}

type sessionSelectionIdentity struct {
	kind   sessionItemKind
	parent sessionObjectSelectionIdentity
	item   sessionObjectSelectionIdentity
}

type sessionObjectSelectionIdentity struct {
	sessionID string
	filePath  string
	agentID   string
}

type uiState struct {
	views             listViews
	projectRevision   uint64
	expansionRevision uint64
	workers           *uiWorkers
	layoutSubmitted   string
	layoutRequest     string
	layoutPending     bool
	previewCacheOrder []string
	previewCacheBytes int

	projects         []codexhistory.Project
	loadError        error
	projectsRecent   bool
	loadingProjects  bool
	loadingStartedAt time.Time
	focus            string
	lastListFocus    string
	inputMode        string
	inputBuffer      string
	projectFilter    string
	sessionFilter    string
	projectState     listState
	sessionState     listState
	previewState     previewState
	// currentSelection is captured from the last rendered frame; pendingSelection
	// reapplies it once after an automatic refresh has replaced the backing lists.
	currentSelection selectionIdentity
	pendingSelection selectionIdentity
	updateStatus     *update.Status
	updateChecking   bool
	updateErrorUntil time.Time
	updateErrorTimer *time.Timer

	proxyEnabled    bool
	proxyConfigured bool
	aaaEnabled      bool

	expandedSessions  map[string]bool
	previewInspected  bool
	previewCache      map[string]previewCacheEntry
	previewError      map[string]previewErrorEntry
	previewLoading    map[string]previewCacheMeta
	previewLines      previewLinesCacheEntry
	previewLinesCache map[string]previewLinesCacheEntry
	previewLinesOrder []string
	previewLinesBytes int
	previewSearch     string
	previewSearchBuf  string
	previewMatches    []int
	previewMatchIdx   int
	previewSearchKey  string
	statusHeight      int
}

func SelectSession(ctx context.Context, opts Options) (*Selection, error) {
	if opts.LoadProjects == nil {
		return nil, errors.New("LoadProjects is required")
	}

	state := &uiState{
		loadingProjects:   true,
		loadingStartedAt:  time.Now(),
		focus:             "projects",
		lastListFocus:     "projects",
		proxyEnabled:      opts.ProxyEnabled,
		proxyConfigured:   opts.ProxyConfigured,
		aaaEnabled:        opts.AAAEnabled,
		expandedSessions:  map[string]bool{},
		previewCache:      map[string]previewCacheEntry{},
		previewError:      map[string]previewErrorEntry{},
		previewLoading:    map[string]previewCacheMeta{},
		previewLinesCache: map[string]previewLinesCacheEntry{},
		statusHeight:      1,
	}

	screen, err := newScreen()
	if err != nil {
		return nil, err
	}
	if err := screen.Init(); err != nil {
		return nil, err
	}
	defer screen.Fini()

	done := make(chan struct{})
	defer close(done)
	loadCtx, cancelLoad := context.WithCancel(ctx)
	defer cancelLoad()
	loadingTickerCtx, cancelLoadingTicker := context.WithCancel(ctx)
	defer cancelLoadingTicker()

	projectLoadCh := make(chan projectLoadEvent, 1)
	go func() {
		send := func(ev projectLoadEvent) {
			select {
			case <-done:
				return
			case <-loadCtx.Done():
				return
			case projectLoadCh <- ev:
			}
			postUIEventWithRetry(loadCtx, done, screen, &uiEvent{when: time.Now(), kind: "load"})
		}
		var projects []codexhistory.Project
		var err error
		if opts.LoadInitialProjects != nil {
			projects, err = opts.LoadInitialProjects(loadCtx, func(recent []codexhistory.Project) {
				if len(recent) > 0 {
					send(projectLoadEvent{projects: recent, recent: true})
				}
			})
		} else {
			projects, err = opts.LoadProjects(loadCtx)
		}
		send(projectLoadEvent{projects: projects, err: err})
	}()

	go func() {
		ticker := time.NewTicker(125 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				postUIEventWithRetry(loadingTickerCtx, done, screen, &uiEvent{when: time.Now(), kind: "loading"})
			case <-done:
				return
			case <-loadingTickerCtx.Done():
				return
			}
		}
	}()

	updateCh := make(chan updateEvent, 2)
	if opts.CheckUpdate != nil {
		state.updateChecking = true
		go func() {
			ticker := time.NewTicker(5 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case updateCh <- updateEvent{checking: true}:
				default:
				}
				screen.PostEvent(&uiEvent{when: time.Now(), kind: "update"})

				st := opts.CheckUpdate(ctx)
				ev := updateEvent{checking: false, status: &st}
				select {
				case updateCh <- ev:
				default:
					<-updateCh
					updateCh <- ev
				}
				screen.PostEvent(&uiEvent{when: time.Now(), kind: "update"})

				select {
				case <-ticker.C:
				case <-done:
					return
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	previewCh := make(chan previewEvent, 8)
	state.workers = newUIWorkers(loadCtx, done, screen, opts)

	if opts.RefreshInterval > 0 {
		interval := opts.RefreshInterval
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					screen.PostEvent(&uiEvent{when: time.Now(), kind: "refresh"})
				case <-done:
					return
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() {
		select {
		case <-done:
			return
		case <-ctx.Done():
		}
		postUIEventWithRetry(ctx, done, screen, &uiEvent{when: time.Now(), kind: "quit"})
	}()

	ready := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state.applyWorkerResults()
		if err := draw(screen, state, opts, previewCh); err != nil {
			return nil, err
		}
		if !ready {
			ready = true
			if opts.OnReady != nil {
				if err := opts.OnReady(); err != nil {
					return nil, err
				}
			}
		}
		ev := screen.PollEvent()

		switch tev := ev.(type) {
		case *uiEvent:
			switch tev.kind {
			case "quit":
				return nil, ctx.Err()
			case "load":
				for {
					select {
					case ev := <-projectLoadCh:
						cancelLoadingTicker()
						state.loadingProjects = ev.recent
						if ev.err == nil || len(state.projects) == 0 {
							state.pendingSelection = state.currentSelection
							state.projects = ev.projects
							state.projectsRecent = ev.recent
							state.projectRevision++
							state.previewInspected = false
						}
						state.loadError = ev.err
					default:
						goto nextEvent
					}
				}
			case "update":
				for {
					select {
					case ev := <-updateCh:
						if ev.checking {
							state.updateChecking = true
						}
						if ev.status != nil {
							state.updateStatus = ev.status
							state.updateChecking = false
							if ev.status.Error != "" && !ev.status.Supported {
								until := time.Now().Add(updateErrorDisplayDuration)
								state.updateErrorUntil = until
								if state.updateErrorTimer != nil {
									state.updateErrorTimer.Stop()
								}
								state.updateErrorTimer = time.AfterFunc(time.Until(until), func() {
									screen.PostEvent(&uiEvent{when: time.Now(), kind: "update"})
								})
							} else {
								state.updateErrorUntil = time.Time{}
								if state.updateErrorTimer != nil {
									state.updateErrorTimer.Stop()
									state.updateErrorTimer = nil
								}
							}
						}
					default:
						goto nextEvent
					}
				}
			case "refresh":
				state.previewInspected = false
				if !state.loadingProjects {
					refreshStatePreserveSelection(ctx, state, opts)
				}
			case "preview":
				for {
					select {
					case ev := <-previewCh:
						applyPreviewEvent(state, ev)
					default:
						goto nextEvent
					}
				}
			}
		nextEvent:
			continue
		case *tcell.EventResize:
			screen.Sync()
			continue
		case *tcell.EventKey:
			selection, err := handleKey(ctx, screen, state, opts, tev)
			if err != nil {
				if errors.Is(err, errQuit) {
					return nil, nil
				}
				return nil, err
			}
			if selection != nil {
				return selection, nil
			}
		}
	}
}

func handleKey(
	ctx context.Context,
	screen tcell.Screen,
	state *uiState,
	opts Options,
	ev *tcell.EventKey,
) (*Selection, error) {
	if state.inputMode != "" {
		switch ev.Key() {
		case tcell.KeyESC:
			if state.inputMode == "preview" {
				state.previewSearchBuf = state.previewSearch
			}
			state.inputMode = ""
			state.inputBuffer = ""
			return nil, nil
		case tcell.KeyEnter:
			if state.inputMode == "projects" {
				state.projectFilter = strings.TrimSpace(state.inputBuffer)
			}
			if state.inputMode == "sessions" {
				state.sessionFilter = strings.TrimSpace(state.inputBuffer)
			}
			if state.inputMode == "preview" {
				state.previewSearch = strings.TrimSpace(state.previewSearchBuf)
				state.previewSearchBuf = state.previewSearch
				state.previewMatchIdx = 0
				state.previewSearchKey = ""
			}
			state.inputMode = ""
			state.inputBuffer = ""
			return nil, nil
		case tcell.KeyBackspace, tcell.KeyBackspace2:
			if len(state.inputBuffer) > 0 {
				state.inputBuffer = state.inputBuffer[:len(state.inputBuffer)-1]
			}
			if state.inputMode == "preview" && len(state.previewSearchBuf) > 0 {
				state.previewSearchBuf = state.previewSearchBuf[:len(state.previewSearchBuf)-1]
			}
			return nil, nil
		case tcell.KeyRune:
			ch := ev.Rune()
			if ch >= 32 && ch <= 126 {
				state.inputBuffer += string(ch)
				if state.inputMode == "preview" {
					state.previewSearchBuf += string(ch)
				}
			}
			return nil, nil
		default:
			return nil, nil
		}
	}

	switch ev.Key() {
	case tcell.KeyCtrlU:
		if state.updateStatus != nil && state.updateStatus.Supported && state.updateStatus.UpdateAvailable {
			return nil, UpdateRequested{}
		}
		return nil, nil
	case tcell.KeyCtrlK:
		return nil, SkillsRequested{}
	case tcell.KeyCtrlP:
		enable := !state.proxyEnabled
		if enable && !state.proxyConfigured {
			return nil, ProxyToggleRequested{Enable: true, RequireConfig: true}
		}
		return nil, ProxyToggleRequested{Enable: enable}
	case tcell.KeyCtrlA:
		enable := !state.aaaEnabled
		if opts.PersistAAA != nil {
			if err := opts.PersistAAA(enable); err != nil {
				return nil, err
			}
		}
		state.aaaEnabled = enable
		return nil, nil
	case tcell.KeyCtrlR:
		if state.loadingProjects {
			return nil, nil
		}
		refreshState(ctx, state, opts)
		return nil, nil
	case tcell.KeyCtrlC:
		return nil, errQuit
	case tcell.KeyESC:
		return nil, errQuit
	case tcell.KeyRune:
		switch ev.Rune() {
		case 'q', 'Q':
			return nil, errQuit
		case 'r', 'R':
			if state.loadingProjects {
				return nil, nil
			}
			refreshState(ctx, state, opts)
			return nil, nil
		case '/':
			if state.focus == "projects" {
				state.inputMode = "projects"
				state.inputBuffer = state.projectFilter
			} else if state.focus == "sessions" {
				state.inputMode = "sessions"
				state.inputBuffer = state.sessionFilter
			} else if state.focus == "preview" {
				state.inputMode = "preview"
				state.previewSearchBuf = state.previewSearch
			}
			return nil, nil
		case 'h', 'H':
			if state.focus == "preview" {
				state.focus = state.lastListFocus
			} else {
				state.focus = "projects"
				state.lastListFocus = "projects"
			}
			return nil, nil
		case 'l', 'L':
			if state.focus == "projects" {
				state.focus = "sessions"
				state.lastListFocus = "sessions"
			} else if state.focus == "sessions" {
				state.focus = "preview"
			} else {
				state.focus = state.lastListFocus
			}
			return nil, nil
		case 'n', 'N':
			if state.focus == "preview" && len(state.previewMatches) > 0 {
				layoutMode := computeLayout(screen, max(1, state.statusHeight))
				if ev.Rune() == 'n' {
					state.previewMatchIdx = (state.previewMatchIdx + 1) % len(state.previewMatches)
				} else {
					state.previewMatchIdx = (state.previewMatchIdx - 1 + len(state.previewMatches)) % len(state.previewMatches)
				}
				matchLine := state.previewMatches[state.previewMatchIdx]
				state.previewState.scroll = previewScrollToMatch(matchLine, max(0, layoutMode.preview.h-2))
				return nil, nil
			}
		}
	case tcell.KeyTab:
		if state.focus == "projects" {
			state.focus = "sessions"
			state.lastListFocus = "sessions"
		} else if state.focus == "sessions" {
			state.focus = "preview"
		} else {
			state.focus = "projects"
			state.lastListFocus = "projects"
		}
		return nil, nil
	case tcell.KeyLeft:
		if state.focus == "preview" {
			state.focus = state.lastListFocus
		} else {
			state.focus = "projects"
			state.lastListFocus = "projects"
		}
		return nil, nil
	case tcell.KeyRight:
		if state.focus == "projects" {
			state.focus = "sessions"
			state.lastListFocus = "sessions"
		} else if state.focus == "sessions" {
			state.focus = "preview"
		} else {
			state.focus = state.lastListFocus
		}
		return nil, nil
	}

	layoutMode := computeLayout(screen, max(1, state.statusHeight))
	listFocus := state.focus
	if layoutMode.mode == "1col" && state.focus == "preview" {
		listFocus = state.lastListFocus
	}

	filteredProjects := state.projectItems(opts)
	state.projectState.clamp(len(filteredProjects))
	selectedProject := selectedProject(filteredProjects, state.projectState.selected)

	filteredSessions := state.sessionItems(selectedProject)
	state.sessionState.clamp(len(filteredSessions))
	selectedItem, selectedOk := selectedSessionItem(filteredSessions, state.sessionState.selected)
	selectedSession, selectedSubagent, selectedIsNew := sessionSelection(selectedItem)
	if !selectedOk {
		selectedSession = nil
		selectedSubagent = nil
		selectedIsNew = false
	}

	enterPressed := ev.Key() == tcell.KeyEnter || ev.Key() == tcell.KeyCtrlJ || ev.Key() == tcell.KeyCtrlM
	if ev.Key() == tcell.KeyRune {
		if ev.Rune() == '\n' || ev.Rune() == '\r' {
			enterPressed = true
		}
	}
	if shouldShowLoadingRows(state) && enterPressed {
		return nil, nil
	}

	if ev.Key() == tcell.KeyCtrlO {
		if listFocus != "sessions" {
			return nil, nil
		}
		if !selectedOk || selectedItem.kind == sessionItemNew {
			return nil, nil
		}
		parentID := sessionItemParentID(selectedItem)
		if parentID == "" {
			return nil, nil
		}
		state.expandedSessions[parentID] = !state.expandedSessions[parentID]
		state.expansionRevision++
		filteredSessions = state.sessionItems(selectedProject)
		state.sessionState.clamp(len(filteredSessions))
		if idx := findSessionIndex(filteredSessions, parentID); idx >= 0 {
			state.sessionState.selected = idx
			state.sessionState.ensureVisible(layoutMode.sessions.h-2, len(filteredSessions))
		}
		return nil, nil
	}

	if ev.Key() == tcell.KeyCtrlN {
		if cwd := newSessionCwd(selectedProject, opts.DefaultCwd); cwd != "" {
			return &Selection{Project: selectedProject, Cwd: cwd, UseProxy: state.proxyEnabled, UseAAA: state.aaaEnabled}, nil
		}
		return nil, nil
	}

	if ev.Key() == tcell.KeyRune && (ev.Rune() == 'f' || ev.Rune() == 'F') {
		if listFocus != "sessions" || !selectedOk || selectedItem.kind != sessionItemMain || selectedSession == nil {
			return nil, nil
		}
		return &Selection{
			Action:         SelectionActionFork,
			RowKind:        SelectionRowKindMain,
			SourceThreadID: strings.TrimSpace(selectedSession.SessionID),
			Recent:         state.projectsRecent,
			Project:        selectedProject,
			Session:        *selectedSession,
			UseProxy:       state.proxyEnabled,
			UseAAA:         state.aaaEnabled,
		}, nil
	}

	if enterPressed {
		if selectedSession != nil {
			rowKind := SelectionRowKindMain
			if selectedItem.kind == sessionItemSubagent {
				rowKind = SelectionRowKindSubagent
			}
			return &Selection{
				Action:         SelectionActionOpen,
				RowKind:        rowKind,
				SourceThreadID: strings.TrimSpace(selectedSession.SessionID),
				Recent:         state.projectsRecent,
				Project:        selectedProject,
				Session:        *selectedSession,
				UseProxy:       state.proxyEnabled,
				UseAAA:         state.aaaEnabled,
			}, nil
		}
		if selectedIsNew {
			if cwd := newSessionCwd(selectedProject, opts.DefaultCwd); cwd != "" {
				return &Selection{Project: selectedProject, Cwd: cwd, UseProxy: state.proxyEnabled, UseAAA: state.aaaEnabled}, nil
			}
		}
	}

	if state.focus == "preview" && isPreviewNavKey(ev) {
		lines := wrappedPreviewLinesForSelection(state, selectedProject, selectedSession, selectedSubagent, selectedIsNew, opts, max(0, layoutMode.preview.w-2))
		if !state.layoutPending {
			applyPreviewNavigation(&state.previewState, len(lines), max(0, layoutMode.preview.h-2), ev)
		}
		return nil, nil
	}

	if listFocus == "projects" {
		prev := state.projectState.selected
		applyListNavigation(&state.projectState, len(filteredProjects), layoutMode.projects.h-2, ev)
		if state.projectState.selected != prev {
			state.sessionState.selected = 0
			state.sessionState.scroll = 0
			state.previewState.scroll = 0
		}
		return nil, nil
	}

	if listFocus == "sessions" {
		prev := state.sessionState.selected
		applyListNavigation(&state.sessionState, len(filteredSessions), layoutMode.sessions.h-2, ev)
		if state.sessionState.selected != prev {
			state.previewState.scroll = 0
		}
		return nil, nil
	}

	if state.focus == "preview" {
		lines := wrappedPreviewLinesForSelection(state, selectedProject, selectedSession, selectedSubagent, selectedIsNew, opts, max(0, layoutMode.preview.w-2))
		if !state.layoutPending {
			applyPreviewNavigation(&state.previewState, len(lines), max(0, layoutMode.preview.h-2), ev)
		}
		return nil, nil
	}

	return nil, nil
}

func refreshState(ctx context.Context, state *uiState, opts Options) {
	state.previewInspected = false
	if state.workers != nil {
		state.workers.requestRefresh(false)
		return
	}
	projects, err := opts.LoadProjects(ctx)
	if err != nil {
		state.loadError = err
		return
	}
	state.loadError = nil
	state.projects = projects
	state.projectRevision++
	state.projectState = listState{}
	state.sessionState = listState{}
	state.previewState = previewState{}
	state.currentSelection = selectionIdentity{}
	state.pendingSelection = selectionIdentity{}
}

func refreshStatePreserveSelection(ctx context.Context, state *uiState, opts Options) {
	if state.workers != nil {
		state.workers.requestRefresh(true)
		return
	}
	selection := state.currentSelection
	projects, err := opts.LoadProjects(ctx)
	if err != nil {
		state.loadError = err
		return
	}
	state.loadError = nil
	state.projects = projects
	state.projectRevision++
	state.pendingSelection = selection
}

func computeLayout(screen tcell.Screen, statusHeight int) layout {
	maxX, maxY := screen.Size()
	if statusHeight <= 0 {
		statusHeight = 1
	}
	if maxY > 0 {
		statusHeight = clamp(statusHeight, 1, maxY)
	}
	usableH := max(1, maxY-statusHeight)

	if maxX >= 120 && usableH >= 10 {
		leftW := min(40, max(24, maxX/4))
		midW := min(60, max(32, maxX/3))
		rightW := max(20, maxX-leftW-midW)
		return layout{
			projects: rect{y: 0, x: 0, h: usableH, w: leftW},
			sessions: rect{y: 0, x: leftW, h: usableH, w: midW},
			preview:  rect{y: 0, x: leftW + midW, h: usableH, w: rightW},
			mode:     "3col",
		}
	}

	if maxX >= 80 && usableH >= 10 {
		leftW := min(40, max(24, maxX/3))
		rightW := maxX - leftW
		convH := max(6, int(float64(usableH)*0.6))
		prevH := max(3, usableH-convH)
		return layout{
			projects: rect{y: 0, x: 0, h: usableH, w: leftW},
			sessions: rect{y: 0, x: leftW, h: convH, w: rightW},
			preview:  rect{y: convH, x: leftW, h: prevH, w: rightW},
			mode:     "2col",
		}
	}

	listH := max(1, int(float64(usableH)*0.6))
	if usableH > 1 {
		listH = clamp(listH, 1, usableH-1)
	}
	return layout{
		projects: rect{y: 0, x: 0, h: listH, w: maxX},
		sessions: rect{y: 0, x: 0, h: listH, w: maxX},
		preview:  rect{y: listH, x: 0, h: usableH - listH, w: maxX},
		mode:     "1col",
	}
}

func draw(screen tcell.Screen, state *uiState, opts Options, previewCh chan<- previewEvent) error {
	screen.Clear()

	filteredProjects := state.projectItems(opts)
	selectedProject, filteredSessions, selectedItem, selectedOk := resolveSelectionForDraw(state, filteredProjects)
	selectedSession, selectedSubagent, selectedIsNew := sessionSelection(selectedItem)
	if !selectedOk {
		selectedSession = nil
		selectedSubagent = nil
		selectedIsNew = false
	}

	projectFilter := state.projectFilter
	sessionFilter := state.sessionFilter
	if state.inputMode == "projects" {
		projectFilter = state.inputBuffer
	}
	if state.inputMode == "sessions" {
		sessionFilter = state.inputBuffer
	}

	if selectedSession != nil || selectedSubagent != nil {
		ensurePreview(screen, state, opts, selectedSession, selectedSubagent, previewCh)
	} else if state.workers != nil {
		state.selectPreviewRead("")
	}

	proxyLabel := "Proxy mode (Ctrl+P): off"
	if state.proxyEnabled {
		proxyLabel = "Proxy mode (Ctrl+P): on"
	}
	aaaLabel := "AAA mode (Ctrl+A): off"
	aaaStyle := tcell.StyleDefault.Reverse(true)
	if state.aaaEnabled {
		aaaLabel = "[!] AAA mode (Ctrl+A): on"
		aaaStyle = aaaStyle.Foreground(tcell.ColorYellow)
	}
	baseStatusStyle := tcell.StyleDefault.Reverse(true)
	newSessionPath := newSessionCwd(selectedProject, opts.DefaultCwd)
	openLabel := "Enter: open"
	newHint := ""
	if newSessionPath != "" {
		newHint = "  Ctrl+N: new"
		if selectedIsNew {
			openLabel = "Enter: new"
		}
	}
	statusSegments := []statusSegment{
		{text: "Tab/Left/Right: switch  /: search  Ctrl+O: subagents  " + openLabel + "  f: fork  r: refresh" + newHint + "  " + proxyLabel + "  ", style: baseStatusStyle},
		{text: aaaLabel + "  ", style: aaaStyle},
		{text: "  q: quit", style: baseStatusStyle},
	}
	if shouldShowLoadingRows(state) {
		statusSegments = []statusSegment{
			{text: loadingStatusText(state) + "  " + proxyLabel + "  ", style: baseStatusStyle},
			{text: aaaLabel + "  ", style: aaaStyle},
			{text: "  q: quit", style: baseStatusStyle},
		}
	} else if state.inputMode != "" {
		statusSegments = []statusSegment{
			{text: "Type to search. Enter: apply  Esc: cancel  " + proxyLabel + "  ", style: baseStatusStyle},
			{text: aaaLabel + "  ", style: aaaStyle},
		}
	} else if state.focus == "preview" {
		statusSegments = []statusSegment{
			{text: "Up/Down PgUp/PgDn Home/End: scroll  /: search  Ctrl+O: subagents  " + openLabel + "  f: fork  Tab/Left/Right: switch" + newHint + "  " + proxyLabel + "  ", style: baseStatusStyle},
			{text: aaaLabel + "  ", style: aaaStyle},
			{text: "  q: quit", style: baseStatusStyle},
		}
		if state.previewSearch != "" && len(state.previewMatches) > 0 {
			statusSegments = append(statusSegments, statusSegment{text: "  n/N: next/prev", style: baseStatusStyle})
		}
	}
	if state.loadError != nil {
		if len(state.projects) == 0 && newSessionPath != "" {
			statusSegments = []statusSegment{
				{text: "No history found. " + openLabel + "  " + proxyLabel + "  ", style: baseStatusStyle},
				{text: aaaLabel + "  ", style: aaaStyle},
				{text: "  q: quit", style: baseStatusStyle},
			}
		} else {
			statusSegments = []statusSegment{
				{text: fmt.Sprintf("Load error: %v", state.loadError), style: baseStatusStyle},
				{text: aaaLabel, style: aaaStyle},
			}
		}
	}

	showUpdateError := state.updateStatus != nil &&
		!state.updateStatus.Supported &&
		state.updateStatus.Error != "" &&
		!state.updateErrorUntil.IsZero() &&
		time.Now().Before(state.updateErrorUntil)

	if state.loadError == nil && showUpdateError && state.inputMode == "" {
		statusSegments = []statusSegment{
			{text: fmt.Sprintf("Update check failed: %s", state.updateStatus.Error), style: baseStatusStyle},
			{text: aaaLabel, style: aaaStyle},
		}
	}
	if state.loadingProjects && len(state.projects) > 0 {
		statusSegments = append(statusSegments, statusSegment{text: "  Indexing remaining history…", style: baseStatusStyle})
	}

	updateRight := versionLabel(opts.Version)
	updateBold := false
	if state.updateStatus == nil && state.updateChecking {
		updateRight = updateRight + " checking"
	} else if state.updateStatus != nil {
		if state.updateStatus.Supported {
			if state.updateStatus.UpdateAvailable {
				updateRight = updateRight + "  Ctrl+U upgrade"
				updateBold = true
			} else {
				updateRight = updateRight + " latest"
			}
		} else if showUpdateError {
			updateRight = updateRight + " update failed"
			updateBold = true
		}
	}

	maxX, maxY := screen.Size()
	statusLines := buildStatusLines(maxX, statusSegments, updateRight, updateBold)
	if maxY > 0 && len(statusLines) > maxY {
		statusLines = statusLines[len(statusLines)-maxY:]
	}
	state.statusHeight = max(1, len(statusLines))

	layoutMode := computeLayout(screen, state.statusHeight)
	state.projectState.ensureVisible(layoutMode.projects.h-2, len(filteredProjects))
	state.sessionState.ensureVisible(layoutMode.sessions.h-2, len(filteredSessions))

	listFocus := state.focus
	if layoutMode.mode == "1col" && state.focus == "preview" {
		listFocus = state.lastListFocus
	}

	if layoutMode.mode == "1col" {
		projectRows := renderProjectRows(filteredProjects, listFocus == "projects", state.projectState, layoutMode.projects.w-2, layoutMode.projects.h-2)
		sessionRows := renderSessionRows(filteredSessions, listFocus == "sessions", state.sessionState, layoutMode.projects.h-2)
		if shouldShowLoadingRows(state) {
			projectRows = loadingRows(state, layoutMode.projects.h-2)
			sessionRows = loadingRows(state, layoutMode.projects.h-2)
		}

		title := "Projects"
		listFilter := projectFilter
		if listFocus == "sessions" {
			title = "Sessions"
			listFilter = sessionFilter
		}
		drawBox(screen, layoutMode.projects, title, listFocus != "preview", listFilter)
		drawList(
			screen,
			layoutMode.projects,
			projectRows,
		)
		if listFocus == "sessions" {
			drawList(
				screen,
				layoutMode.projects,
				sessionRows,
			)
		}
	} else {
		projectRows := renderProjectRows(filteredProjects, state.focus == "projects", state.projectState, layoutMode.projects.w-2, layoutMode.projects.h-2)
		sessionRows := renderSessionRows(filteredSessions, state.focus == "sessions", state.sessionState, layoutMode.sessions.h-2)
		if shouldShowLoadingRows(state) {
			projectRows = loadingRows(state, layoutMode.projects.h-2)
			sessionRows = loadingRows(state, layoutMode.sessions.h-2)
		}

		drawBox(screen, layoutMode.projects, "Projects", state.focus == "projects", projectFilter)
		drawList(
			screen,
			layoutMode.projects,
			projectRows,
		)

		drawBox(screen, layoutMode.sessions, "Sessions", state.focus == "sessions", sessionFilter)
		drawList(
			screen,
			layoutMode.sessions,
			sessionRows,
		)
	}

	previewFilter := ""
	if state.inputMode == "preview" {
		previewFilter = state.previewSearchBuf
	} else if state.previewSearch != "" {
		previewFilter = state.previewSearch
	}
	drawBox(screen, layoutMode.preview, "Preview", state.focus == "preview", previewFilter)
	lines := wrappedPreviewLinesForSelection(state, selectedProject, selectedSession, selectedSubagent, selectedIsNew, opts, max(0, layoutMode.preview.w-2))
	viewH := max(0, layoutMode.preview.h-2)
	if !state.layoutPending {
		state.previewState.scroll = clamp(state.previewState.scroll, 0, max(0, len(lines)-viewH))
	}

	previewKey := state.previewLines.key + "|search:" + state.previewSearch
	if state.workers == nil && previewKey != state.previewSearchKey {
		state.previewSearchKey = previewKey
		if state.previewSearch != "" {
			state.previewMatches = previewFindMatches(lines, state.previewSearch)
			state.previewMatchIdx = clamp(state.previewMatchIdx, 0, max(0, len(state.previewMatches)-1))
			if len(state.previewMatches) > 0 {
				state.previewMatchIdx = 0
				state.previewState.scroll = previewScrollToMatch(state.previewMatches[0], viewH)
			}
		} else {
			state.previewMatches = nil
			state.previewMatchIdx = 0
		}
	}

	lineAttrs := map[int]tcell.Style{}
	if len(state.previewMatches) > 0 {
		matchLine := state.previewMatches[state.previewMatchIdx]
		lineAttrs[matchLine] = tcell.StyleDefault.Reverse(true)
	}

	previewScroll := state.previewState.scroll
	if state.layoutPending {
		previewScroll = 0
	}
	drawPreview(screen, layoutMode.preview, lines, previewScroll, lineAttrs)

	drawStatusLines(screen, statusLines)
	screen.Show()
	return nil
}

func ensurePreview(
	screen tcell.Screen,
	state *uiState,
	opts Options,
	session *codexhistory.Session,
	subagent *codexhistory.SubagentSession,
	previewCh chan<- previewEvent,
) {
	cacheKey := previewCacheKey(session, subagent)
	filePath := previewFilePath(session, subagent)
	if cacheKey == "" || filePath == "" {
		if state.workers != nil {
			state.selectPreviewRead("")
		}
		return
	}
	if state.workers != nil {
		state.selectPreviewRead(cacheKey)
		if state.previewInspected {
			return
		}
		state.previewInspected = true
	}
	maxMessages := opts.PreviewMessages
	meta, err := previewCacheMetaFor(filePath, maxMessages)
	if err != nil {
		state.previewError[cacheKey] = previewErrorEntry{message: err.Error(), meta: meta}
		state.forgetPreview(cacheKey)
		delete(state.previewLoading, cacheKey)
		return
	}
	if entry, ok := state.previewCache[cacheKey]; ok && entry.meta.equal(meta) {
		return
	}
	if errEntry, ok := state.previewError[cacheKey]; ok && errEntry.meta.equal(meta) {
		return
	}
	if loadingMeta, ok := state.previewLoading[cacheKey]; ok {
		if loadingMeta.equal(meta) {
			return
		}
		delete(state.previewError, cacheKey)
	}
	delete(state.previewError, cacheKey)
	state.previewLoading[cacheKey] = meta

	if state.workers != nil {
		state.workers.read.submit(previewReadJob{key: cacheKey, meta: meta})
		return
	}
	go func(key string, path string, meta previewCacheMeta) {
		text, err := codexhistory.ReadSessionPreviewText(path, meta.maxMessages, 0)
		previewCh <- previewEvent{cacheKey: key, meta: meta, text: text, err: err}
		screen.PostEvent(&uiEvent{when: time.Now(), kind: "preview"})
	}(cacheKey, filePath, meta)
}

func previewCacheMetaFor(filePath string, maxMessages int) (previewCacheMeta, error) {
	meta := previewCacheMeta{
		path:          strings.TrimSpace(filePath),
		filterVersion: previewFilterVersion,
		maxMessages:   maxMessages,
	}
	info, err := os.Stat(meta.path)
	if err != nil {
		return meta, err
	}
	meta.size = info.Size()
	meta.modTime = info.ModTime()
	meta.revision = codexhistory.SessionRevision(meta.path, info)
	return meta, nil
}

func applyPreviewEvent(state *uiState, ev previewEvent) {
	if state == nil || ev.cacheKey == "" {
		return
	}
	loadingMeta, ok := state.previewLoading[ev.cacheKey]
	if !ok || !loadingMeta.equal(ev.meta) {
		return
	}
	delete(state.previewLoading, ev.cacheKey)
	if ev.err != nil {
		state.previewError[ev.cacheKey] = previewErrorEntry{message: ev.err.Error(), meta: ev.meta}
		return
	}
	revision := previewMetaRevision(ev.meta)
	if old, ok := state.previewCache[ev.cacheKey]; ok && old.text == ev.text {
		revision = previewCacheEntryRevision(old)
	}
	state.rememberPreview(ev.cacheKey, previewCacheEntry{text: ev.text, meta: ev.meta, revision: revision})
	delete(state.previewError, ev.cacheKey)
}

func buildProjectItems(projects []codexhistory.Project, defaultCwd string) []projectItem {
	orderedProjects := codexhistory.FilterUserVisibleProjects(projects)
	orderedProjects = append([]codexhistory.Project(nil), orderedProjects...)
	sort.SliceStable(orderedProjects, func(i, j int) bool {
		return projectLess(orderedProjects[i], orderedProjects[j])
	})

	items := make([]projectItem, 0, len(orderedProjects)+1)
	currentPath := strings.TrimSpace(defaultCwd)
	currentResolved := normalizePathForCompare(currentPath)
	currentIdx := -1

	for _, project := range orderedProjects {
		label := projectSearchLabel(project)
		isCurrent := currentResolved != "" && isSamePath(project.Path, currentResolved)
		items = append(items, projectItem{
			label:         label,
			project:       project,
			isCurrent:     isCurrent,
			alwaysVisible: isCurrent,
		})
		if isCurrent {
			currentIdx = len(items) - 1
		}
	}

	if currentResolved != "" {
		if currentIdx == -1 {
			project := codexhistory.Project{Path: currentPath}
			items = append([]projectItem{{
				label:         projectSearchLabel(project),
				project:       project,
				isCurrent:     true,
				alwaysVisible: true,
			}}, items...)
		} else if currentIdx != 0 {
			cur := items[currentIdx]
			items = append([]projectItem{cur}, append(items[:currentIdx], items[currentIdx+1:]...)...)
		}
	}

	return items
}

func buildSessionItems(project codexhistory.Project, expanded map[string]bool) []sessionItem {
	items := []sessionItem{{
		label:         "(New Agent)",
		kind:          sessionItemNew,
		alwaysVisible: true,
	}}
	for _, session := range codexhistory.FilterUserVisibleSessions(project.Sessions) {
		title := session.DisplayTitle()
		ts := "unknown"
		if !session.ModifiedAt.IsZero() {
			ts = session.ModifiedAt.Format("2006-01-02 15:04")
		}
		marker := "   "
		if len(session.Subagents) > 0 {
			if expanded != nil && expanded[session.SessionID] {
				marker = "[-]"
			} else {
				marker = "[+]"
			}
		}
		label := fmt.Sprintf("%s %s  (%s)", marker, title, ts)
		items = append(items, sessionItem{
			label:   label,
			session: session,
			kind:    sessionItemMain,
		})
		if expanded != nil && expanded[session.SessionID] {
			for _, sub := range session.Subagents {
				subTitle := sub.DisplayTitle()
				subTS := "unknown"
				if !sub.ModifiedAt.IsZero() {
					subTS = sub.ModifiedAt.Format("2006-01-02 15:04")
				}
				subLabel := fmt.Sprintf("  |- subagent %s  (%s)", subTitle, subTS)
				items = append(items, sessionItem{
					label:         subLabel,
					subagent:      sub,
					parentSession: session,
					kind:          sessionItemSubagent,
				})
			}
		}
	}
	return items
}

func projectSearchLabel(project codexhistory.Project) string {
	label := strings.TrimSpace(project.Path)
	if label == "" {
		label = strings.TrimSpace(project.Key)
	}
	if label == "" {
		label = "Unknown project"
	}
	return label
}

func projectLess(left, right codexhistory.Project) bool {
	leftTime := projectModifiedAt(left)
	rightTime := projectModifiedAt(right)
	switch {
	case leftTime.IsZero() && !rightTime.IsZero():
		return false
	case !leftTime.IsZero() && rightTime.IsZero():
		return true
	case !leftTime.Equal(rightTime):
		return leftTime.After(rightTime)
	}
	return projectSortKey(left) < projectSortKey(right)
}

func projectModifiedAt(project codexhistory.Project) time.Time {
	var latest time.Time
	for _, session := range project.Sessions {
		if session.ModifiedAt.After(latest) {
			latest = session.ModifiedAt
		}
		for _, subagent := range session.Subagents {
			if subagent.ModifiedAt.After(latest) {
				latest = subagent.ModifiedAt
			}
		}
	}
	return latest
}

func projectSortKey(project codexhistory.Project) string {
	key := strings.TrimSpace(project.Path)
	if key == "" {
		key = strings.TrimSpace(project.Key)
	}
	return strings.ToLower(key)
}

func formatProjectRow(item projectItem, width int) string {
	if width <= 0 {
		return ""
	}

	prefix := ""
	if item.isCurrent {
		prefix = "[current] "
	}

	suffix := ""
	if count := len(item.project.Sessions); count > 0 {
		suffix = fmt.Sprintf("  (%d)", count)
	}

	bodyWidth := width - displayWidth(prefix) - displayWidth(suffix)
	if bodyWidth <= 0 {
		return truncate(prefix+suffix, width)
	}

	body := formatProjectPath(item.project, bodyWidth)
	row := prefix + body + suffix
	if displayWidth(row) > width {
		return truncate(row, width)
	}
	return row
}

func formatProjectPath(project codexhistory.Project, width int) string {
	if width <= 0 {
		return ""
	}

	path := strings.TrimSpace(project.Path)
	if path == "" {
		return padRight(compressMiddle(projectSearchLabel(project), width), width)
	}

	parent, leaf, ok := splitProjectPath(path)
	if !ok {
		return padRight(compressMiddle(path, width), width)
	}
	if parent == "" {
		return padRight(compressLeaf(leaf, width), width)
	}

	slashWidth := displayWidth("/")
	if width <= slashWidth+1 {
		return padRight(compressLeaf(leaf, width), width)
	}

	parentAreaWidth := min(6, max(2, width/4))
	leafAreaWidth := width - slashWidth - parentAreaWidth
	if leafAreaWidth < 1 {
		return padRight(compressLeaf(leaf, width), width)
	}

	parentDisplay := fitParentForSlash(parent, parentAreaWidth)
	leafDisplay := compressLeaf(leaf, leafAreaWidth)
	body := padLeft(parentDisplay, parentAreaWidth) + "/" + padRight(leafDisplay, leafAreaWidth)
	if displayWidth(body) > width {
		return padRight(truncate(body, width), width)
	}
	return body
}

func splitProjectPath(path string) (parent, leaf string, ok bool) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return "", "", false
	}

	cut := strings.LastIndexAny(trimmed, `/\`)
	if cut < 0 {
		return "", trimmed, true
	}

	leaf = strings.Trim(trimmed[cut+1:], `/\`)
	parent = strings.Trim(trimmed[:cut], `/\`)
	if leaf == "" {
		leaf = strings.Trim(trimmed, `/\`)
		parent = ""
	}
	if leaf == "" {
		return "", "", false
	}
	return parent, leaf, true
}

func compressMiddle(s string, width int) string {
	if width <= 0 {
		return ""
	}
	if displayWidth(s) <= width {
		return s
	}
	if width <= displayWidth("...") {
		return truncate(s, width)
	}

	remaining := width - displayWidth("...")
	headWidth := 0
	tailWidth := 0
	switch {
	case remaining == 1:
		headWidth = 1
	case remaining == 2:
		headWidth = 1
		tailWidth = 1
	default:
		tailWidth = max(1, min(remaining-1, (remaining*3)/5))
		headWidth = remaining - tailWidth
	}

	head := headByDisplayWidth(s, headWidth)
	tail := tailByDisplayWidth(s, tailWidth)
	if head == "" && tail == "" {
		return truncate(s, width)
	}
	if tail == "" {
		return head + "..."
	}
	if head == "" {
		return "..." + tail
	}
	return head + "..." + tail
}

func compressLeaf(s string, width int) string {
	if width <= 0 {
		return ""
	}
	if displayWidth(s) <= width {
		return s
	}

	token := trailingToken(s)
	if token != "" && token != s {
		tokenWidth := displayWidth(token)
		ellipsisWidth := displayWidth("...")
		if tokenWidth+ellipsisWidth < width {
			headWidth := width - ellipsisWidth - tokenWidth
			head := headByDisplayWidth(s, headWidth)
			if head != "" {
				return head + "..." + token
			}
		}
	}

	return compressMiddle(s, width)
}

func headByDisplayWidth(s string, width int) string {
	if width <= 0 {
		return ""
	}
	var buf strings.Builder
	curWidth := 0
	for _, ch := range s {
		chWidth := runewidth.RuneWidth(ch)
		if chWidth == 0 {
			buf.WriteRune(ch)
			continue
		}
		if curWidth+chWidth > width {
			break
		}
		buf.WriteRune(ch)
		curWidth += chWidth
	}
	return buf.String()
}

func tailByDisplayWidth(s string, width int) string {
	if width <= 0 {
		return ""
	}
	runes := []rune(s)
	start := len(runes)
	curWidth := 0
	for start > 0 {
		ch := runes[start-1]
		chWidth := runewidth.RuneWidth(ch)
		if chWidth == 0 {
			start--
			continue
		}
		if curWidth+chWidth > width {
			break
		}
		start--
		curWidth += chWidth
	}
	return string(runes[start:])
}

func fitParentForSlash(parent string, width int) string {
	if width <= 0 {
		return ""
	}
	parent = strings.TrimSpace(parent)
	if parent == "" {
		return ""
	}
	if displayWidth(parent) <= width {
		return parent
	}
	if width <= 2 {
		return truncate(parent, width)
	}
	return ".." + tailByDisplayWidth(parent, width-2)
}

func trailingToken(s string) string {
	if s == "" {
		return ""
	}
	cut := strings.LastIndexAny(s, "-_. ")
	if cut < 0 || cut == len(s)-1 {
		return ""
	}
	return s[cut+1:]
}

func padLeft(s string, width int) string {
	curWidth := displayWidth(s)
	if curWidth >= width {
		return s
	}
	return strings.Repeat(" ", width-curWidth) + s
}

func selectedProject(items []projectItem, idx int) codexhistory.Project {
	if idx < 0 || idx >= len(items) {
		return codexhistory.Project{}
	}
	return items[idx].project
}

func selectedSessionItem(items []sessionItem, idx int) (sessionItem, bool) {
	if idx < 0 || idx >= len(items) {
		return sessionItem{}, false
	}
	return items[idx], true
}

func resolveSelectionForDraw(state *uiState, projects []projectItem) (codexhistory.Project, []sessionItem, sessionItem, bool) {
	pending := state.pendingSelection
	state.pendingSelection = selectionIdentity{}
	projectRestored := false
	if pending.project != (projectSelectionIdentity{}) {
		if projectIdx := findProjectSelectionIndex(projects, pending.project); projectIdx >= 0 {
			state.projectState.selected = projectIdx
			projectRestored = true
		}
	}
	state.projectState.clamp(len(projects))
	project := selectedProject(projects, state.projectState.selected)

	sessions := state.sessionItems(project)
	if projectRestored && pending.session.kind != "" {
		if sessionIdx := findSessionSelectionIndex(sessions, pending.session); sessionIdx >= 0 {
			state.sessionState.selected = sessionIdx
		}
	}
	state.sessionState.clamp(len(sessions))
	item, ok := selectedSessionItem(sessions, state.sessionState.selected)

	state.currentSelection = selectionIdentity{project: projectIdentity(project)}
	if ok {
		state.currentSelection.session = sessionItemSelectionIdentity(item)
	}
	return project, sessions, item, ok
}

func projectIdentity(project codexhistory.Project) projectSelectionIdentity {
	if path := strings.TrimSpace(project.Path); path != "" {
		return projectSelectionIdentity{path: path}
	}
	if key := strings.TrimSpace(project.Key); key != "" {
		return projectSelectionIdentity{key: key}
	}
	return projectSelectionIdentity{}
}

func sessionItemSelectionIdentity(item sessionItem) sessionSelectionIdentity {
	switch item.kind {
	case sessionItemNew:
		return sessionSelectionIdentity{kind: sessionItemNew}
	case sessionItemMain:
		itemIdentity := sessionObjectIdentity(item.session)
		if itemIdentity == (sessionObjectSelectionIdentity{}) {
			return sessionSelectionIdentity{}
		}
		return sessionSelectionIdentity{kind: sessionItemMain, item: itemIdentity}
	case sessionItemSubagent:
		itemIdentity := subagentObjectIdentity(item.subagent)
		if itemIdentity == (sessionObjectSelectionIdentity{}) {
			return sessionSelectionIdentity{}
		}
		return sessionSelectionIdentity{
			kind:   sessionItemSubagent,
			parent: sessionObjectIdentity(item.parentSession),
			item:   itemIdentity,
		}
	default:
		return sessionSelectionIdentity{}
	}
}

func sessionObjectIdentity(session codexhistory.Session) sessionObjectSelectionIdentity {
	if sessionID := strings.TrimSpace(session.SessionID); sessionID != "" {
		return sessionObjectSelectionIdentity{sessionID: sessionID}
	}
	if path := strings.TrimSpace(session.FilePath); path != "" {
		return sessionObjectSelectionIdentity{filePath: path}
	}
	return sessionObjectSelectionIdentity{}
}

func subagentObjectIdentity(subagent codexhistory.SubagentSession) sessionObjectSelectionIdentity {
	if sessionID := strings.TrimSpace(subagent.SessionID); sessionID != "" {
		return sessionObjectSelectionIdentity{sessionID: sessionID}
	}
	if path := strings.TrimSpace(subagent.FilePath); path != "" {
		return sessionObjectSelectionIdentity{filePath: path}
	}
	if agentID := strings.TrimSpace(subagent.AgentID); agentID != "" {
		return sessionObjectSelectionIdentity{agentID: agentID}
	}
	return sessionObjectSelectionIdentity{}
}

func findProjectSelectionIndex(items []projectItem, identity projectSelectionIdentity) int {
	for i, item := range items {
		if projectIdentity(item.project) == identity {
			return i
		}
	}
	return -1
}

func findSessionSelectionIndex(items []sessionItem, identity sessionSelectionIdentity) int {
	for i, item := range items {
		if sessionItemSelectionIdentity(item) == identity {
			return i
		}
	}
	return -1
}

func sessionSelection(item sessionItem) (*codexhistory.Session, *codexhistory.SubagentSession, bool) {
	switch item.kind {
	case sessionItemNew:
		return nil, nil, true
	case sessionItemSubagent:
		return &item.parentSession, &item.subagent, false
	case sessionItemMain:
		return &item.session, nil, false
	default:
		return nil, nil, false
	}
}

func sessionItemParentID(item sessionItem) string {
	switch item.kind {
	case sessionItemSubagent:
		return strings.TrimSpace(item.parentSession.SessionID)
	case sessionItemMain:
		return strings.TrimSpace(item.session.SessionID)
	default:
		return ""
	}
}

func findSessionIndex(items []sessionItem, sessionID string) int {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return -1
	}
	for i, item := range items {
		if item.kind != sessionItemMain {
			continue
		}
		if strings.TrimSpace(item.session.SessionID) == sessionID {
			return i
		}
	}
	return -1
}

func normalizePathForCompare(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return filepath.Clean(path)
}

func isSamePath(path string, currentResolved string) bool {
	if strings.TrimSpace(path) == "" || currentResolved == "" {
		return false
	}
	return normalizePathForCompare(path) == currentResolved
}

func newSessionCwd(project codexhistory.Project, defaultCwd string) string {
	if strings.TrimSpace(project.Path) != "" {
		return strings.TrimSpace(project.Path)
	}
	if strings.TrimSpace(defaultCwd) != "" {
		return strings.TrimSpace(defaultCwd)
	}
	return ""
}

func buildPreviewLines(
	project codexhistory.Project,
	session *codexhistory.Session,
	subagent *codexhistory.SubagentSession,
	selectedIsNew bool,
	state *uiState,
	previewText string,
	opts Options,
) []string {
	if state.loadError != nil && len(state.projects) == 0 {
		return []string{fmt.Sprintf("Load error: %v", state.loadError)}
	}
	if shouldShowLoadingRows(state) {
		return loadingPreviewLines(state)
	}
	if project.Path == "" && len(state.projects) == 0 {
		return []string{"No Codex sessions found.", "Run Codex to create a session first."}
	}

	lines := []string{}
	if project.Path != "" {
		lines = append(lines, "Project:")
		lines = append(lines, "  "+project.Path)
	}
	if selectedIsNew {
		cwd := newSessionCwd(project, opts.DefaultCwd)
		if cwd != "" {
			lines = append(lines, "")
			lines = append(lines, "Start a new Codex session in:")
			lines = append(lines, "  "+cwd)
		} else {
			lines = append(lines, "")
			lines = append(lines, "Start a new Codex session in the current directory.")
		}
		return lines
	}
	if session == nil {
		lines = append(lines, "")
		lines = append(lines, "Select a session to preview.")
		return lines
	}

	if subagent != nil {
		lines = append(lines, "")
		lines = append(lines, "Subagent:")
		if subagent.AgentID != "" {
			lines = append(lines, "  ID: "+subagent.AgentID)
		}
		if session.SessionID != "" {
			lines = append(lines, "  Parent: "+session.SessionID)
		}
		if subagent.FirstPrompt != "" {
			lines = append(lines, "  First prompt: "+subagent.FirstPrompt)
		}
		if subagent.MessageCount > 0 {
			lines = append(lines, fmt.Sprintf("  Messages: %d", subagent.MessageCount))
		}
		if !subagent.CreatedAt.IsZero() {
			lines = append(lines, "  Created: "+subagent.CreatedAt.Format(time.RFC3339))
		}
		if !subagent.ModifiedAt.IsZero() {
			lines = append(lines, "  Modified: "+subagent.ModifiedAt.Format(time.RFC3339))
		}
		if previewText != "" {
			lines = append(lines, "")
			lines = append(lines, "Preview:")
			lines = append(lines, previewText)
		}
		return lines
	}

	lines = append(lines, "")
	lines = append(lines, "Session:")
	lines = append(lines, "  ID: "+session.SessionID)
	if session.Summary != "" {
		lines = append(lines, "  Summary: "+session.Summary)
	}
	if session.FirstPrompt != "" {
		lines = append(lines, "  First prompt: "+session.FirstPrompt)
	}
	if session.MessageCount > 0 {
		lines = append(lines, fmt.Sprintf("  Messages: %d", session.MessageCount))
	}
	if len(session.Subagents) > 0 {
		lines = append(lines, fmt.Sprintf("  Subagents: %d", len(session.Subagents)))
	}
	if !session.CreatedAt.IsZero() {
		lines = append(lines, "  Created: "+session.CreatedAt.Format(time.RFC3339))
	}
	if !session.ModifiedAt.IsZero() {
		lines = append(lines, "  Modified: "+session.ModifiedAt.Format(time.RFC3339))
	}

	if previewText != "" {
		lines = append(lines, "")
		lines = append(lines, "Preview:")
		lines = append(lines, previewText)
	}
	return lines
}

func renderProjectRows(items []projectItem, focused bool, state listState, viewW, viewH int) []row {
	rows := make([]row, 0, min(len(items), viewH))
	start := clamp(state.scroll, 0, max(0, len(items)))
	end := min(len(items), start+max(0, viewH))
	for i := start; i < end; i++ {
		rows = append(rows, row{
			label: formatProjectRow(items[i], viewW),
			bold:  items[i].isCurrent,
		})
	}
	return applySelection(rows, focused, listState{selected: state.selected - start})
}

func renderSessionRows(items []sessionItem, focused bool, state listState, viewH int) []row {
	rows := make([]row, 0, min(len(items), viewH))
	start := clamp(state.scroll, 0, max(0, len(items)))
	end := min(len(items), start+max(0, viewH))
	for i := start; i < end; i++ {
		item := items[i]
		rowItem := row{label: item.label}
		if item.kind == sessionItemSubagent {
			rowItem.dim = true
		}
		rows = append(rows, rowItem)
	}
	return applySelection(rows, focused, listState{selected: state.selected - start})
}

func loadingRows(state *uiState, viewH int) []row {
	if viewH <= 0 {
		return nil
	}
	rows := []row{{
		label: loadingPrimaryText(state),
		bold:  true,
		dim:   true,
	}}
	if viewH > 1 {
		rows = append(rows, row{
			label: loadingSecondaryText(),
			dim:   true,
		})
	}
	if viewH > 2 {
		rows = append(rows, row{
			label: loadingElapsedText(state),
			dim:   true,
		})
	}
	return rows
}

func shouldShowLoadingRows(state *uiState) bool {
	return state.loadingProjects && len(state.projects) == 0
}

func loadingPrimaryText(state *uiState) string {
	return fmt.Sprintf("%s Loading Codex session history...", loadingFrame(state))
}

func loadingSecondaryText() string {
	return "Large histories can take a while."
}

func loadingElapsedText(state *uiState) string {
	return "Elapsed: " + formatLoadingElapsed(loadingElapsed(state))
}

func loadingPreviewLines(state *uiState) []string {
	return []string{
		loadingPrimaryText(state),
		loadingSecondaryText(),
		loadingElapsedText(state),
	}
}

func loadingStatusText(state *uiState) string {
	return loadingPrimaryText(state) + "  " + loadingElapsedText(state)
}

func loadingFrame(state *uiState) string {
	if len(loadingFrames) == 0 {
		return "-"
	}
	elapsed := loadingElapsed(state)
	frame := int(elapsed / (125 * time.Millisecond))
	return loadingFrames[frame%len(loadingFrames)]
}

func loadingElapsed(state *uiState) time.Duration {
	if state == nil || state.loadingStartedAt.IsZero() {
		return 0
	}
	return maxDuration(0, time.Since(state.loadingStartedAt))
}

func formatLoadingElapsed(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	if d < 10*time.Second {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	return fmt.Sprintf("%ds", int(d.Round(time.Second)/time.Second))
}

func maxDuration(a time.Duration, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

type row struct {
	label    string
	dim      bool
	bold     bool
	selected bool
	focused  bool
}

func previewCacheKey(session *codexhistory.Session, subagent *codexhistory.SubagentSession) string {
	if subagent != nil {
		if path := strings.TrimSpace(subagent.FilePath); path != "" {
			return "subagent:" + path
		}
		if agentID := strings.TrimSpace(subagent.AgentID); agentID != "" {
			return "subagent:" + agentID
		}
	}
	if session != nil {
		if sessionID := strings.TrimSpace(session.SessionID); sessionID != "" {
			return "session:" + sessionID
		}
		if path := strings.TrimSpace(session.FilePath); path != "" {
			return "session:" + path
		}
	}
	return ""
}

func previewFilePath(session *codexhistory.Session, subagent *codexhistory.SubagentSession) string {
	if subagent != nil {
		return strings.TrimSpace(subagent.FilePath)
	}
	if session != nil {
		return strings.TrimSpace(session.FilePath)
	}
	return ""
}

func previewTextForItem(state *uiState, session *codexhistory.Session, subagent *codexhistory.SubagentSession) string {
	cacheKey := previewCacheKey(session, subagent)
	if cacheKey == "" {
		return ""
	}
	if errEntry, ok := state.previewError[cacheKey]; ok && errEntry.message != "" {
		if entry, hasPreview := state.previewCache[cacheKey]; hasPreview && entry.text != "" {
			return entry.text + "\n\nPreview refresh failed: " + errEntry.message
		}
		return "Preview failed: " + errEntry.message
	}
	if entry, ok := state.previewCache[cacheKey]; ok && entry.text != "" {
		if _, loading := state.previewLoading[cacheKey]; loading {
			return entry.text + "\n\nRefreshing preview..."
		}
		return entry.text
	}
	if _, ok := state.previewLoading[cacheKey]; ok {
		return "Loading preview..."
	}
	return ""
}

func wrappedPreviewLinesForSelection(
	state *uiState,
	project codexhistory.Project,
	session *codexhistory.Session,
	subagent *codexhistory.SubagentSession,
	selectedIsNew bool,
	opts Options,
	width int,
) []string {
	if state == nil {
		return nil
	}
	if state.workers != nil {
		return state.asyncPreviewLines(project, session, subagent, selectedIsNew, opts, width)
	}
	key := previewLinesCacheKey(state, project, session, subagent, selectedIsNew, opts, width)
	if key != "" && state.previewLines.key == key {
		return state.previewLines.lines
	}
	if key != "" {
		if cached, ok := state.previewLinesCache[key]; ok {
			state.previewLines = cached
			touchPreviewLinesCache(state, key)
			return cached.lines
		}
	}
	previewText := previewTextForItem(state, session, subagent)
	lines := buildPreviewLines(project, session, subagent, selectedIsNew, state, previewText, opts)
	wrapped := buildWrappedLines(lines, width)
	entry := previewLinesCacheEntry{key: key, lines: wrapped, cost: previewLinesCost(wrapped)}
	state.previewLines = entry
	rememberPreviewLines(state, entry)
	return wrapped
}

func rememberPreviewLines(state *uiState, entry previewLinesCacheEntry) {
	if state == nil || entry.key == "" || entry.cost <= 0 || entry.cost > previewLinesCacheMaxBytes {
		return
	}
	if state.previewLinesCache == nil {
		state.previewLinesCache = map[string]previewLinesCacheEntry{}
	}
	if old, ok := state.previewLinesCache[entry.key]; ok {
		state.previewLinesBytes -= old.cost
		removePreviewLinesCacheOrder(state, entry.key)
	}
	state.previewLinesCache[entry.key] = entry
	state.previewLinesOrder = append(state.previewLinesOrder, entry.key)
	state.previewLinesBytes += entry.cost
	for (len(state.previewLinesOrder) > previewLinesCacheMaxEntries || state.previewLinesBytes > previewLinesCacheMaxBytes) && len(state.previewLinesOrder) > 0 {
		evictKey := state.previewLinesOrder[0]
		state.previewLinesOrder = state.previewLinesOrder[1:]
		evicted, ok := state.previewLinesCache[evictKey]
		if !ok {
			continue
		}
		delete(state.previewLinesCache, evictKey)
		state.previewLinesBytes -= evicted.cost
	}
}

func touchPreviewLinesCache(state *uiState, key string) {
	if state == nil || key == "" {
		return
	}
	removePreviewLinesCacheOrder(state, key)
	state.previewLinesOrder = append(state.previewLinesOrder, key)
}

func removePreviewLinesCacheOrder(state *uiState, key string) {
	if state == nil || key == "" || len(state.previewLinesOrder) == 0 {
		return
	}
	for i, existing := range state.previewLinesOrder {
		if existing == key {
			copy(state.previewLinesOrder[i:], state.previewLinesOrder[i+1:])
			state.previewLinesOrder = state.previewLinesOrder[:len(state.previewLinesOrder)-1]
			return
		}
	}
}

func previewLinesCost(lines []string) int {
	cost := 0
	for _, line := range lines {
		cost += len(line)
	}
	return cost
}

func previewLinesCacheKey(
	state *uiState,
	project codexhistory.Project,
	session *codexhistory.Session,
	subagent *codexhistory.SubagentSession,
	selectedIsNew bool,
	opts Options,
	width int,
) string {
	if state == nil {
		return ""
	}
	parts := []string{
		fmt.Sprintf("w:%d", width),
		fmt.Sprintf("loading:%t:%d", shouldShowLoadingRows(state), state.loadingStartedAt.UnixNano()),
		"loaderr:" + errorString(state.loadError),
		"project:" + strings.TrimSpace(project.Key),
		"path:" + strings.TrimSpace(project.Path),
		fmt.Sprintf("new:%t", selectedIsNew),
		"default:" + strings.TrimSpace(opts.DefaultCwd),
		"preview:" + previewContentRevision(state, session, subagent),
	}
	if shouldShowLoadingRows(state) {
		parts = append(parts, fmt.Sprintf("loadingTick:%d", loadingElapsed(state)/(125*time.Millisecond)))
	}
	if session != nil {
		parts = append(parts,
			"sid:"+strings.TrimSpace(session.SessionID),
			"summary:"+strings.TrimSpace(session.Summary),
			"first:"+strings.TrimSpace(session.FirstPrompt),
			fmt.Sprintf("messages:%d", session.MessageCount),
			fmt.Sprintf("subagents:%d", len(session.Subagents)),
			fmt.Sprintf("created:%d", session.CreatedAt.UnixNano()),
			fmt.Sprintf("modified:%d", session.ModifiedAt.UnixNano()),
		)
	}
	if subagent != nil {
		parts = append(parts,
			"aid:"+strings.TrimSpace(subagent.AgentID),
			"parent:"+strings.TrimSpace(subagent.ParentSessionID),
			"subfirst:"+strings.TrimSpace(subagent.FirstPrompt),
			fmt.Sprintf("submessages:%d", subagent.MessageCount),
			fmt.Sprintf("subcreated:%d", subagent.CreatedAt.UnixNano()),
			fmt.Sprintf("submodified:%d", subagent.ModifiedAt.UnixNano()),
		)
	}
	return strings.Join(parts, "\x00")
}

func previewContentRevision(state *uiState, session *codexhistory.Session, subagent *codexhistory.SubagentSession) string {
	cacheKey := previewCacheKey(session, subagent)
	if cacheKey == "" {
		return "none"
	}
	if errEntry, ok := state.previewError[cacheKey]; ok && errEntry.message != "" {
		if entry, hasPreview := state.previewCache[cacheKey]; hasPreview {
			revision := "ok:" + previewCacheEntryRevision(entry)
			return revision + ":refreshErr:" + previewMetaRevision(errEntry.meta) + ":" + errEntry.message
		}
		return "err:" + previewMetaRevision(errEntry.meta) + ":" + errEntry.message
	}
	if entry, ok := state.previewCache[cacheKey]; ok {
		revision := "ok:" + previewCacheEntryRevision(entry)
		if loadingMeta, ok := state.previewLoading[cacheKey]; ok {
			revision += ":refreshing:" + previewMetaRevision(loadingMeta)
		}
		return revision
	}
	if loadingMeta, ok := state.previewLoading[cacheKey]; ok {
		return "loading:" + previewMetaRevision(loadingMeta)
	}
	return "empty"
}

func previewCacheEntryRevision(entry previewCacheEntry) string {
	if entry.revision != "" {
		return entry.revision
	}
	if entry.meta.path != "" {
		return previewMetaRevision(entry.meta)
	}
	return previewTextFallbackRevision(entry.text)
}

func previewMetaRevision(meta previewCacheMeta) string {
	return strings.Join([]string{
		strings.TrimSpace(meta.path),
		strconv.FormatInt(meta.size, 10),
		strconv.FormatInt(meta.modTime.UnixNano(), 10),
		strings.TrimSpace(meta.filterVersion),
		strconv.Itoa(meta.maxMessages),
		meta.revision.String(),
	}, ":")
}

func previewTextFallbackRevision(text string) string {
	if text == "" {
		return "empty"
	}
	const edge = 64
	if len(text) <= edge*2 {
		return fmt.Sprintf("text:%d:%s", len(text), text)
	}
	return fmt.Sprintf("text:%d:%s:%s", len(text), text[:edge], text[len(text)-edge:])
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func applySelection(rows []row, focused bool, state listState) []row {
	if len(rows) == 0 {
		return rows
	}
	state.clamp(len(rows))
	rows[state.selected].selected = true
	rows[state.selected].focused = focused
	rows[state.selected].dim = false
	return rows
}

func filterProjects(items []projectItem, needle string) []projectItem {
	if strings.TrimSpace(needle) == "" {
		return items
	}
	n := strings.ToLower(needle)
	out := make([]projectItem, 0, len(items))
	for _, it := range items {
		if it.alwaysVisible {
			out = append(out, it)
			continue
		}
		label := it.searchLabel
		if label == "" {
			label = strings.ToLower(it.label)
		}
		if strings.Contains(label, n) {
			out = append(out, it)
		}
	}
	return out
}

func previewFindMatches(lines []string, needle string) []int {
	n := strings.ToLower(strings.TrimSpace(needle))
	if n == "" {
		return nil
	}
	out := make([]int, 0, len(lines))
	for i, ln := range lines {
		if strings.Contains(strings.ToLower(ln), n) {
			out = append(out, i)
		}
	}
	return out
}

func previewScrollToMatch(matchLine int, viewH int) int {
	vh := max(1, viewH)
	return max(0, matchLine-(vh/2))
}

func isPreviewNavKey(ev *tcell.EventKey) bool {
	switch ev.Key() {
	case tcell.KeyUp, tcell.KeyDown, tcell.KeyPgUp, tcell.KeyPgDn, tcell.KeyHome, tcell.KeyEnd:
		return true
	}
	return false
}

func filterSessions(items []sessionItem, needle string) []sessionItem {
	if strings.TrimSpace(needle) == "" {
		return items
	}
	n := strings.ToLower(needle)
	out := make([]sessionItem, 0, len(items))
	for _, it := range items {
		if it.alwaysVisible {
			out = append(out, it)
			continue
		}
		label := it.searchLabel
		if label == "" {
			label = strings.ToLower(it.label)
		}
		if strings.Contains(label, n) {
			out = append(out, it)
		}
	}
	return out
}

func applyListNavigation(state *listState, nItems int, viewH int, ev *tcell.EventKey) {
	if nItems <= 0 {
		state.selected = 0
		state.scroll = 0
		return
	}
	switch ev.Key() {
	case tcell.KeyUp:
		state.selected = clamp(state.selected-1, 0, nItems-1)
	case tcell.KeyDown:
		state.selected = clamp(state.selected+1, 0, nItems-1)
	case tcell.KeyPgUp:
		state.selected = clamp(state.selected-max(1, viewH), 0, nItems-1)
	case tcell.KeyPgDn:
		state.selected = clamp(state.selected+max(1, viewH), 0, nItems-1)
	case tcell.KeyHome:
		state.selected = 0
	case tcell.KeyEnd:
		state.selected = nItems - 1
	case tcell.KeyRune:
		switch ev.Rune() {
		case 'k', 'K':
			state.selected = clamp(state.selected-1, 0, nItems-1)
		case 'j', 'J':
			state.selected = clamp(state.selected+1, 0, nItems-1)
		case 'g':
			state.selected = 0
		case 'G':
			state.selected = nItems - 1
		default:
			return
		}
	default:
		return
	}
	state.ensureVisible(viewH, nItems)
}

func applyPreviewNavigation(state *previewState, nLines int, viewH int, ev *tcell.EventKey) {
	if nLines <= 0 || viewH <= 0 {
		state.scroll = 0
		return
	}
	switch ev.Key() {
	case tcell.KeyUp:
		state.scroll = clamp(state.scroll-1, 0, max(0, nLines-viewH))
	case tcell.KeyDown:
		state.scroll = clamp(state.scroll+1, 0, max(0, nLines-viewH))
	case tcell.KeyPgUp:
		state.scroll = clamp(state.scroll-max(1, viewH), 0, max(0, nLines-viewH))
	case tcell.KeyPgDn:
		state.scroll = clamp(state.scroll+max(1, viewH), 0, max(0, nLines-viewH))
	case tcell.KeyHome:
		state.scroll = 0
	case tcell.KeyEnd:
		state.scroll = max(0, nLines-viewH)
	}
}

func (s *listState) clamp(nItems int) {
	if nItems <= 0 {
		s.selected = 0
		s.scroll = 0
		return
	}
	s.selected = clamp(s.selected, 0, nItems-1)
	s.scroll = clamp(s.scroll, 0, max(0, nItems-1))
}

func (s *listState) ensureVisible(viewH int, nItems int) {
	if nItems <= 0 || viewH <= 0 {
		s.scroll = 0
		return
	}
	maxScroll := max(0, nItems-viewH)
	if s.selected < s.scroll {
		s.scroll = s.selected
	} else if s.selected >= s.scroll+viewH {
		s.scroll = s.selected - viewH + 1
	}
	s.scroll = clamp(s.scroll, 0, maxScroll)
}

func drawBox(screen tcell.Screen, r rect, title string, focused bool, filter string) {
	if r.w <= 0 || r.h <= 0 {
		return
	}
	borderStyle := tcell.StyleDefault
	if focused {
		borderStyle = borderStyle.Bold(true)
	} else {
		borderStyle = borderStyle.Dim(true)
	}
	h := tcell.RuneHLine
	v := tcell.RuneVLine
	ul := tcell.RuneULCorner
	ur := tcell.RuneURCorner
	ll := tcell.RuneLLCorner
	lr := tcell.RuneLRCorner
	for x := r.x + 1; x < r.x+r.w-1; x++ {
		screen.SetContent(x, r.y, h, nil, borderStyle)
		screen.SetContent(x, r.y+r.h-1, h, nil, borderStyle)
	}
	for y := r.y + 1; y < r.y+r.h-1; y++ {
		screen.SetContent(r.x, y, v, nil, borderStyle)
		screen.SetContent(r.x+r.w-1, y, v, nil, borderStyle)
	}
	screen.SetContent(r.x, r.y, ul, nil, borderStyle)
	screen.SetContent(r.x+r.w-1, r.y, ur, nil, borderStyle)
	screen.SetContent(r.x, r.y+r.h-1, ll, nil, borderStyle)
	screen.SetContent(r.x+r.w-1, r.y+r.h-1, lr, nil, borderStyle)

	titleStyle := tcell.StyleDefault.Reverse(true)
	if focused {
		titleStyle = titleStyle.Bold(true)
		title = "> " + title + " <"
	} else {
		title = " " + title + " "
	}
	maxTitleWidth := max(0, r.w-2)
	title = truncate(title, maxTitleWidth)
	titleWidth := displayWidth(title)
	titleX := r.x + 1
	if maxTitleWidth > 0 {
		titleX = r.x + 1 + max(0, (maxTitleWidth-titleWidth)/2)
	}
	writeText(screen, titleX, r.y, title, titleStyle)

	if filter != "" && r.h >= 2 {
		hint := "/" + filter
		writeText(screen, r.x+1, r.y+r.h-1, truncate(hint, r.w-2), borderStyle.Dim(true))
	}
}

func drawList(screen tcell.Screen, r rect, rows []row) {
	if r.h < 3 || r.w < 4 {
		return
	}
	innerH := r.h - 2
	innerW := r.w - 2
	for i := 0; i < innerH; i++ {
		y := r.y + 1 + i
		if i >= len(rows) {
			writeText(screen, r.x+1, y, padRight("", innerW), tcell.StyleDefault)
			continue
		}
		row := rows[i]
		style := tcell.StyleDefault
		if row.bold {
			style = style.Bold(true)
		}
		if row.selected {
			style = style.Reverse(true)
			if row.focused {
				style = style.Bold(true)
			} else {
				style = style.Dim(true)
			}
		} else if row.dim {
			style = style.Dim(true)
		}
		writeText(screen, r.x+1, y, padRight(truncate(row.label, innerW), innerW), style)
	}
}

func drawPreview(screen tcell.Screen, r rect, lines []string, scroll int, lineAttrs map[int]tcell.Style) {
	if r.h < 3 || r.w < 4 {
		return
	}
	innerH := r.h - 2
	innerW := r.w - 2
	scroll = clamp(scroll, 0, max(0, len(lines)-innerH))
	for i := 0; i < innerH; i++ {
		y := r.y + 1 + i
		idx := scroll + i
		if idx >= len(lines) {
			writeText(screen, r.x+1, y, padRight("", innerW), tcell.StyleDefault)
			continue
		}
		line := padRight(truncate(lines[idx], innerW), innerW)
		style := tcell.StyleDefault
		if attr, ok := lineAttrs[idx]; ok {
			style = attr
		}
		writeText(screen, r.x+1, y, line, style)
	}
}

type statusSegment struct {
	text  string
	style tcell.Style
}

type statusToken struct {
	text  string
	style tcell.Style
}

type statusLine struct {
	groups    []statusToken
	right     string
	rightBold bool
}

func buildStatusLines(width int, left []statusSegment, right string, rightBold bool) []statusLine {
	tokens := buildStatusTokens(left)
	lines := packStatusLines(width, tokens)
	if width <= 0 {
		lines = []statusLine{{}}
	}
	if right != "" && width > 0 {
		rightWidth := displayWidth(right)
		maxLeft := width - rightWidth
		if maxLeft < 0 {
			maxLeft = 0
		}
		if len(lines) > 0 && lineWidthGroups(lines[len(lines)-1].groups) > maxLeft {
			lines = packStatusLines(maxLeft, tokens)
		}
	}
	if len(lines) == 0 {
		lines = []statusLine{{}}
	}
	lines[len(lines)-1].right = right
	lines[len(lines)-1].rightBold = rightBold
	return lines
}

func buildStatusTokens(segments []statusSegment) []statusToken {
	tokens := []statusToken{}
	for _, seg := range segments {
		for _, group := range splitStatusGroups(seg.text) {
			if group == "" {
				continue
			}
			tokens = append(tokens, statusToken{text: group, style: seg.style})
		}
	}
	return tokens
}

func splitStatusGroups(text string) []string {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	groups := []string{}
	start := 0
	for i := 0; i < len(text); i++ {
		if text[i] != ' ' {
			continue
		}
		j := i
		for j < len(text) && text[j] == ' ' {
			j++
		}
		if j-i >= 2 {
			group := strings.TrimSpace(text[start:i])
			if group != "" {
				groups = append(groups, group)
			}
			start = j
		}
		i = j - 1
	}
	if start < len(text) {
		group := strings.TrimSpace(text[start:])
		if group != "" {
			groups = append(groups, group)
		}
	}
	return groups
}

func packStatusLines(width int, tokens []statusToken) []statusLine {
	if width <= 0 {
		return []statusLine{{}}
	}
	lines := []statusLine{}
	var current statusLine
	curWidth := 0

	for _, tok := range tokens {
		if tok.text == "" {
			continue
		}
		tokenWidth := displayWidth(tok.text)
		if tokenWidth == 0 {
			continue
		}
		if tokenWidth > width {
			if len(current.groups) > 0 {
				lines = append(lines, current)
				current = statusLine{}
				curWidth = 0
			}
			lines = append(lines, statusLine{groups: []statusToken{tok}})
			continue
		}

		addWidth := tokenWidth
		if len(current.groups) > 0 {
			addWidth += 2
		}
		if curWidth+addWidth > width && len(current.groups) > 0 {
			lines = append(lines, current)
			current = statusLine{}
			curWidth = 0
			addWidth = tokenWidth
		}
		current.groups = append(current.groups, tok)
		curWidth += addWidth
	}
	if len(current.groups) > 0 || len(lines) == 0 {
		lines = append(lines, current)
	}
	return lines
}

func lineWidthGroups(groups []statusToken) int {
	if len(groups) == 0 {
		return 0
	}
	width := 0
	for i, tok := range groups {
		if i > 0 {
			width += 2
		}
		width += displayWidth(tok.text)
	}
	return width
}

func drawStatusLines(screen tcell.Screen, lines []statusLine) {
	w, h := screen.Size()
	if h <= 0 {
		return
	}
	if len(lines) == 0 {
		lines = []statusLine{{}}
	}
	if len(lines) > h {
		lines = lines[len(lines)-h:]
	}

	baseStyle := tcell.StyleDefault.Reverse(true)
	startY := h - len(lines)
	for i, line := range lines {
		y := startY + i
		writeText(screen, 0, y, padRight("", w), baseStyle)

		spaceLimit := w
		if i == len(lines)-1 && line.right != "" {
			rightText := truncate(line.right, w)
			spaceLimit = max(0, w-displayWidth(rightText))
		}

		x := 0
		for gi, tok := range line.groups {
			if x >= spaceLimit {
				break
			}
			if gi > 0 {
				if x+2 > spaceLimit {
					break
				}
				writeText(screen, x, y, "  ", tok.style)
				x += 2
			}
			text := tok.text
			if displayWidth(text) > spaceLimit-x {
				text = truncate(text, spaceLimit-x)
			}
			if text == "" {
				continue
			}
			writeText(screen, x, y, text, tok.style)
			x += displayWidth(text)
		}

		if line.right != "" {
			rightText := truncate(line.right, w)
			rightX := max(0, w-displayWidth(rightText))
			style := baseStyle
			if line.rightBold {
				style = style.Bold(true)
			}
			writeText(screen, rightX, y, rightText, style)
		}
	}
}

func writeText(screen tcell.Screen, x, y int, text string, style tcell.Style) {
	offset := 0
	for _, ch := range text {
		width := runewidth.RuneWidth(ch)
		if width == 0 {
			continue
		}
		screen.SetContent(x+offset, y, ch, nil, style)
		offset += width
	}
}

func buildWrappedLines(lines []string, width int) []string {
	if width <= 0 {
		return nil
	}
	out := make([]string, 0, len(lines))
	for _, ln := range lines {
		for _, w := range wrapText(ln, width) {
			out = append(out, w)
		}
	}
	return out
}

func wrapText(s string, width int) []string {
	return wrapTextContext(context.Background(), s, width)
}

func wrapTextContext(ctx context.Context, s string, width int) []string {
	if width <= 0 {
		return nil
	}
	if s == "" {
		return []string{""}
	}
	out := []string{}
	for _, ln := range strings.Split(s, "\n") {
		if ctx.Err() != nil {
			return nil
		}
		if ln == "" {
			out = append(out, "")
			continue
		}
		var buf strings.Builder
		curWidth := 0
		for offset, ch := range ln {
			if offset&4095 == 0 && ctx.Err() != nil {
				return nil
			}
			chWidth := runewidth.RuneWidth(ch)
			if chWidth == 0 {
				buf.WriteRune(ch)
				continue
			}
			if curWidth+chWidth > width {
				if curWidth == 0 {
					buf.WriteRune(ch)
					out = append(out, buf.String())
					buf.Reset()
					curWidth = 0
					continue
				}
				out = append(out, buf.String())
				buf.Reset()
				curWidth = 0
			}
			buf.WriteRune(ch)
			curWidth += chWidth
		}
		out = append(out, buf.String())
	}
	return out
}

func truncate(s string, width int) string {
	if width <= 0 {
		return ""
	}
	if displayWidth(s) <= width {
		return s
	}
	var buf strings.Builder
	curWidth := 0
	for _, ch := range s {
		chWidth := runewidth.RuneWidth(ch)
		if chWidth == 0 {
			buf.WriteRune(ch)
			continue
		}
		if curWidth+chWidth > width {
			break
		}
		buf.WriteRune(ch)
		curWidth += chWidth
	}
	return buf.String()
}

func padRight(s string, width int) string {
	if displayWidth(s) >= width {
		return s
	}
	return s + strings.Repeat(" ", width-displayWidth(s))
}

func displayWidth(s string) int {
	return runewidth.StringWidth(s)
}

func versionLabel(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		v = "dev"
	}
	if strings.EqualFold(v, "dev") {
		return v
	}
	if strings.HasPrefix(strings.ToLower(v), "v") {
		return v
	}
	return "v" + v
}

func clamp(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
