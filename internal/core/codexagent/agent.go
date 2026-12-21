// Package codexagent implements engine.Agent over internal/core/codex: one
// app-server per running conversation from a warm pool, thread/resume once
// per server, the turn key sent as clientUserMessageId and reconciliation
// by that key.
package codexagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/codex"
	"github.com/baaaaaaaka/codex-helper/internal/core/engine"
)

// Config configures the agent.
type Config struct {
	Server  codex.Config // template for every app-server (Bin, Args, Env, Log)
	PIDFile string       // app-servers of this helper (KillStale at Prepare)
	Idle    time.Duration
	Poll    time.Duration // turn/completed safety poll
	Log     io.Writer
}

// Agent is the Codex app-server agent.
type Agent struct {
	cfg  Config
	pool *codex.Pool

	titleWG          sync.WaitGroup
	titleCancel      context.CancelFunc
	titleConv        int64
	closed           bool
	prepared         bool
	stopped          map[int64]bool
	mu               sync.Mutex
	tuiThreads       map[string]int // legacy leases
	readyThreads     map[string]int // confirmed native subscriptions
	attached         map[int64]int
	running          map[int64]*runningTurn
	questionHandler  func(engine.QuestionEvent) error
	questionRequests map[string]questionRequest
	questionEpoch    string
}

type runningTurn struct {
	clientID       string
	srv            *codex.Server
	threadID       string
	turnID         string
	queueID        string
	queueCancelled chan struct{}
	interrupt      bool // Interrupt came before Codex accepted the turn
}

var (
	_ engine.Agent     = (*Agent)(nil)
	_ engine.GoalAgent = (*Agent)(nil)
)

// New returns an agent; nothing starts until a turn runs.
func New(cfg Config) *Agent {
	if cfg.Log == nil {
		cfg.Log = io.Discard
	}
	if cfg.Server.Log == nil {
		cfg.Server.Log = cfg.Log
	}
	a := &Agent{
		cfg:          cfg,
		pool:         codex.NewPool(codex.PoolConfig{Idle: cfg.Idle, PIDFile: cfg.PIDFile, Log: cfg.Log}),
		running:      map[int64]*runningTurn{},
		stopped:      map[int64]bool{},
		attached:     map[int64]int{},
		tuiThreads:   map[string]int{},
		readyThreads: map[string]int{},
	}
	a.questionEpoch = fmt.Sprintf("%d-%p", time.Now().UnixNano(), a)
	a.questionRequests = map[string]questionRequest{}
	a.cfg.Server.QuestionRequest = a.onQuestion
	a.cfg.Server.Observe = a.observeQuestion
	if cfg.Server.SharedDir != "" {
		a.cfg.Server.ApprovalOwner = func(thread string) (legacy, ready bool) {
			a.mu.Lock()
			defer a.mu.Unlock()
			return a.tuiThreads[thread] > 0, a.readyThreads[thread] > 0
		}
		a.cfg.Server.IgnoreServerRequest = func(raw json.RawMessage) bool {
			var p struct {
				ThreadID string `json:"threadId"`
			}
			_ = json.Unmarshal(raw, &p)
			legacy, ready := a.cfg.Server.ApprovalOwner(p.ThreadID)
			return legacy || ready
		}
	}
	return a
}

func key(conv int64) string { return fmt.Sprintf("conv-%d", conv) }

// auxKey is the server for calls that need no working directory (model
// lists, turn lookups): it is never reused for a conversation's turns.
const auxKey = "aux"

// Prepare kills app-servers a previous helper process left behind.
func (a *Agent) Prepare(ctx context.Context) error {
	if a.cfg.PIDFile == "" {
		return nil
	}
	a.mu.Lock()
	a.prepared = false
	a.mu.Unlock()
	hadRegistry := codex.HasManagedPIDState(a.cfg.PIDFile)
	n, err := codex.KillStale(a.cfg.PIDFile, 15*time.Second)
	a.mu.Lock()
	a.prepared = err == nil && hadRegistry
	a.mu.Unlock()
	if n > 0 {
		fmt.Fprintf(a.cfg.Log, "codexagent: killed %d app-server(s) left by the previous helper\n", n)
	}
	return err
}

func (a *Agent) serverConfig(cwd string) codex.Config {
	c := a.cfg.Server
	c.Env = append([]string(nil), c.Env...)
	if cwd != "" {
		c.Dir = cwd
	}
	return c
}

// Run executes one turn, on an app-server that read the current Codex
// config (Pool.AcquireCurrent).
func (a *Agent) Run(ctx context.Context, req engine.TurnRequest, hooks engine.TurnHooks) (engine.TurnOutcome, error) {
	a.mu.Lock()
	delete(a.stopped, req.ConvID)
	a.mu.Unlock()
	lease, err := a.pool.AcquireCurrent(ctx, key(req.ConvID), a.serverConfig(req.Cwd))
	if err != nil {
		if ctx.Err() != nil {
			return engine.TurnOutcome{}, ctx.Err()
		}
		return engine.TurnOutcome{NotStarted: true, Status: engine.StatusFailed, Error: "Codex could not be started: " + err.Error()}, nil
	}
	defer lease.Release()
	srv := lease.Server()
	newThread := req.ThreadID == ""
	if newThread && (req.Model == "" || req.Effort == "") {
		// The model and effort the chat shows (engine.TurnSettings).
		ms, err := srv.Models(ctx)
		if err != nil {
			fmt.Fprintf(a.cfg.Log, "codexagent: model/list before the turn: %v\n", err)
		}
		req.Model, req.Effort = engine.TurnSettings(engineModels(ms), req.Model, req.Effort)
	}
	threadID := req.ThreadID
	if newThread {
		params := codex.ThreadStartParams{Cwd: req.Cwd, Model: req.Model}
		if req.Effort != "" {
			params.Config = map[string]any{"model_reasoning_effort": req.Effort}
		}
		th, err := srv.ThreadStart(ctx, params)
		if err != nil {
			return a.notStarted(ctx, err)
		}
		lease.Loaded(th.ID)
		threadID = th.ID
		if hooks.ThreadStarted != nil {
			if err := hooks.ThreadStarted(threadID); err != nil {
				return engine.TurnOutcome{NotStarted: true, Status: engine.StatusFailed, Error: "binding the new thread failed: " + err.Error()}, nil
			}
		}
	} else if err := lease.Load(ctx, threadID); err != nil {
		return a.notStarted(ctx, err)
	}
	in := []codex.Input{}
	if strings.TrimSpace(req.Text) != "" {
		in = append(in, codex.Input{Text: req.Text})
	}
	for _, img := range req.Images {
		in = append(in, codex.Input{Image: img})
	}
	rt := &runningTurn{clientID: req.TurnKey, srv: srv, threadID: threadID, queueCancelled: make(chan struct{})}
	a.mu.Lock()
	a.running[req.ConvID] = rt
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		if a.running[req.ConvID] == rt {
			delete(a.running, req.ConvID)
		}
		a.mu.Unlock()
	}()
	// A cancel during app-server start (review L4): the engine marks the
	// turn cancelled before it calls Interrupt, so either this check sees
	// it or Interrupt finds the registered turn.
	if hooks.Cancelled != nil && hooks.Cancelled() {
		return engine.TurnOutcome{NotStarted: true, Status: engine.StatusInterrupted, Error: "cancelled before Codex started the turn"}, nil
	}
	if req.Model != "" || req.Effort != "" {
		if !newThread {
			if err := srv.ApplyThreadSettings(ctx, threadID, req.Model, req.Effort); err != nil {
				return a.notStarted(ctx, fmt.Errorf("could not confirm model settings: %w", err))
			}
		}
		if hooks.SettingsApplied != nil {
			if err := hooks.SettingsApplied(); err != nil {
				return engine.TurnOutcome{NotStarted: true, Status: engine.StatusFailed, Error: "recording the model settings failed: " + err.Error()}, nil
			}
		}
	}
	var reloadMissingThread func(context.Context) error
	if !newThread {
		reloadMissingThread = func(ctx context.Context) error {
			if hooks.Cancelled != nil && hooks.Cancelled() {
				return codex.ErrQueueCancelled
			}
			if err := lease.Reload(ctx, threadID); err != nil {
				return err
			}
			if hooks.Cancelled != nil && hooks.Cancelled() {
				return codex.ErrQueueCancelled
			}
			return nil
		}
	}
	res, err := srv.RunTurn(ctx, codex.TurnStartParams{
		ThreadID: threadID, Input: in, ClientID: req.TurnKey, Cwd: req.Cwd,
		Queue: req.Queue, QueueCancelled: rt.queueCancelled,
		Queued: func(id string) {
			a.mu.Lock()
			rt.queueID = id
			pending := rt.interrupt
			a.mu.Unlock()
			if hooks.Ready != nil {
				hooks.Ready()
			}
			if pending {
				_ = a.Interrupt(ctx, req.ConvID)
			}
		},
	}, a.cfg.Poll, codex.TurnHooks{
		ReloadMissingThread: reloadMissingThread,
		Started: func(id string) {
			a.mu.Lock()
			rt.turnID = id
			pending := rt.interrupt
			a.mu.Unlock()
			if pending {
				go func() {
					ictx, cancel := context.WithTimeout(ctx, 30*time.Second)
					defer cancel()
					if err := srv.TurnInterrupt(ictx, threadID, id); err != nil {
						fmt.Fprintf(a.cfg.Log, "codexagent: interrupt after start: %v\n", err)
					}
				}()
			}
			if hooks.Started != nil {
				hooks.Started(id)
			}
			if req.GenerateTitle && newThread && hooks.Title != nil && !pending {
				a.startTitle(ctx, req, threadID, lease, hooks.Title)
			}
		},
		Progress:    hooks.Progress,
		Compacted:   hooks.Compacted,
		Activity:    hooks.Activity,
		Waiting:     hooks.Waiting,
		TurnChanged: hooks.Ready,
		Retrying:    hooks.Retrying,
	})
	var ns *codex.ErrNotStarted
	switch {
	case errors.Is(err, codex.ErrQueueCancelled):
		if !req.Queue {
			return engine.TurnOutcome{NotStarted: true, Status: engine.StatusInterrupted, Error: "cancelled before Codex started the turn"}, nil
		}
		return engine.TurnOutcome{NotStarted: true, Status: engine.StatusInterrupted, Error: "cancelled before queued input dispatched"}, nil
	case errors.As(err, &ns):
		return a.notStarted(ctx, ns.Err)
	case err != nil && ctx.Err() != nil:
		return engine.TurnOutcome{CodexTurnID: res.TurnID}, ctx.Err()
	case errors.Is(err, codex.ErrExited):
		if a.cfg.Server.SharedDir != "" {
			select {
			case <-srv.Done():
			case <-ctx.Done():
				return engine.TurnOutcome{}, ctx.Err()
			case <-time.After(5 * time.Second):
				return engine.TurnOutcome{CodexTurnID: res.TurnID}, engine.ErrBackendUncertain
			}
		}
		a.dropUnshared(req.ConvID)
		return engine.TurnOutcome{CodexTurnID: res.TurnID, ResumeAfterInterruption: a.rememberStopped(req.ConvID, srv), Error: srv.ExitReason()}, engine.ErrUnknownOutcome
	case err != nil:
		if a.cfg.Server.SharedDir != "" {
			if errors.Is(err, codex.ErrQueuedDispatchUncertain) {
				return engine.TurnOutcome{}, fmt.Errorf("%w: %v", engine.ErrQueuedDispatchUncertain, err)
			}
			return engine.TurnOutcome{CodexTurnID: res.TurnID}, fmt.Errorf("%w: %v", engine.ErrBackendUncertain, err)
		}
		// The server may still be running the turn (review M4): kill its
		// process group before the engine looks the turn up, so the turn
		// cannot go on and the next turn never runs beside it.
		a.dropUnshared(req.ConvID)
		return engine.TurnOutcome{CodexTurnID: res.TurnID, ResumeAfterInterruption: a.rememberStopped(req.ConvID, srv), Error: err.Error()}, fmt.Errorf("%w: %v", engine.ErrUnknownOutcome, err)
	}
	out := outcome(res.TurnID, res.Status, res.Final, res.Err, res.Usage)
	out.RolloutPath = srv.Info(threadID).RolloutPath
	return out, nil
}

func (a *Agent) notStarted(ctx context.Context, err error) (engine.TurnOutcome, error) {
	if ctx.Err() != nil {
		return engine.TurnOutcome{}, ctx.Err()
	}
	o := engine.TurnOutcome{NotStarted: true, Status: engine.StatusFailed, Error: err.Error()}
	if codex.IsActiveWriter(err) {
		o.ActiveWriter = true
	}
	if te := (&codex.TurnError{Message: err.Error()}); te.Capacity() {
		o.Capacity = true
	}
	return o, nil
}

func outcome(turnID, status, final string, terr *codex.TurnError, u *codex.Usage) engine.TurnOutcome {
	o := engine.TurnOutcome{CodexTurnID: turnID, Final: final}
	switch status {
	case codex.StatusCompleted:
		o.Status = engine.StatusCompleted
	case codex.StatusInterrupted:
		o.Status = engine.StatusInterrupted
	case codex.StatusInProgress:
		o.Status = engine.StatusInProgress
	case codex.StatusFailed:
		o.Status = engine.StatusFailed
	default:
		o.Status = engine.StatusUnknown
	}
	if terr != nil {
		o.Error = terr.Message
		o.Capacity = terr.Capacity()
		o.ReconnectExhausted = terr.ReconnectExhausted()
	}
	if u != nil {
		o.Usage = engine.Usage{Input: u.Input, Cached: u.Cached, Output: u.Output, Reasoning: u.Reasoning, Total: u.Total}
	}
	return o
}

// Lookup finds the turn carrying turnKey on threadID.
func (a *Agent) Lookup(ctx context.Context, convID int64, threadID, turnKey string) (engine.TurnOutcome, bool, error) {
	if threadID == "" {
		return engine.TurnOutcome{}, false, nil
	}
	// The conversation's own server when it runs; otherwise the auxiliary
	// one, so no conversation server is started without its working
	// directory and then reused for the next turn (review L10). The lookup
	// only reads the thread.
	k := key(convID)
	if !a.pool.Busy(k) {
		k = auxKey
	}
	lease, err := a.pool.Acquire(ctx, k, a.serverConfig(""))
	if err != nil {
		return engine.TurnOutcome{}, false, err
	}
	defer lease.Release()
	a.mu.Lock()
	active := a.running[convID] != nil
	a.mu.Unlock()
	if !active && a.cfg.Server.SharedDir != "" {
		if _, err := lease.Server().RemoveQueuedInput(ctx, threadID, turnKey); err != nil {
			return engine.TurnOutcome{}, false, err
		}
	}
	t, ok, err := lease.Server().FindTurn(ctx, threadID, turnKey)
	if err != nil || !ok {
		return engine.TurnOutcome{}, ok, err
	}
	return outcome(t.ID, t.Status, t.Final(), t.Error, nil), true, nil
}

func (a *Agent) ObserveSteer(ctx context.Context, convID int64, thread, client, target string) (string, bool, error) {
	k := key(convID)
	if srv := a.pool.Peek(k); srv == nil || srv.Disconnected() {
		k = auxKey
	}
	lease, err := a.pool.Acquire(ctx, k, a.serverConfig(""))
	if err != nil {
		return "", false, err
	}
	defer lease.Release()
	return lease.Server().ObserveSteer(ctx, thread, client, target)
}

// Interrupt asks Codex to stop the running turn of convID. A turn still
// being started either sees the engine's cancel flag before turn/start
// (TurnHooks.Cancelled) or, once turn/start was sent, is interrupted as
// soon as Codex reports it started.
func (a *Agent) Interrupt(ctx context.Context, convID int64) error {
	return a.interruptExecution(ctx, convID, "")
}

// InterruptExecution never redirects a delayed switch to a later execution.
func (a *Agent) InterruptExecution(ctx context.Context, convID int64, clientID string) error {
	return a.interruptExecution(ctx, convID, clientID)
}
func (a *Agent) interruptExecution(ctx context.Context, convID int64, clientID string) error {
	if clientID == "" {
		a.CancelTitle(convID)
	}
	a.mu.Lock()
	rt := a.running[convID]
	if clientID != "" && rt != nil && rt.clientID != clientID {
		a.mu.Unlock()
		return nil
	}
	var turnID string
	if rt != nil {
		turnID = rt.turnID
		if turnID == "" {
			rt.interrupt = true
		}
	}
	a.mu.Unlock()
	if rt == nil {
		return nil
	}
	if turnID == "" {
		a.mu.Lock()
		qid := rt.queueID
		a.mu.Unlock()
		if qid != "" {
			deleted, err := rt.srv.QueueDelete(ctx, rt.threadID, qid)
			if err != nil {
				return err
			}
			if deleted {
				a.mu.Lock()
				select {
				case <-rt.queueCancelled:
				default:
					close(rt.queueCancelled)
				}
				a.mu.Unlock()
			}
		}
		return nil
	}
	return rt.srv.TurnInterrupt(ctx, rt.threadID, turnID)
}

// Kill ends the app-server of convID.
func (a *Agent) Kill(convID int64) {
	a.CancelTitle(convID)
	a.mu.Lock()
	attached := a.attached[convID] > 0
	a.mu.Unlock()
	if !attached {
		a.pool.Drop(key(convID))
	}
}

// Fork forks threadID after lastTurnID into a new thread.
func (a *Agent) Fork(ctx context.Context, _ int64, threadID, lastTurnID, cwd string) (engine.Forked, error) {
	// thread/fork loads the child in its creator. Never use the parent's
	// server: it may keep running while the child starts in another server.
	var th codex.Thread
	err := a.pool.WithTemporary(ctx, a.serverConfig(cwd), func(srv *codex.Server) (err error) {
		th, err = srv.ThreadFork(ctx, threadID, lastTurnID, cwd)
		return err
	})
	if err != nil {
		return engine.Forked{}, err
	}
	return engine.Forked{ThreadID: th.ID, Path: th.Path}, nil
}

// Models lists the models Codex offers (any running or a fresh server).
func (a *Agent) Models(ctx context.Context) ([]engine.Model, error) {
	lease, err := a.pool.AcquireCurrent(ctx, auxKey, a.serverConfig(""))
	if err != nil {
		return nil, err
	}
	defer lease.Release()
	ms, err := lease.Server().Models(ctx)
	if err != nil {
		return nil, err
	}
	return engineModels(ms), nil
}

func engineModels(ms []codex.Model) []engine.Model {
	out := make([]engine.Model, 0, len(ms))
	for _, m := range ms {
		em := engine.Model{ID: m.ID, DisplayName: m.DisplayName, Default: m.IsDefault, Effort: m.DefaultEffort}
		for _, e := range m.Efforts {
			em.Efforts = append(em.Efforts, e.Effort)
		}
		out = append(out, em)
	}
	return out
}

// Maintain reaps idle app-servers.
func (a *Agent) Maintain() {
	a.pool.Reap()
	a.pruneQuestionRequests()
}

// Close ends every app-server.
func (a *Agent) Close() {
	a.mu.Lock()
	a.closed = true
	if a.titleCancel != nil {
		a.titleCancel()
	}
	a.mu.Unlock()
	a.titleWG.Wait()
	a.pool.Close(2 * time.Second)
}

// Info is what the app-server of convID knows of threadID: the active
// goal (from thread/resume's goal snapshot, goal calls and notifications)
// and the thread's effective model settings.
func (a *Agent) Info(convID int64, threadID string) engine.TurnInfo {
	srv := a.pool.Peek(key(convID))
	if srv == nil || threadID == "" {
		return engine.TurnInfo{}
	}
	t := srv.Info(threadID)
	out := engine.TurnInfo{Model: t.Model, Effort: t.Effort, Tier: t.Tier}
	out.Goal.Known = t.GoalKnown
	out.Goal.Observed = true
	if t.Goal != nil {
		out.Goal.State = t.Goal.Clone()
	}
	out.SelfTurn = t.Turn != "" && t.Turn != a.ownTurn(convID, srv)
	if out.SelfTurn {
		out.NativeTurn = t.Turn
	}
	return out
}

// ownTurn is the Codex turn id of the helper's running turn of convID on
// srv ("" when none or not started yet).
func (a *Agent) ownTurn(convID int64, srv *codex.Server) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if rt := a.running[convID]; rt != nil && rt.srv == srv {
		return rt.turnID
	}
	return ""
}

// Goal reads persisted state without starting the execution thread.
func (a *Agent) Goal(ctx context.Context, convID int64, threadID, cwd string) (engine.GoalState, error) {
	lease, err := a.pool.Acquire(ctx, key(convID), a.serverConfig(cwd))
	if err != nil {
		return engine.GoalState{}, err
	}
	defer lease.Release()
	g, err := lease.Server().GoalGet(ctx, threadID)
	if codex.IsGoalsUnavailable(err) {
		return engine.GoalState{}, fmt.Errorf("%w: %v", engine.ErrGoalsUnavailable, err)
	}
	if err != nil || g == nil {
		return engine.GoalState{}, err
	}
	return g.Clone(), nil
}

// ClearGoal changes only the native goal, even on a cold server.
func (a *Agent) ClearGoal(ctx context.Context, convID int64, threadID, cwd string) error {
	lease, err := a.pool.Acquire(ctx, key(convID), a.serverConfig(cwd))
	if err != nil {
		return err
	}
	defer lease.Release()
	return lease.Server().GoalClear(ctx, threadID)
}

// ActivateGoal loads the thread and commits its settings before letting Codex
// start autonomous work. Pause an existing goal first when its settings differ,
// including on a cold server where loading an active goal could start a turn.
func (a *Agent) ActivateGoal(ctx context.Context, convID int64, threadID, cwd, objective, model, effort string) (engine.GoalState, error) {
	lease, err := a.pool.Acquire(ctx, key(convID), a.serverConfig(cwd))
	if err != nil {
		return engine.GoalState{}, err
	}
	defer lease.Release()
	srv := lease.Server()
	cur, err := srv.GoalGet(ctx, threadID)
	if err != nil {
		return engine.GoalState{}, err
	}
	if cur == nil && objective == "" {
		return engine.GoalState{}, nil
	}
	info := srv.Info(threadID)
	shared := !a.ModelSwitchAllowed(convID)
	if shared && (model != "" || effort != "") {
		thread, err := srv.ThreadRead(ctx, threadID, false)
		if err != nil {
			return engine.GoalState{}, fmt.Errorf("could not read the shared thread: %w", err)
		}
		info.Model, info.Effort = thread.Model, thread.Effort
	}
	settingsDiffer := model != "" && model != info.Model || effort != "" && effort != info.Effort
	alreadyActive := cur != nil && cur.Status == codex.GoalActive
	sharedUpdate := settingsDiffer && shared
	if sharedUpdate {
		if alreadyActive {
			return engine.GoalState{}, fmt.Errorf("pause the active goal before changing its shared model settings")
		}
		if err := a.applyIdleSharedSettings(ctx, convID, srv, threadID, model, effort); err != nil {
			return engine.GoalState{}, fmt.Errorf("could not apply shared goal settings: %w", err)
		}
	}
	if alreadyActive && settingsDiffer && !sharedUpdate {
		if _, err := pauseNativeGoal(ctx, srv, threadID); err != nil {
			return engine.GoalState{}, err
		}
		// Only the autonomous turn needs replacing. A separate helper request
		// retains its own execution and can finish while the goal is paused.
		if _, err := a.interruptNativeTurn(ctx, convID, srv, threadID, srv.Info(threadID).Turn); err != nil {
			return engine.GoalState{}, err
		}
	}
	if !sharedUpdate {
		if err := lease.Load(ctx, threadID); err != nil {
			return engine.GoalState{}, err
		}
		if settingsDiffer {
			if err := srv.ApplyThreadSettings(ctx, threadID, model, effort); err != nil {
				return engine.GoalState{}, fmt.Errorf("could not apply model settings: %w", err)
			}
		}
	}
	if alreadyActive && !settingsDiffer && objective == "" {
		return cur.Clone(), nil
	}
	g, err := srv.GoalSet(ctx, threadID, objective, codex.GoalActive)
	if err != nil {
		return engine.GoalState{}, err
	}
	if g.Status != codex.GoalActive {
		return engine.GoalState{}, fmt.Errorf("goal activation was not confirmed: %s", g.Status)
	}
	return g.Clone(), nil
}

func pauseNativeGoal(ctx context.Context, srv *codex.Server, threadID string) (codex.Goal, error) {
	g, err := srv.GoalSet(ctx, threadID, "", codex.GoalPaused)
	if err == nil && g.Status != codex.GoalPaused {
		err = fmt.Errorf("goal pause was not confirmed: %s", g.Status)
	}
	return g, err
}

// StopGoal reconciles the goal without resuming execution, then interrupts
// the selected independent native turn. The engine stops its own selected
// helper execution separately, even when goal confirmation fails.
func (a *Agent) StopGoal(ctx context.Context, convID int64, threadID, cwd, nativeTurn string, live bool) (engine.GoalStopped, error) {
	var out engine.GoalStopped
	lease, err := a.pool.Acquire(ctx, key(convID), a.serverConfig(cwd))
	if err != nil {
		return out, err
	}
	defer lease.Release()
	srv := lease.Server()
	// Reconcile even when the observation is missing: nil is not proof of absence.
	g, err := srv.GoalGet(ctx, threadID)
	if err != nil && !codex.IsGoalsUnavailable(err) {
		return out, err
	}
	if g != nil && g.Status == codex.GoalActive {
		paused, err := pauseNativeGoal(ctx, srv, threadID)
		if err != nil {
			return out, err
		}
		out.Paused, out.Objective = true, paused.Objective
		if live {
			// A goal can start a successor between admission and the pause.
			nativeTurn = srv.Info(threadID).Turn
		}
	} else if g != nil && g.Status == codex.GoalPaused {
		out.Objective = g.Objective
	}
	out.Interrupted, err = a.interruptNativeTurn(ctx, convID, srv, threadID, nativeTurn)
	return out, err
}

func (a *Agent) interruptNativeTurn(ctx context.Context, convID int64, srv *codex.Server, threadID, turn string) (bool, error) {
	if turn == "" || srv.Info(threadID).Turn != turn || turn == a.ownTurn(convID, srv) {
		return false, nil
	}
	// Subscribe before interrupting so fast completion cannot be missed.
	ended := make(chan struct{}, 1)
	unsub := srv.Subscribe(threadID, func(n codex.Notification) {
		if n.Method == "turn/completed" {
			select {
			case ended <- struct{}{}:
			default:
			}
		}
	})
	defer unsub()
	if err := srv.TurnInterrupt(ctx, threadID, turn); err != nil && srv.Info(threadID).Turn == turn {
		return false, err
	}
	for srv.Info(threadID).Turn == turn {
		select {
		case <-ended:
		case <-ctx.Done():
			return false, fmt.Errorf("goal paused but turn stop is unconfirmed: %w", ctx.Err())
		}
	}
	return true, nil
}

// Steer appends input without creating another execution observer.
func (a *Agent) Steer(ctx context.Context, req engine.TurnRequest, expected string) error {
	srv := a.pool.Peek(key(req.ConvID))
	if srv == nil {
		fmt.Fprintf(a.cfg.Log, "codexagent: steer deferred conv=%d thread=%q client=%q target=%q reason=server-unavailable\n", req.ConvID, req.ThreadID, req.TurnKey, expected)
		return engine.ErrSteerExpired
	}
	// An empty notification cache does not disprove the ID returned by turn/start.
	// Codex checks expectedTurnId before accepting the input.
	if current := srv.Info(req.ThreadID).Turn; current != "" && current != expected {
		fmt.Fprintf(a.cfg.Log, "codexagent: steer deferred conv=%d thread=%q client=%q target=%q cached=%q reason=cached-target-changed\n", req.ConvID, req.ThreadID, req.TurnKey, expected, current)
		return engine.ErrSteerExpired
	}
	input := []codex.Input{}
	if strings.TrimSpace(req.Text) != "" {
		input = append(input, codex.Input{Text: req.Text})
	}
	for _, im := range req.Images {
		input = append(input, codex.Input{Image: im})
	}
	err := srv.TurnSteer(ctx, codex.TurnStartParams{ThreadID: req.ThreadID, ClientID: req.TurnKey, Input: input}, expected)
	var re *codex.RPCError
	if errors.As(err, &re) {
		low := strings.ToLower(re.Message)
		if strings.Contains(low, "no active turn") || strings.Contains(low, "no running turn") || strings.Contains(low, "mismatch") || strings.Contains(low, "does not match") || strings.Contains(low, "expected active turn id") {
			srv.ForgetTurn(req.ThreadID, expected)
			fmt.Fprintf(a.cfg.Log, "codexagent: steer deferred conv=%d thread=%q client=%q target=%q rpc_code=%d reason=codex-rejected-target\n", req.ConvID, req.ThreadID, req.TurnKey, expected, re.Code)
			return engine.ErrSteerExpired
		}
		return &engine.InputRejected{Reason: re.Message}
	}
	return err
}

// Attach reuses the conversation's existing pool lease. The native server
// fans out notifications; the helper does not copy token deltas for TUI.
func (a *Agent) Attach(ctx context.Context, conv int64, thread, cwd string, bind func(string) error) (engine.TUIEndpoint, func(), <-chan struct{}, error) {
	if a.cfg.Server.SharedDir == "" {
		return engine.TUIEndpoint{}, nil, nil, engine.ErrUnmanagedThread
	}
	lease, err := a.pool.AcquireCurrent(ctx, key(conv), a.serverConfig(cwd))
	if err != nil {
		return engine.TUIEndpoint{}, nil, nil, err
	}
	srv := lease.Server()
	if thread != "" {
		err = lease.Load(ctx, thread)
	}
	if err != nil {
		lease.Release()
		return engine.TUIEndpoint{}, nil, nil, err
	}
	ep := srv.Endpoint()
	modern := engine.TUIReadinessRequested(ctx)
	threads := a.tuiThreads
	if modern {
		threads = a.readyThreads
	}
	a.mu.Lock()
	a.attached[conv]++
	a.mu.Unlock()
	// Register before publishing the endpoint. Native notifications and server
	// requests are read in order, so binding completes before approvals route.
	attached, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-srv.Done():
			cancel()
		case <-attached.Done():
		}
	}()
	var mu sync.Mutex
	closed, ready, counted := false, !modern, false
	updateOwner := func() { // caller holds mu
		want := ready && !closed && thread != ""
		if want == counted {
			return
		}
		a.mu.Lock()
		if want {
			threads[thread]++
		} else {
			threads[thread]--
			if threads[thread] == 0 {
				delete(threads, thread)
			}
		}
		a.mu.Unlock()
		counted = want
	}
	updateOwner() // the attachment has not been published yet
	var setReady func(bool)
	if modern {
		setReady = func(value bool) {
			mu.Lock()
			defer mu.Unlock()
			ready = value
			updateOwner()
		}
	}
	unsubscribe := func() {}
	if thread == "" {
		unsubscribe = srv.Subscribe("", func(n codex.Notification) {
			if n.Method != "thread/started" {
				return
			}
			var p struct {
				Thread struct {
					ID        string
					Ephemeral bool
				}
			}
			// This new conversation has its own leased server. Native Codex
			// can canonicalize cwd, so directory spelling is not its identity.
			if json.Unmarshal(n.Params, &p) != nil || p.Thread.ID == "" || p.Thread.Ephemeral {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if closed || thread != "" {
				return
			}
			thread = p.Thread.ID
			lease.Loaded(thread)
			if !modern {
				updateOwner()
			}
			if err := bind(thread); err != nil {
				fmt.Fprintf(a.cfg.Log, "codexagent: bind new TUI thread: %v\n", err)
				cancel()
				return
			}
			updateOwner()
		})
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			unsubscribe()
			mu.Lock()
			closed = true
			updateOwner()
			closedThread := thread
			cancel()
			mu.Unlock()
			a.mu.Lock()
			a.attached[conv]--
			if a.attached[conv] == 0 {
				delete(a.attached, conv)
			}
			a.mu.Unlock()
			srv.AnswerPendingRequests(closedThread)
			lease.Release()
		})
	}
	mu.Lock()
	endpoint := engine.TUIEndpoint{ThreadID: thread, URL: ep.URL, Token: ep.Token, SetReady: setReady}
	mu.Unlock()
	return endpoint, release, attached.Done(), nil
}
func (a *Agent) Active() bool { return a.pool.Running() }

func (a *Agent) dropUnshared(conv int64) {
	if a.cfg.Server.SharedDir == "" {
		a.pool.Drop(key(conv))
	}
}

func (a *Agent) CurrentTurn(conv int64, thread string) string {
	if srv := a.pool.Peek(key(conv)); srv != nil {
		return srv.Info(thread).Turn
	}
	return ""
}

func (a *Agent) ApprovalWait(conv int64, thread, turn string) (waiting, unconfirmed bool) {
	if srv := a.pool.Peek(key(conv)); srv != nil {
		return srv.ApprovalWait(thread, turn)
	}
	return false, false
}

func (*Agent) TranscriptProgress() bool { return true }

// ModelSwitchAllowed reports whether the helper may interrupt and continue
// work as part of a model switch.
func (a *Agent) ModelSwitchAllowed(convID int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.attached[convID] == 0
}

// NativeModelSettings reads the existing thread without resuming it.
func (a *Agent) NativeModelSettings(ctx context.Context, convID int64, threadID, cwd string) (string, string, error) {
	lease, err := a.pool.Acquire(ctx, key(convID), a.serverConfig(cwd))
	if err != nil {
		return "", "", err
	}
	defer lease.Release()
	srv := lease.Server()
	thread, err := srv.ThreadRead(ctx, threadID, false)
	if err != nil {
		return "", "", err
	}
	if thread.Model != "" {
		return thread.Model, thread.Effort, nil
	}
	info := srv.Info(threadID)
	return info.Model, info.Effort, nil
}

// ApplyIdleModelSettings applies an explicit command. A shared TUI thread
// stays on its existing app-server and is checked without resuming it.
func (a *Agent) ApplyIdleModelSettings(ctx context.Context, convID int64, threadID, cwd, model, effort string) error {
	if !a.ModelSwitchAllowed(convID) {
		return a.applyIdleSharedSettings(ctx, convID, a.pool.Peek(key(convID)), threadID, model, effort)
	}
	lease, err := a.pool.Acquire(ctx, key(convID), a.serverConfig(cwd))
	if err != nil {
		return err
	}
	defer lease.Release()
	srv := lease.Server()
	if !a.ModelSwitchAllowed(convID) {
		return a.applyIdleSharedSettings(ctx, convID, srv, threadID, model, effort)
	}
	if err := lease.Load(ctx, threadID); err != nil {
		return err
	}
	if srv.Info(threadID).Turn != "" {
		return fmt.Errorf("wait until the Codex thread is idle")
	}
	return srv.ApplyThreadSettings(ctx, threadID, model, effort)
}

func (a *Agent) applyIdleSharedSettings(ctx context.Context, convID int64, srv *codex.Server, threadID, model, effort string) error {
	a.mu.Lock()
	attached, running := a.attached[convID] > 0, a.running[convID] != nil
	a.mu.Unlock()
	if !attached || srv == nil || threadID == "" {
		return fmt.Errorf("the shared Codex thread is no longer attached")
	}
	info := srv.Info(threadID)
	if !info.GoalKnown {
		if _, err := srv.GoalGet(ctx, threadID); err != nil && !codex.IsGoalsUnavailable(err) {
			return fmt.Errorf("could not confirm the shared goal state: %w", err)
		}
		info = srv.Info(threadID)
	}
	if running || info.Turn != "" || info.Goal != nil && info.Goal.Status == codex.GoalActive {
		return fmt.Errorf("wait until this shared chat is idle and its goal is inactive")
	}
	// The helper may not be subscribed to a thread opened by the TUI.
	// Read its live status and settings without resuming or subscribing.
	thread, err := srv.ThreadRead(ctx, threadID, false)
	if err != nil {
		return fmt.Errorf("could not read the shared thread: %w", err)
	}
	if thread.Status.Type != "idle" {
		return fmt.Errorf("wait until Codex confirms this shared chat is idle")
	}
	if thread.Model == "" {
		return fmt.Errorf("Codex did not provide the settings needed for a shared update")
	}
	matches := func(th codex.Thread) bool {
		return (model == "" || th.Model == model) && (effort == "" || th.Effort == effort)
	}
	if matches(thread) {
		return nil
	}
	// A native turn can start after the idle check. This RPC sets thread
	// defaults and never interrupts or resubmits that turn.
	if err := srv.UpdateThreadSettings(ctx, threadID, model, effort); err != nil {
		return err
	}
	thread, err = srv.ThreadRead(ctx, threadID, false)
	if err != nil {
		return fmt.Errorf("could not confirm effective settings: %w", err)
	}
	if !matches(thread) {
		return fmt.Errorf("Codex reported %q / %q after the update", thread.Model, thread.Effort)
	}
	return nil
}

func (a *Agent) rememberStopped(convID int64, srv *codex.Server) bool {
	stopped := srv.Exited()
	if stopped {
		a.mu.Lock()
		a.stopped[convID] = true
		a.mu.Unlock()
	}
	return stopped
}

// RecoveryExecutorStopped excludes active native/TUI execution. Startup needs
// retained process evidence; a live failure can attest its own executor's exit.
func (a *Agent) RecoveryExecutorStopped(convID int64) bool {
	a.mu.Lock()
	ready := (a.prepared || a.stopped[convID]) && a.cfg.PIDFile != "" && a.attached[convID] == 0 && a.running[convID] == nil
	a.mu.Unlock()
	return ready && a.pool.Peek(key(convID)) == nil
}
