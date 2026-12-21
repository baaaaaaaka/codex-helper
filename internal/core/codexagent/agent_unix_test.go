//go:build !windows

package codexagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/codex"
	"github.com/baaaaaaaka/codex-helper/internal/core/engine"
	"github.com/baaaaaaaka/codex-helper/internal/core/internal/leakcheck"
	"github.com/baaaaaaaka/codex-helper/internal/e2e/fakecodex"
	"github.com/baaaaaaaka/codex-helper/internal/helperpath"
	"github.com/baaaaaaaka/codex-helper/internal/sqlitestate"
)

const envFake = "CODEXAGENT_TEST_FAKE_CODEX"

// TestMain doubles as the fake Codex binary.
func TestMain(m *testing.M) {
	if os.Getenv(envFake) == "1" {
		home := os.Getenv("CODEX_HOME")
		err := fakecodex.Serve(fakecodex.Config{
			In: os.Stdin, Out: os.Stdout, Log: io.Discard,
			Store:       fakecodex.Store{Dir: filepath.Join(home, "e2e-fakecodex")},
			SessionsDir: filepath.Join(home, "sessions"), CodexHome: home,
			Brain: os.Getenv(fakecodex.EnvBrainURL), Kind: "work",
		})
		if err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	leakcheck.Main(m)
}

func TestSteerWithMissingActiveTurnNotification(t *testing.T) {
	release := make(chan struct{})
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/begin":
			_ = json.NewEncoder(w).Encode(fakecodex.Plan{Seq: 1})
		case "/await":
			select {
			case <-release:
				_ = json.NewEncoder(w).Encode(fakecodex.AwaitResult{Outcome: "answered", Answer: "done"})
			case <-r.Context().Done():
			}
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer func() { brain.CloseClientConnections(); brain.Close() }()
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	var log bytes.Buffer
	a := New(Config{
		Server: codex.Config{Bin: exe, Env: []string{envFake + "=1", "CODEX_HOME=" + home, fakecodex.EnvBrainURL + "=" + brain.URL}, Dir: home, Log: io.Discard},
		Log:    &log,
	})
	defer a.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lease, err := a.pool.AcquireCurrent(ctx, key(1), a.serverConfig(home))
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	srv := lease.Server()
	thread, err := srv.ThreadStart(ctx, codex.ThreadStartParams{Cwd: home})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	unsub := srv.Subscribe(thread.ID, func(n codex.Notification) {
		if n.Method == "turn/started" {
			started <- struct{}{}
		}
	})
	defer unsub()
	turn, err := srv.TurnStart(ctx, codex.TurnStartParams{
		ThreadID: thread.ID, Input: []codex.Input{{Text: "first input"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Discard the notification-derived snapshot. The ID from turn/start
	// remains valid until Codex settles the turn.
	srv.ForgetTurn(thread.ID, turn)
	if got := a.CurrentTurn(1, thread.ID); got != "" {
		t.Fatalf("notification cache: %q, want empty", got)
	}
	const prompt = "additional direction"
	req := engine.TurnRequest{ConvID: 1, ThreadID: thread.ID, TurnKey: "steer-1", Text: prompt}
	if err := a.Steer(ctx, req, turn); err != nil {
		t.Fatalf("steer with empty notification cache: %v", err)
	}
	req.TurnKey = "steer-stale"
	if err := a.Steer(ctx, req, "wrong-turn"); !errors.Is(err, engine.ErrSteerExpired) {
		t.Fatalf("stale turn ID: %v, want ErrSteerExpired", err)
	}
	if !strings.Contains(log.String(), "reason=codex-rejected-target") || strings.Contains(log.String(), prompt) {
		t.Fatalf("steer diagnostics: %q", log.String())
	}
	view, err := srv.RecentTurns(ctx, thread.ID, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(view) != 1 || view[0].ID != turn || len(view[0].Items) != 2 {
		t.Fatalf("expected one added input in the original turn, got %+v", view)
	}
	item := view[0].Items[1]
	if item.ClientID != "steer-1" || len(item.Content) != 1 || item.Content[0].Text != prompt {
		t.Fatalf("unexpected added input: %+v", item)
	}
}

// Review M4: when turn/start fails with an error that is neither a
// rejection nor an exit, the turn may be running; the agent kills the
// app-server's process group before reporting the outcome unknown, so the
// turn cannot go on beside the next one.
func TestUnknownStartErrorKillsTheServer(t *testing.T) {
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/begin":
			_ = json.NewEncoder(w).Encode(fakecodex.Plan{Seq: 1, MalformedStart: true})
		case "/await":
			<-r.Context().Done() // the turn runs until its server dies
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer func() { brain.CloseClientConnections(); brain.Close() }()
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	pidFile := filepath.Join(home, "pids.json")
	a := New(Config{
		Server:  codex.Config{Bin: exe, Env: []string{envFake + "=1", "CODEX_HOME=" + home, fakecodex.EnvBrainURL + "=" + brain.URL}, Dir: home},
		PIDFile: pidFile, Poll: 100 * time.Millisecond,
	})
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var pid int
	out, err := a.Run(ctx, engine.TurnRequest{ConvID: 1, Cwd: home, TurnKey: "k-1", Text: "hello"}, engine.TurnHooks{
		ThreadStarted: func(string) error {
			db, err := sqlitestate.Open(pidFile+".sqlite", true)
			if err != nil {
				return err
			}
			defer db.Close()
			return db.QueryRow(`SELECT pid FROM app_servers`).Scan(&pid)
		},
	})
	if !errors.Is(err, engine.ErrUnknownOutcome) {
		t.Fatalf("Run: %v, want ErrUnknownOutcome", err)
	}
	if !out.ResumeAfterInterruption || out.Error == "" || !a.RecoveryExecutorStopped(1) {
		t.Fatalf("stopped executor did not preserve recovery evidence: %+v", out)
	}
	if pid == 0 {
		t.Fatal("no app-server pid recorded")
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("app-server %d still alive after an unknown outcome (kill 0: %v)", pid, err)
	}
}

// Review L4: a cancel that arrives while the app-server is still starting
// (Interrupt finds no registered turn) stops the turn before turn/start.
func TestCancelDuringStartNeverStartsTheTurn(t *testing.T) {
	var begins atomic.Int32
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/begin" {
			begins.Add(1)
			_ = json.NewEncoder(w).Encode(fakecodex.Plan{Seq: 1})
			return
		}
		_, _ = w.Write([]byte("{}"))
	}))
	defer func() { brain.CloseClientConnections(); brain.Close() }()
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	a := New(Config{
		Server: codex.Config{Bin: exe, Env: []string{envFake + "=1", "CODEX_HOME=" + home, fakecodex.EnvBrainURL + "=" + brain.URL}, Dir: home},
		Poll:   100 * time.Millisecond,
	})
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var cancelled atomic.Bool
	out, err := a.Run(ctx, engine.TurnRequest{ConvID: 1, Cwd: home, TurnKey: "k-1", Text: "hello"}, engine.TurnHooks{
		ThreadStarted: func(string) error {
			// The engine marks the turn cancelled, then calls Interrupt.
			cancelled.Store(true)
			if err := a.Interrupt(ctx, 1); err != nil {
				t.Errorf("Interrupt during start: %v", err)
			}
			return nil
		},
		Cancelled: cancelled.Load,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !out.NotStarted {
		t.Fatalf("outcome %+v, want not started", out)
	}
	if n := begins.Load(); n != 0 {
		t.Fatalf("Codex began %d turn(s) after the cancel", n)
	}
}

// Review L10: a lookup with no running conversation server does not start
// one without the conversation's working directory.
func TestLookupDoesNotStartAConversationServer(t *testing.T) {
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/begin":
			_ = json.NewEncoder(w).Encode(fakecodex.Plan{Seq: 1})
		case "/await":
			_ = json.NewEncoder(w).Encode(fakecodex.AwaitResult{Outcome: "answered", Answer: "done"})
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer func() { brain.CloseClientConnections(); brain.Close() }()
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	a := New(Config{
		Server: codex.Config{Bin: exe, Env: []string{envFake + "=1", "CODEX_HOME=" + home, fakecodex.EnvBrainURL + "=" + brain.URL}, Dir: home},
		Poll:   100 * time.Millisecond,
	})
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var thread string
	out, err := a.Run(ctx, engine.TurnRequest{ConvID: 1, Cwd: home, TurnKey: "k-1", Text: "hello"}, engine.TurnHooks{
		ThreadStarted: func(id string) error { thread = id; return nil },
	})
	if err != nil || out.Status != engine.StatusCompleted {
		t.Fatalf("Run: %+v, %v", out, err)
	}
	a.Kill(1) // as after a restart or an unknown outcome
	found, ok, err := a.Lookup(ctx, 1, thread, "k-1")
	if err != nil || !ok || found.Status != engine.StatusCompleted {
		t.Fatalf("Lookup: %+v, %v, %v", found, ok, err)
	}
	if a.pool.Busy(key(1)) {
		t.Fatal("Lookup started the conversation's server without its working directory")
	}
}

// The goal calls of the agent (2026-11-07): Goal loads the thread on the
// conversation's server and reads or sets its goal; Info reports the
// active goal and the model the server knows; StopGoal pauses the goal.
func TestGoalInfoAndStopGoal(t *testing.T) {
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/begin":
			_ = json.NewEncoder(w).Encode(fakecodex.Plan{Seq: 1})
		case "/await":
			_ = json.NewEncoder(w).Encode(fakecodex.AwaitResult{Outcome: "answered", Answer: "done"})
		case "/resume":
			_ = json.NewEncoder(w).Encode(fakecodex.ResumeDecision{})
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer func() { brain.CloseClientConnections(); brain.Close() }()
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	a := New(Config{Server: codex.Config{Bin: exe, Env: []string{envFake + "=1", "CODEX_HOME=" + home, fakecodex.EnvBrainURL + "=" + brain.URL}, Dir: home},
		Poll: 100 * time.Millisecond})
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var thread string
	out, err := a.Run(ctx, engine.TurnRequest{ConvID: 1, Cwd: home, TurnKey: "k-1", Text: "hello"}, engine.TurnHooks{
		ThreadStarted: func(id string) error { thread = id; return nil },
	})
	if err != nil || out.Status != engine.StatusCompleted {
		t.Fatalf("turn: %+v %v", out, err)
	}
	if i := a.Info(1, thread); i.Model != "gpt-5-codex" || i.Goal.Active() || i.SelfTurn {
		t.Fatalf("info: %+v", i)
	}
	if i := a.Info(2, thread); i != (engine.TurnInfo{}) {
		t.Fatalf("info of a conversation without a server: %+v", i)
	}
	if g, err := a.Goal(ctx, 1, thread, home); err != nil || g.Status != "" {
		t.Fatalf("no goal: %+v %v", g, err)
	}
	if g, err := a.ActivateGoal(ctx, 1, thread, home, "Ship it", "", ""); err != nil || g.Status != engine.GoalActive {
		t.Fatalf("set: %+v %v", g, err)
	}
	if i := a.Info(1, thread); !i.Goal.Active() || i.Goal.Objective != "Ship it" {
		t.Fatalf("info with the goal: %+v", i)
	}
	res, err := a.StopGoal(ctx, 1, thread, home, "", false)
	if err != nil || !res.Paused || res.Interrupted || res.Objective != "Ship it" {
		t.Fatalf("stop: %+v %v", res, err)
	}
	if g, err := a.Goal(ctx, 1, thread, home); err != nil || g.Status != engine.GoalPaused {
		t.Fatalf("after stop: %+v %v", g, err)
	}
	if res, err := a.StopGoal(ctx, 1, thread, home, "", false); err != nil || res.Paused {
		t.Fatalf("second stop: %+v %v", res, err)
	}
}

// A chat with no model or effort of its own runs with what `model status`
// shows (engine.TurnSettings): the account default of model/list and its
// default effort, not the model Codex's config.toml would pick, which
// model/list does not mark as its default (field report 2026-11-07: the
// chat showed one model and ran another).
func TestFirstTurnUsesTheModelTheChatShows(t *testing.T) {
	brain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/begin":
			_ = json.NewEncoder(w).Encode(fakecodex.Plan{Seq: 1})
		case "/await":
			_ = json.NewEncoder(w).Encode(fakecodex.AwaitResult{Outcome: "answered", Answer: "done"})
		case "/resume":
			_ = json.NewEncoder(w).Encode(fakecodex.ResumeDecision{})
		default:
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer func() { brain.CloseClientConnections(); brain.Close() }()
	exe, err := helperpath.RawExecutable()
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	config := "model = \"gpt-5-mini\"\nmodel_reasoning_effort = \"high\"\n"
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	a := New(Config{Server: codex.Config{Bin: exe, Env: []string{envFake + "=1", "CODEX_HOME=" + home, fakecodex.EnvBrainURL + "=" + brain.URL}, Dir: home},
		Poll: 100 * time.Millisecond})
	defer a.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	models, err := a.Models(ctx)
	if err != nil {
		t.Fatal(err)
	}
	run := func(conv int64, model, effort string) engine.TurnInfo {
		t.Helper()
		var thread string
		out, err := a.Run(ctx, engine.TurnRequest{ConvID: conv, Cwd: home, Model: model, Effort: effort, TurnKey: "k-" + model + effort, Text: "hello"}, engine.TurnHooks{
			ThreadStarted: func(id string) error { thread = id; return nil },
		})
		if err != nil || out.Status != engine.StatusCompleted {
			t.Fatalf("turn: %+v %v", out, err)
		}
		return a.Info(conv, thread)
	}
	cases := []struct{ model, effort string }{{"", ""}, {"gpt-5-mini", ""}, {"", "high"}}
	for idx, c := range cases {
		wantModel, wantEffort := engine.TurnSettings(models, c.model, c.effort)
		if i := run(int64(idx+1), c.model, c.effort); i.Model != wantModel || i.Effort != wantEffort {
			t.Fatalf("turn with model %q effort %q ran %s/%s, the chat shows %s/%s", c.model, c.effort, i.Model, i.Effort, wantModel, wantEffort)
		}
	}
	if m, e := engine.TurnSettings(models, "", ""); m != "gpt-5-codex" || e != "medium" {
		t.Fatalf("account default = %s/%s", m, e)
	}
}
