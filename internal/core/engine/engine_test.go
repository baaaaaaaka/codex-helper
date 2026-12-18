package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/channel"
	"github.com/baaaaaaaka/codex-helper/internal/channel/channeltest"
	"github.com/baaaaaaaka/codex-helper/internal/core/internal/leakcheck"
	"github.com/baaaaaaaka/codex-helper/internal/core/store"
)

func TestMain(m *testing.M) { leakcheck.Main(m) }

// fakeAgent is a scripted Codex.
type fakeAgent struct {
	recoveryStopped bool
	mu              sync.Mutex
	runs            []TurnRequest
	threads         int
	block           map[string]chan struct{} // text substring -> release
	outcome         func(TurnRequest) (TurnOutcome, error)
	// refuse, when it reports true, refuses turn/start: the outcome is
	// returned before Codex starts (records) the turn.
	refuse func(TurnRequest) (TurnOutcome, bool)
	lookup map[string]TurnOutcome // turn key -> outcome
	irq    map[int64]chan struct{}
	notes  []string // commentary streamed by turns whose text contains "progress" (or is a capacity `continue`)
	// interrupted runs after an interrupt reached a running turn.
	interrupted func()
	// during, when set, runs with the turn's hooks once it started.
	during func(TurnRequest, TurnHooks)
	// lookupGate, when set, holds Lookup (restart reconciliation) until
	// it is closed.
	lookupGate chan struct{}
}

func newAgent() *fakeAgent {
	return &fakeAgent{block: map[string]chan struct{}{}, lookup: map[string]TurnOutcome{}, irq: map[int64]chan struct{}{}}
}

func (a *fakeAgent) Prepare(context.Context) error { return nil }

func (a *fakeAgent) Run(ctx context.Context, req TurnRequest, h TurnHooks) (TurnOutcome, error) {
	a.mu.Lock()
	a.runs = append(a.runs, req)
	n := len(a.runs)
	// Answers and progress name the user's own text, not the envelope.
	req.Text = strings.TrimPrefix(req.Text, userMessageLead+"\n")
	if req.ThreadID == "" {
		a.threads++
		req.ThreadID = fmt.Sprintf("thread-%d", a.threads)
		a.mu.Unlock()
		if err := h.ThreadStarted(req.ThreadID); err != nil {
			return TurnOutcome{NotStarted: true, Status: StatusFailed, Error: err.Error()}, nil
		}
		a.mu.Lock()
	}
	var wait chan struct{}
	for k, ch := range a.block {
		if strings.Contains(req.Text, k) {
			wait = ch
		}
	}
	irq := make(chan struct{})
	a.irq[req.ConvID] = irq
	out, refuse, during := a.outcome, a.refuse, a.during
	a.mu.Unlock()
	if refuse != nil {
		if o, ok := refuse(req); ok {
			return o, nil
		}
	}
	h.Started(fmt.Sprintf("turn-%d", n))
	if during != nil {
		during(req, h)
	}
	if wait != nil {
		select {
		case <-wait:
		case <-irq:
			return TurnOutcome{CodexTurnID: fmt.Sprintf("turn-%d", n), Status: StatusInterrupted}, nil
		case <-ctx.Done():
			return TurnOutcome{}, ctx.Err()
		}
	}
	if strings.Contains(req.Text, "compaction") && h.Compacted != nil {
		h.Compacted()
	}
	if (strings.Contains(req.Text, "progress") || (req.Text == continueText || strings.HasPrefix(req.Text, recoveryPromptPrefix))) && h.Progress != nil {
		a.mu.Lock()
		notes := append([]string(nil), a.notes...)
		a.mu.Unlock()
		for _, t := range notes {
			h.Progress(t + " (" + strings.SplitN(req.Text, "\n", 2)[0] + ")")
		}
	}
	if out != nil {
		return out(req)
	}
	return TurnOutcome{CodexTurnID: fmt.Sprintf("turn-%d", n), Status: StatusCompleted, Final: "ANSWER to " + req.Text}, nil
}

func (a *fakeAgent) Lookup(ctx context.Context, _ int64, _, key string) (TurnOutcome, bool, error) {
	a.mu.Lock()
	gate := a.lookupGate
	a.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return TurnOutcome{}, false, ctx.Err()
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	o, ok := a.lookup[key]
	return o, ok, nil
}

func (a *fakeAgent) Interrupt(_ context.Context, conv int64) error {
	a.mu.Lock()
	ch, hook := a.irq[conv], a.interrupted
	if ch != nil {
		close(ch)
		delete(a.irq, conv)
	}
	a.mu.Unlock()
	if ch != nil && hook != nil {
		hook()
	}
	return nil
}

func (a *fakeAgent) Kill(int64) {}
func (a *fakeAgent) Fork(context.Context, int64, string, string, string) (Forked, error) {
	return Forked{}, errors.New("no fork")
}
func (a *fakeAgent) Models(context.Context) ([]Model, error) { return nil, nil }
func (a *fakeAgent) Maintain()                               {}
func (a *fakeAgent) Close()                                  {}

func (a *fakeAgent) calls(sub string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, r := range a.runs {
		if strings.Contains(r.Text, sub) {
			n++
		}
	}
	return n
}

// texts is the prompt of every run, in order.
func (a *fakeAgent) texts() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]string, len(a.runs))
	for i, r := range a.runs {
		out[i] = r.Text
	}
	return out
}

type rig struct {
	t      *testing.T
	ch     *channeltest.Fake
	ag     *fakeAgent
	st     *store.Store
	path   string
	cancel context.CancelFunc
	done   chan error
	e      *Engine // the running engine (start)
	log    *strings.Builder
	logMu  *sync.Mutex
	tweak  func(*Config)
	// shared opens the store in the local-disk mode, where a second Store
	// on the same file works. Only tests that need another writer set it;
	// the rest run in the network-filesystem mode (one connection), so a
	// store read inside a transaction hangs here as it would on NFS.
	shared bool
}

type lockedWriter struct {
	mu *sync.Mutex
	b  *strings.Builder
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func newRig(t *testing.T, tweak ...func(*Config)) *rig {
	return newRigWith(t, false, tweak...)
}

// newSharedRig is newRig for a test that opens a second Store on the file.
func newSharedRig(t *testing.T, tweak ...func(*Config)) *rig {
	return newRigWith(t, true, tweak...)
}

func newRigWith(t *testing.T, shared bool, tweak ...func(*Config)) *rig {
	r := &rig{shared: shared, t: t, ch: channeltest.New(), ag: newAgent(), path: filepath.Join(t.TempDir(), "core.db"), log: &strings.Builder{}, logMu: &sync.Mutex{}}
	r.tweak = func(c *Config) {
		for _, f := range tweak {
			f(c)
		}
	}
	t.Cleanup(func() {
		var chats []string
		if t.Failed() && r.st != nil {
			if convs, err := r.st.Conversations(); err == nil {
				for _, c := range convs {
					chats = append(chats, c.Label+"="+c.ExtChatID)
					_ = r.st.Update(func(tx *store.Tx) error {
						rows, _ := tx.PendingOutbox(c.ID)
						for _, o := range rows {
							t.Logf("pending outbox conv=%d id=%d key=%s kind=%s state=%s next=%d", c.ID, o.ID, o.DeliveryKey, o.Kind, o.State, o.NextAttemptAt)
						}
						return nil
					})
				}
			}
		}
		r.stop()
		if t.Failed() {
			for _, lc := range chats {
				label, chat, _ := strings.Cut(lc, "=")
				for _, m := range r.ch.Messages(chat) {
					t.Logf("[%s] marker=%v own=%v %q", label, m.Marker != "", m.ByOwner, m.Text)
				}
			}
			r.ag.mu.Lock()
			for _, run := range r.ag.runs {
				t.Logf("run conv=%d thread=%q text=%.60q", run.ConvID, run.ThreadID, run.Text)
			}
			r.ag.mu.Unlock()
			r.logMu.Lock()
			t.Logf("engine log:\n%s", r.log.String())
			r.logMu.Unlock()
		}
	})
	r.start()
	return r
}

// parallelRigs records the tests that already called t.Parallel through
// parallelRig (a test may start its rig more than once).
var parallelRigs sync.Map // *testing.T -> struct{}

// parallelRig runs the test in parallel with the other rig tests. Each rig
// owns its store file, fake channel, fake agent and engine, so rig tests
// share nothing but the process; most of their time is spent waiting on the
// per-chat send pace (Timing.ChatRate), not on the CPU. It is called before
// the first engine of the test starts.
func parallelRig(t *testing.T) {
	t.Helper()
	if _, dup := parallelRigs.LoadOrStore(t, struct{}{}); !dup {
		t.Parallel()
	}
}

func (r *rig) start() {
	parallelRig(r.t)
	st, err := store.OpenWith(r.path, store.Options{Exclusive: !r.shared})
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := st.Acquire(store.Ident{Host: "h", PID: 1, BootID: "b"}); err != nil {
		r.t.Fatal(err)
	}
	r.st = st
	cfg := Config{Store: st, Channel: r.ch, Agent: r.ag, Timing: FastTiming(20 * time.Millisecond),
		Machine: "m", Log: lockedWriter{r.logMu, r.log}}
	r.tweak(&cfg)
	e, err := New(cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done, r.e = cancel, make(chan error, 1), e
	go func() { r.done <- e.Run(ctx) }()
}

func (r *rig) stop() {
	if r.cancel == nil {
		return
	}
	r.cancel()
	<-r.done
	r.st.Release()
	r.st.Close()
	r.cancel = nil
}

func (r *rig) wait(what string, cond func() bool) {
	r.t.Helper()
	r.waitFor(what, 10*time.Second, cond)
}

// waitFor is wait with a deadline of d; on timeout it also logs the
// engine's log.
func (r *rig) waitFor(what string, d time.Duration, cond func() bool) {
	r.t.Helper()
	start := time.Now()
	deadline := start.Add(d)
	var dumps []string
	nextDump := start.Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		if now := time.Now(); now.After(nextDump) && len(dumps) < 3 {
			var buf bytes.Buffer
			_ = pprof.Lookup("goroutine").WriteTo(&buf, 2)
			dumps = append(dumps, now.Format("15:04:05.000")+"\n"+buf.String())
			nextDump = now.Add(2 * time.Second)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, d := range dumps {
		r.t.Logf("goroutines during wait at %s", d)
	}
	r.logMu.Lock()
	r.t.Logf("engine log:\n%s", r.log.String())
	r.logMu.Unlock()
	r.t.Fatalf("timed out waiting for %s", what)
}

// chatOf returns the chat id of the conversation with label.
func (r *rig) chatOf(label string) string {
	convs, err := r.st.Conversations()
	if err != nil {
		r.t.Fatal(err)
	}
	for _, c := range convs {
		if c.Label == label {
			return c.ExtChatID
		}
	}
	return ""
}

// own returns the helper's messages in chat containing sub.
func (r *rig) own(chat, sub string) []channel.InboundMsg {
	var out []channel.InboundMsg
	for _, m := range r.ch.Messages(chat) {
		if m.Marker != "" && strings.Contains(m.Text, sub) {
			out = append(out, m)
		}
	}
	return out
}

func (r *rig) control() string {
	var id string
	r.wait("control chat", func() bool {
		id = r.chatOf("control")
		return id != "" && len(r.own(id, "control chat is ready")) == 1
	})
	return id
}

func (r *rig) newWork(dir string) string {
	ctl := r.control()
	n := len(r.own(ctl, "Work chat created"))
	r.ch.PostUser(ctl, "new "+dir)
	r.wait("work chat", func() bool { return len(r.own(ctl, "Work chat created")) > n })
	convs, _ := r.st.Conversations()
	work := convs[len(convs)-1].ExtChatID
	r.wait("work chat ready", func() bool { return len(r.own(work, "Work chat is ready")) == 1 })
	return work
}

func TestPromptIsAckedAnsweredOnceAndControlMentioned(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "hello one")
	r.ch.PostUser(work, "hello two")
	r.wait("answers", func() bool {
		return len(r.own(work, "ANSWER to hello one")) == 1 && len(r.own(work, "ANSWER to hello two")) == 1
	})
	time.Sleep(200 * time.Millisecond)
	// One ACK each: "Request accepted", or the queued ACK when the second
	// prompt is admitted while the first still runs.
	accepted := len(r.own(work, "Request accepted"))
	if n := accepted + len(r.own(work, "**Queued.**")); n != 2 || accepted < 1 {
		t.Fatalf("%d acks (%d accepted)", n, accepted)
	}
	// The ACK reads as v0.1.20's (fidelity run).
	if n := len(r.own(work, "⏳ Codex is working. Request accepted.")); n != accepted {
		t.Fatalf("%d of %d acks with the v0.1.20 text", n, accepted)
	}
	if r.ag.calls("hello one") != 1 || r.ag.calls("hello two") != 1 {
		t.Fatalf("calls %+v", r.ag.runs)
	}
	// Order: answer one before answer two; same thread for both.
	msgs := r.ch.Messages(work)
	i1, i2 := -1, -1
	for i, m := range msgs {
		if strings.Contains(m.Text, "ANSWER to hello one") {
			i1 = i
		}
		if strings.Contains(m.Text, "ANSWER to hello two") {
			i2 = i
		}
	}
	if i1 < 0 || i2 < i1 {
		t.Fatalf("order %d %d", i1, i2)
	}
	if r.ag.runs[1].ThreadID != "thread-1" {
		t.Fatalf("second turn on %q", r.ag.runs[1].ThreadID)
	}
	// Exactly one owner notification per final: a control-chat mention
	// each (owner ruling 2026-11-05, Q3).
	ctl := r.chatOf("control")
	covered := func() int { return len(r.own(ctl, "Codex finished")) }
	r.wait("mentions", func() bool { return covered() >= 2 })
	time.Sleep(500 * time.Millisecond)
	if n := covered(); n != 2 {
		t.Fatalf("mentions cover %d finals, want 2", n)
	}
	for _, m := range r.own(ctl, "Codex finished") {
		if !m.MentionsOwner {
			t.Fatalf("notification without mention: %q", m.Text)
		}
	}
	for _, m := range r.own(work, "ANSWER") {
		if m.MentionsOwner {
			t.Fatal("final carries the mention")
		}
	}
}

func TestDuplicatePromptIgnoredAndRetry(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "same thing")
	r.wait("answer", func() bool { return len(r.own(work, "ANSWER to same thing")) == 1 })
	r.ch.PostUser(work, "same  THING")
	r.wait("duplicate notice", func() bool { return len(r.own(work, "Duplicate request ignored")) == 1 })
	if r.ag.calls("same") != 1 {
		t.Fatal("duplicate ran")
	}
	r.ch.PostUser(work, "helper retry")
	r.wait("retry", func() bool { return r.ag.calls("same") == 2 })
}

// Duplicate guard edges as in v0.1.20: a repeat of a prompt whose turn
// failed runs again, and the same caption with an attachment is never a
// duplicate.
func TestDuplicateGuardSkipsFailedAndAttachments(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	var failed atomic.Bool
	r.ag.mu.Lock()
	r.ag.outcome = func(req TurnRequest) (TurnOutcome, error) {
		if strings.Contains(req.Text, "flaky") && failed.CompareAndSwap(false, true) {
			return TurnOutcome{CodexTurnID: "t-fail", Status: StatusFailed, Error: "boom"}, nil
		}
		return TurnOutcome{CodexTurnID: "t-ok", Status: StatusCompleted, Final: "ANSWER to " + req.Text}, nil
	}
	r.ag.mu.Unlock()
	r.ch.PostUser(work, "flaky job")
	r.wait("failure notice", func() bool { return len(r.own(work, "boom")) == 1 })
	r.ch.PostUser(work, "flaky job")
	r.wait("rerun", func() bool { return len(r.own(work, "ANSWER to flaky job")) == 1 })

	img := channel.FileRef{Kind: channel.FileImage, Name: "a.png", Ref: "img-1"}
	r.ch.PostUser(work, "look at this", img)
	r.wait("first image", func() bool { return r.ag.calls("look at this") == 1 })
	img.Ref, img.Name = "img-2", "b.png"
	r.ch.PostUser(work, "look at this", img)
	r.wait("second image", func() bool { return r.ag.calls("look at this") == 2 })
	if n := len(r.own(work, "Duplicate request ignored")); n != 0 {
		t.Fatalf("%d duplicate notices", n)
	}
}

// The control chat wakes a parked session with `r`, `resume`, `wake` or
// `unpark` (v0.1.20 aliases), by id or bare number.
func TestWakeAliases(t *testing.T) {
	r := newRig(t)
	ctl := r.control()
	workIDs := make([]string, 0, 2)
	for i := 0; i < 2; i++ {
		workIDs = append(workIDs, r.newWork(t.TempDir()))
	}
	for _, c := range []struct{ park, wake, label string }{
		{"park s001", "unpark s001", "s001"},
		{"park 2", "r 2", "s002"},
		{"park s002", "resume s002", "s002"},
		{"park s001", "wake 1", "s001"},
	} {
		n := len(r.own(ctl, "Resumed "+c.label))
		r.ch.PostUser(ctl, c.park)
		r.wait(c.park, func() bool {
			return len(r.own(ctl, "Parked "+c.label)) > 0 || len(r.own(ctl, c.label+" is parked")) > 0
		})
		r.ch.PostUser(ctl, c.wake)
		r.wait(c.wake, func() bool { return len(r.own(ctl, "Resumed "+c.label)) == n+1 })
		chatID := workIDs[0]
		if c.label == "s002" {
			chatID = workIDs[1]
		}
		info, ok := r.ch.Chat(chatID)
		if !ok || !strings.Contains(r.own(ctl, "Resumed "+c.label)[n].Text, "Open Work chat: "+info.URL) {
			t.Errorf("wake %q did not include the work chat URL %q", c.wake, info.URL)
		}
	}
}

func TestCancelRunningTurn(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	release := make(chan struct{})
	r.ag.mu.Lock()
	r.ag.block["slow"] = release
	r.ag.mu.Unlock()
	defer close(release)
	r.ch.PostUser(work, "slow job")
	r.wait("running", func() bool { return r.ag.calls("slow") == 1 })
	r.ch.PostUser(work, "helper cancel last")
	r.wait("cancelled", func() bool { return len(r.own(work, "Codex request canceled.")) == 1 })
	r.ch.PostUser(work, "next one")
	r.wait("next", func() bool { return len(r.own(work, "ANSWER to next one")) == 1 })
	if len(r.own(work, "ANSWER to slow")) != 0 {
		t.Fatal("late answer")
	}
}

// R-20-33: the cancel command's reply precedes the turn's "Codex
// request canceled." even when the interrupt ends the turn at once: the agent
// here returns from Interrupt only after the turn's notice is committed.
func TestCancelReplyPrecedesTheCancelledNotice(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	release := make(chan struct{})
	defer close(release)
	r.ag.mu.Lock()
	r.ag.block["slow"] = release
	r.ag.interrupted = func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			n := 0
			_ = r.st.View(func(q store.Querier) error {
				return q.QueryRowContext(context.Background(),
					`SELECT count(*) FROM outbox WHERE delivery_key LIKE 'turn:%:cancelled:%'`).Scan(&n)
			})
			if n > 0 {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	r.ag.mu.Unlock()
	r.ch.PostUser(work, "slow job")
	r.wait("running", func() bool { return r.ag.calls("slow") == 1 })
	r.ch.PostUser(work, "helper cancel last")
	r.wait("reply and notice", func() bool {
		return len(r.own(work, "cancel requested for running turn")) == 1 && len(r.own(work, "Codex request canceled.")) == 1
	})
	reply, notice := -1, -1
	for i, m := range r.ch.Messages(work) {
		switch {
		case m.Marker == "":
		case strings.Contains(m.Text, "cancel requested for running turn"):
			reply = i
		case strings.Contains(m.Text, "Codex request canceled."):
			notice = i
		}
	}
	if reply > notice {
		t.Fatalf("\"Codex request canceled.\" (message %d) was posted before the cancel reply (message %d)", notice, reply)
	}
}

func TestRestartReconcilesInterruptedTurnWithOneNotice(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	release := make(chan struct{})
	r.ag.mu.Lock()
	r.ag.block["long"] = release
	r.ag.mu.Unlock()
	r.ch.PostUser(work, "long job")
	r.wait("running", func() bool { return r.ag.calls("long") == 1 })
	var key string
	r.wait("turn running in store", func() bool {
		turns, _ := r.st.OpenTurns()
		if len(turns) == 1 && turns[0].State == store.TurnRunning {
			key = turns[0].TurnKey
			return true
		}
		return false
	})
	if !strings.HasPrefix(key, "cxp-") {
		t.Fatalf("turn key %q", key)
	}
	r.stop()
	close(release)
	r.ag.mu.Lock()
	r.ag.lookup[key] = TurnOutcome{Status: StatusInterrupted}
	r.ag.mu.Unlock()
	r.start()
	r.wait("interruption notice", func() bool {
		return len(r.own(work, "Codex request interrupted before the helper could confirm a final answer")) == 1
	})
	r.ch.PostUser(work, "after restart")
	r.wait("next answer", func() bool { return len(r.own(work, "ANSWER to after restart")) == 1 })
	time.Sleep(200 * time.Millisecond)
	if n := len(r.own(work, "interrupted")); n != 1 {
		t.Fatalf("%d notices", n)
	}
	if r.ag.calls("long") != 1 {
		t.Fatal("interrupted turn re-run")
	}
	last := r.ag.runs[len(r.ag.runs)-1]
	if last.ThreadID != "thread-1" {
		t.Fatalf("thread after restart %q", last.ThreadID)
	}
}

func TestBreakerHoldsPromptsAndUnpauseDoesNotRunThem(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	// Marker-less copies of our own messages (a bridge or another tool
	// echoing them) count toward the breaker.
	r.ch.PostUser(work, "first prompt")
	r.wait("answer", func() bool { return len(r.own(work, "ANSWER to first prompt")) == 1 })
	// Send publishes to the fake chat before its receipt is committed. Echo
	// only confirmed sends: unconfirmed copies are correctly treated as self.
	conv := r.e.findLabel("s001").id
	r.wait("helper sends committed", func() bool {
		pending := 0
		err := r.st.Read(func(tx *store.Tx) error {
			rows, err := tx.PendingOutbox(conv)
			pending = len(rows)
			return err
		})
		return err == nil && pending == 0
	})
	var ours []string
	for _, m := range r.ch.Messages(work) {
		if m.Marker != "" {
			ours = append(ours, m.Text)
		}
	}
	for _, text := range ours[len(ours)-3:] {
		r.ch.PostUser(work, text)
	}
	r.wait("pause notice", func() bool { return len(r.own(work, "Paused auto-start")) == 1 })
	r.ch.PostUser(work, "held prompt")
	r.wait("held ack", func() bool { return len(r.own(work, "Request held")) == 1 })
	r.ch.PostUser(work, "helper unpause")
	r.wait("unpaused", func() bool { return len(r.own(work, "Resumed:")) == 1 })
	r.ch.PostUser(work, "fresh prompt")
	r.wait("fresh answer", func() bool { return len(r.own(work, "ANSWER to fresh prompt")) == 1 })
	if r.ag.calls("held prompt") != 0 {
		t.Fatal("held prompt ran after unpause")
	}
	if n := len(r.own(work, "Paused auto-start")); n != 1 {
		t.Fatalf("%d pause notices", n)
	}
}

func TestUnknownSendResolvedByReadBack(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	var once sync.Once
	r.ch.SendFault = func(chat string, p channel.Part) (bool, error) {
		if strings.Contains(p.Body, "ANSWER") {
			fail := false
			once.Do(func() { fail = true })
			if fail {
				return true, &channel.Ambiguous{Err: errors.New("response lost")}
			}
		}
		return false, nil
	}
	r.ch.PostUser(work, "lost reply")
	r.wait("answer", func() bool { return len(r.own(work, "ANSWER to lost reply")) == 1 })
	r.wait("resolved", func() bool {
		rows, _ := r.st.UnknownOutbox()
		return len(rows) == 0
	})
	r.ch.PostUser(work, "second")
	r.wait("second answer", func() bool { return len(r.own(work, "ANSWER to second")) == 1 })
	if n := len(r.own(work, "ANSWER to lost reply")); n != 1 {
		t.Fatalf("%d copies", n)
	}
}

// absentSends makes the first n sends whose body contains sub ambiguous
// without storing them (the channel never got the message), and records the
// time of every such send attempt.
func absentSends(r *rig, sub string, n int) func() []time.Time {
	var mu sync.Mutex
	var at []time.Time
	r.ch.SendFault = func(chat string, p channel.Part) (bool, error) {
		if !strings.Contains(p.Body, sub) {
			return false, nil
		}
		mu.Lock()
		defer mu.Unlock()
		at = append(at, time.Now())
		if len(at) <= n {
			return false, &channel.Ambiguous{Err: errors.New("connection reset")}
		}
		return false, nil
	}
	return func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return append([]time.Time(nil), at...)
	}
}

func quickResolve(c *Config) {
	c.Timing.ResolveDelay = 100 * time.Millisecond
	c.Timing.ResolveAbsent = time.Second
}

func TestAbsentAckIsNotResent(t *testing.T) {
	r := newRig(t, quickResolve)
	work := r.newWork(t.TempDir())
	attempts := absentSends(r, "Request accepted", 1)
	r.ch.PostUser(work, "acked")
	r.wait("answer", func() bool { return len(r.own(work, "ANSWER to acked")) == 1 })
	r.wait("ack settled", func() bool {
		rows, _ := r.st.UnknownOutbox()
		return len(rows) == 0
	})
	r.ch.PostUser(work, "next")
	r.wait("next answer", func() bool { return len(r.own(work, "ANSWER to next")) == 1 })
	// The second prompt's ack is the second "Request accepted" send.
	if n := len(attempts()); n != 2 {
		t.Fatalf("%d ack sends, want 2 (the lost ack is not resent)", n)
	}
	if n := len(r.own(work, "could not be confirmed")); n != 0 {
		t.Fatalf("%d notices for a lost ack", n)
	}
}

func TestUserErrorHidesInternalIDs(t *testing.T) {
	in := "thread 019e2e00-1234-7abc-8def-0123456789ab already has an active writer at /home/u/.codex/sessions/2026/x.jsonl in 19:meeting_abc@thread.v2"
	got := userError(in)
	for _, bad := range []string{"019e2e00", ".codex", "19:meeting"} {
		if strings.Contains(got, bad) {
			t.Fatalf("%q leaks %q", got, bad)
		}
	}
	if !strings.Contains(got, "active writer") {
		t.Fatalf("%q lost the message", got)
	}
}

func TestRegistryInboxCreatedOnceSilentAndNeverRuns(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Registry = true })
	r.control()
	var inbox string
	r.wait("inbox chat", func() bool { inbox = r.chatOf("inbox"); return inbox != "" })
	if info, _ := r.ch.Chat(inbox); info.Title != "CXP Machine Inbox m" {
		t.Fatalf("inbox title %q", info.Title)
	}
	r.ch.PostUser(inbox, "please run this")
	time.Sleep(1500 * time.Millisecond) // > one safety read in fast timing
	if n := len(r.ch.Messages(inbox)); n != 1 {
		t.Fatalf("inbox has %d messages, want only the user's", n)
	}
	if r.ag.calls("please run this") != 0 {
		t.Fatal("an inbox message started a turn")
	}
	if len(r.own(r.control(), "inbox")) != 0 {
		t.Fatal("the inbox was announced in the control chat")
	}
	r.stop()
	r.start()
	r.control()
	time.Sleep(200 * time.Millisecond)
	n := 0
	convs, _ := r.st.Conversations()
	for _, c := range convs {
		if c.Label == "inbox" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d inbox conversations after restart", n)
	}
}

// fakeASR transcribes after release; fail makes it return an error.
type fakeASR struct {
	release chan struct{}
	fail    bool
	mu      sync.Mutex
	paths   []string
}

func (a *fakeASR) Transcribe(ctx context.Context, path string) (string, error) {
	a.mu.Lock()
	a.paths = append(a.paths, path)
	a.mu.Unlock()
	select {
	case <-a.release:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	if a.fail {
		return "", errors.New("asr: model crashed at /secret/path")
	}
	return "  hello from voice  ", nil
}

func TestVoiceTurnWaitsForTranscript(t *testing.T) {
	asr := &fakeASR{release: make(chan struct{})}
	files := t.TempDir()
	r := newRig(t, func(c *Config) { c.Transcriber = asr; c.FilesDir = files })
	work := r.newWork(t.TempDir())
	ref := r.ch.AddFile("voice.ogg", []byte("OggS..."))
	ref.Kind = channel.FileVoice
	r.ch.PostUser(work, "", ref)
	r.wait("transcription started", func() bool { asr.mu.Lock(); defer asr.mu.Unlock(); return len(asr.paths) == 1 })
	time.Sleep(300 * time.Millisecond)
	r.ag.mu.Lock()
	n := len(r.ag.runs)
	r.ag.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d turns started before the transcript was ready", n)
	}
	close(asr.release)
	r.wait("voice answered", func() bool {
		return r.ag.calls(asrLead+"\nVoice/video clip: voice.ogg ("+asrAttrs+")\nhello from voice") == 1
	})
	r.wait("voice answer posted", func() bool { return len(r.own(work, "ANSWER to Automatic local ASR transcript")) == 1 })
}

func TestVoiceTranscriptionFailureStillRunsWithoutLeaks(t *testing.T) {
	asr := &fakeASR{release: make(chan struct{}), fail: true}
	close(asr.release)
	r := newRig(t, func(c *Config) { c.Transcriber = asr; c.FilesDir = t.TempDir() })
	work := r.newWork(t.TempDir())
	ref := r.ch.AddFile("voice.ogg", []byte("OggS..."))
	ref.Kind = channel.FileVoice
	r.ch.PostUser(work, "see voice", ref)
	r.wait("turn ran", func() bool { return r.ag.calls("could not be transcribed") == 1 })
	r.ag.mu.Lock()
	text := r.ag.runs[len(r.ag.runs)-1].Text
	r.ag.mu.Unlock()
	if strings.Contains(text, "/secret/path") || !strings.HasPrefix(text, "User message:\nsee voice") {
		t.Fatalf("turn text %q", text)
	}
}

// A message that is only a voice clip whose transcription failed is
// answered with the reason and does not start a Codex turn (v0.1.20); the
// next prompt in the chat still runs.
func TestVoiceOnlyTranscriptionFailureIsAnsweredWithoutTurn(t *testing.T) {
	asr := &fakeASR{release: make(chan struct{}), fail: true}
	close(asr.release)
	r := newRig(t, func(c *Config) { c.Transcriber = asr; c.FilesDir = t.TempDir() })
	work := r.newWork(t.TempDir())
	ref := r.ch.AddFile("voice.ogg", []byte("OggS..."))
	ref.Kind = channel.FileVoice
	r.ch.PostUser(work, "", ref)
	r.wait("reason posted", func() bool { return len(r.own(work, "The voice message was not sent to Codex")) == 1 })
	for _, m := range r.own(work, "The voice message was not sent to Codex") {
		if strings.Contains(m.Text, "/secret/path") {
			t.Fatalf("reason leaks a path: %q", m.Text)
		}
	}
	r.ch.PostUser(work, "typed instead")
	r.wait("next prompt", func() bool { return len(r.own(work, "ANSWER to typed instead")) == 1 })
	r.ag.mu.Lock()
	n := len(r.ag.runs)
	r.ag.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d turns, want only the typed prompt", n)
	}
}

// With a short account read budget the control chat (polled every tick in
// fast timing) must not starve a work chat: due reads go most overdue first.
func TestReadBudgetSharedFairlyWithControlChat(t *testing.T) {
	r := newRig(t, func(c *Config) { c.ReadRate = 1 })
	work := r.newWork(t.TempDir())
	start := time.Now()
	for i := 0; i < 3; i++ {
		r.ch.PostUser(work, fmt.Sprintf("fair %d", i))
		r.wait("fair answer", func() bool { return len(r.own(work, fmt.Sprintf("ANSWER to fair %d", i))) == 1 })
	}
	if d := time.Since(start); d > 15*time.Second {
		t.Fatalf("three prompts took %s at 1 read/s", d)
	}
}

// laterASR is not ready for the first calls (setup), then transcribes.
type laterASR struct {
	mu    sync.Mutex
	calls int
	ready int
}

func (a *laterASR) Transcribe(ctx context.Context, path string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.calls <= a.ready {
		return "", fmt.Errorf("setup running: %w", ErrTranscribeLater)
	}
	return "voice after setup", nil
}

func TestVoiceWaitsForRecognizerSetupWithOneNotice(t *testing.T) {
	asr := &laterASR{ready: 2}
	r := newRig(t, func(c *Config) {
		c.Transcriber = asr
		c.FilesDir = t.TempDir()
		c.Timing.Maintenance = 300 * time.Millisecond // asr retry cadence
	})
	work := r.newWork(t.TempDir())
	ref := r.ch.AddFile("voice.ogg", []byte("OggS..."))
	ref.Kind = channel.FileVoice
	r.ch.PostUser(work, "", ref)
	r.wait("voice answered after setup", func() bool { return r.ag.calls("voice after setup") == 1 })
	if n := len(r.own(work, "Voice recognition is being set up")); n != 1 {
		t.Fatalf("%d setup notices, want 1", n)
	}
	r.ag.mu.Lock()
	n := len(r.ag.runs)
	r.ag.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d turns, want 1", n)
	}
}

func TestProgressPostedInOrderBeforeFinal(t *testing.T) {
	r := newRig(t)
	r.ag.mu.Lock()
	r.ag.notes = []string{"step A", "step B", "step C"}
	r.ag.mu.Unlock()
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "progress live")
	r.wait("final", func() bool { return len(r.own(work, "ANSWER to progress live")) == 1 })
	var order []string
	for _, m := range r.ch.Messages(work) {
		for _, k := range []string{"step A", "step B", "step C", "ANSWER to progress live"} {
			if m.Marker != "" && strings.Contains(m.Text, k) {
				order = append(order, k)
			}
		}
	}
	if strings.Join(order, ",") != "step A,step B,step C,ANSWER to progress live" {
		t.Fatalf("order %q", order)
	}
}

func TestProgressCoalescedWhenTurnsWaitBehind(t *testing.T) {
	r := newRig(t)
	r.ag.mu.Lock()
	r.ag.notes = []string{"step A", "step B", "step C"}
	r.ag.mu.Unlock()
	release := make(chan struct{})
	r.ag.block["progress first"] = release
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "progress first")
	r.ch.PostUser(work, "second request")
	r.wait("both admitted", func() bool { // the second one gets the queued ACK
		return len(r.own(work, "Request accepted")) == 1 && len(r.own(work, "**Queued.**")) == 1
	})
	// The fake streams the first turn's commentary after the release, while
	// the second request waits behind it.
	close(release)
	r.wait("both answered", func() bool {
		return len(r.own(work, "ANSWER to progress first")) == 1 && len(r.own(work, "ANSWER to second request")) == 1
	})
	for _, text := range []string{"step A", "step B", "step C"} {
		if n := len(r.own(work, text+" (progress first)")); n != 1 {
			t.Fatalf("%q occurs %d times", text, n)
		}
	}
}

// Review H3: a backlog too large to read in order is skipped once with one
// notice that says what was skipped; the chat is not left deaf and the
// too-large walk is not repeated.
func TestTooLargeBacklogSkippedWithOneNotice(t *testing.T) {
	var paused atomic.Value
	paused.Store("")
	r := newRig(t, func(c *Config) {
		f := c.Channel.(*channeltest.Fake)
		f.MaxWindow = 6
		f.ReceiveFault = func(stream string) error {
			if stream == paused.Load().(string) {
				return errors.New("test: reads paused")
			}
			return nil
		}
	})
	work := r.newWork(t.TempDir())
	paused.Store(work)
	for i := 0; i < 10; i++ {
		r.ch.PostUser(work, fmt.Sprintf("burst %d", i))
	}
	paused.Store("")
	r.wait("skip notice", func() bool { return len(r.own(work, "Too many new messages")) == 1 })
	r.ch.PostUser(work, "later prompt")
	r.wait("later prompt answered", func() bool { return len(r.own(work, "ANSWER to later prompt")) == 1 })
	notes := r.own(work, "Too many new messages")
	if len(notes) != 1 {
		t.Fatalf("%d skip notices, want 1", len(notes))
	}
	// The fake's receive window includes helper messages as well as the burst.
	// Startup messages can arrive before or during the pause, so its count is
	// not necessarily exactly 10 or 11.
	txt := notes[0].Text
	count := 0
	countStart := strings.Index(txt, "at least ")
	countValid := false
	if countStart >= 0 {
		n, err := fmt.Sscanf(txt[countStart:], "at least %d messages", &count)
		countValid = n == 1 && err == nil && count >= 10
	}
	if !countValid || !strings.Contains(txt, "UTC") || !strings.Contains(txt, "Scroll up") {
		t.Errorf("notice does not say what was skipped and how to see it: %q", txt)
	}
	if n := r.ag.calls("burst"); n != 0 {
		t.Errorf("%d skipped messages were run", n)
	}
	r.logMu.Lock()
	walks := strings.Count(r.log.String(), "receive window larger")
	r.logMu.Unlock()
	if walks != 1 {
		t.Errorf("too-large window read %d times, want 1", walks)
	}
}

// Review H4: twelve chats with an outbox backlog share the write budget
// round robin; a backlog in low-id chats does not starve the others.
func TestSenderServesChatsRoundRobin(t *testing.T) {
	r := &rig{t: t, ch: channeltest.New(), ag: newAgent(), path: filepath.Join(t.TempDir(), "core.db"), log: &strings.Builder{}, logMu: &sync.Mutex{}}
	r.tweak = func(*Config) {}
	t.Cleanup(r.stop)
	ctx := context.Background()
	ctl, _ := r.ch.CreateChat(ctx, "control", "c")
	var chats []string
	for i := 0; i < 12; i++ {
		ci, _ := r.ch.CreateChat(ctx, "w", fmt.Sprintf("k%02d", i))
		chats = append(chats, ci.ID)
	}
	st, err := store.Open(r.path)
	if err != nil {
		t.Fatal(err)
	}
	err = st.Import(func(im *store.Importer) error {
		if _, err := im.Conversation(store.Conversation{Label: "control", Kind: store.KindControl, Channel: "teams", ExtChatID: ctl.ID, State: store.ConvActive}); err != nil {
			return err
		}
		for i, chat := range chats {
			id, err := im.Conversation(store.Conversation{Label: fmt.Sprintf("s%03d", i+1), Kind: store.KindWork, Channel: "teams", ExtChatID: chat, State: store.ConvActive})
			if err != nil {
				return err
			}
			if err := im.Stream(store.Stream{Key: store.ChatStreamKey("teams", chat), ConvID: id, Cursor: "0", Seeded: true}); err != nil {
				return err
			}
			for k := 0; k < 40; k++ {
				key := fmt.Sprintf("rr:%s:%02d", chat, k)
				if _, _, err := im.Outbox(store.Outbox{ConvID: id, DeliveryKey: key, Seq: int64(k + 1), Kind: store.OutNotice, Body: "backlog " + key, State: store.OutQueued, CreatedAt: im.Now()}, nil); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	r.start()
	counts := func() (got []int, sum int) {
		for _, c := range chats {
			n := len(r.own(c, "backlog"))
			got, sum = append(got, n), sum+n
		}
		return got, sum
	}
	r.wait("30 backlog posts", func() bool { _, sum := counts(); return sum >= 30 })
	got, _ := counts()
	lo, hi := got[0], got[0]
	for _, n := range got {
		lo, hi = min(lo, n), max(hi, n)
	}
	if lo < 2 || hi-lo > 2 {
		t.Fatalf("posts per chat after 30 sends: %v, want an even spread (each >= 2, spread <= 2)", got)
	}
}

// slowModels blocks Models until released (a Codex slow to start).
type slowModels struct {
	*fakeAgent
	release chan struct{}
}

func (a slowModels) Models(ctx context.Context) ([]Model, error) {
	select {
	case <-a.release:
	case <-ctx.Done():
	}
	return nil, errors.New("test: no models")
}

// Review M2: a slow command does not delay `helper cancel` in the same chat
// nor prompts and commands elsewhere.
func TestSlowCommandDoesNotBlockCancelOrOtherChats(t *testing.T) {
	release := make(chan struct{})
	r := newRig(t, func(c *Config) { c.Agent = slowModels{c.Agent.(*fakeAgent), release} })
	defer close(release)
	work := r.newWork(t.TempDir())
	ctl := r.control()
	r.ch.PostUser(work, "helper model list")
	time.Sleep(200 * time.Millisecond)
	r.ch.PostUser(work, "helper cancel")
	r.wait("cancel reply while model is stuck", func() bool { return len(r.own(work, "Nothing to cancel")) == 1 })
	r.ch.PostUser(ctl, "status")
	r.wait("control status while model is stuck", func() bool { return len(r.own(ctl, "Active Work chats")) == 1 })
	r.ch.PostUser(work, "prompt during model")
	r.wait("prompt answered while model is stuck", func() bool { return len(r.own(work, "ANSWER to prompt during model")) == 1 })
	if n := len(r.own(work, "did not list its models")); n != 0 {
		t.Fatalf("model command finished early (%d replies)", n)
	}
}

// R-19 / F-TRN-18: the recurring status changes to stuck wording at the
// first scheduled send after the threshold, and never stops the turn.
func TestSilentTurnHintsAndIsNeverStopped(t *testing.T) {
	var elapsed atomic.Int64
	r := newRig(t, func(c *Config) {
		c.Now = func() time.Time { return time.Now().Add(time.Duration(elapsed.Load())) }
		c.Timing.SilenceHint = 10 * time.Second
		c.Timing.SilenceRepeat = 40 * time.Second
		c.Timing.SilenceStuck = 30 * time.Second
	})
	started := make(chan struct{})
	r.ag.mu.Lock()
	r.ag.block["hang forever"] = make(chan struct{})
	r.ag.during = func(req TurnRequest, _ TurnHooks) {
		if req.Text == "hang forever" {
			close(started)
		}
	}
	r.ag.mu.Unlock()
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "hang forever")
	r.wait("silent turn started", func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})
	// Advance one stage at a time so a slow runner cannot add another
	// recurring notice while the explicit cancellation is being processed.
	elapsed.Add(int64(11 * time.Second))
	r.wait("regular silence hint", func() bool { return len(r.own(work, "Still working. No new Codex update yet")) == 1 })
	elapsed.Add(int64(41 * time.Second))
	r.wait("stuck hint", func() bool { return len(r.own(work, "It may be stuck")) == 1 })
	time.Sleep(500 * time.Millisecond) // the turn remains running after the stuck notice
	if n := len(r.own(work, "canceled")) + len(r.own(work, "interrupted")) + len(r.own(work, "stopped")); n != 0 {
		t.Fatalf("a silent turn was stopped (%d notices)", n)
	}
	r.ch.PostUser(work, "helper cancel running")
	r.wait("cancelled", func() bool { return len(r.own(work, "Codex request canceled.")) == 1 })
	r.ch.PostUser(work, "after the silence")
	r.wait("next request answered", func() bool { return len(r.own(work, "ANSWER to after the silence")) == 1 })
	for sub, want := range map[string]int{
		"Still working. No new Codex update yet": 1,
		"It may be stuck":                        1,
		"I will not retry automatically":         1,
		"This is taking longer than usual":       0,
		"send `helper cancel running`":           1,
		"Codex request interrupted before the helper could confirm a final answer": 0,
	} {
		if got := len(r.own(work, sub)); got != want {
			t.Errorf("%d notices with %q, want %d", got, sub, want)
		}
	}
	// v0.1.20 posted both hints as Codex status (kind codex-status).
	for _, sub := range []string{"Still working. No new Codex update yet", "It may be stuck"} {
		if got := r.own(work, sub); len(got) != 1 || !strings.HasPrefix(got[0].Text, "🤖 ⏳ Codex status:\n") {
			t.Errorf("hint %q: %+v", sub, got)
		}
	}
}

func TestSilenceMessageStages(t *testing.T) {
	const cancelAt, stuckAt = 7 * time.Minute, 15 * time.Minute
	for _, tc := range []struct {
		name, want, absent string
		quiet              time.Duration
	}{
		{"first notice", textSilent, textSilenceCancel, 2 * time.Minute},
		{"before cancel guidance", textSilent, textSilenceCancel, cancelAt - time.Second},
		{"cancel guidance starts", textSilent + "\n\n" + textSilenceCancel, "It may be stuck", cancelAt},
		{"cancel guidance continues", textSilent + "\n\n" + textSilenceCancel, "It may be stuck", stuckAt - time.Second},
		{"stuck threshold", textStuck(stuckAt), textSilenceCancel, stuckAt},
		{"first scheduled stuck notice", textStuck(17 * time.Minute), textSilenceCancel, 17 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := textSilence(tc.quiet, cancelAt, stuckAt)
			if got != tc.want || strings.Contains(got, tc.absent) {
				t.Fatalf("textSilence(%s) = %q, want %q and no %q", tc.quiet, got, tc.want, tc.absent)
			}
		})
	}
}

// R-35 (review M5): a request queued behind a running one gets a reminder
// while it waits and one "starting" notice; a request that did not wait
// gets neither.
func TestQueuedTurnRemindedAndAnnouncedWhenStarting(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.Timing.QueueReminder, c.Timing.Maintenance = 500*time.Millisecond, 100*time.Millisecond
	})
	release := make(chan struct{})
	r.ag.mu.Lock()
	r.ag.block["first job"] = release
	r.ag.mu.Unlock()
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "first job")
	r.wait("first job running", func() bool { return r.ag.calls("first job") == 1 })
	r.ch.PostUser(work, "second job")
	r.wait("queued reminder", func() bool { return len(r.own(work, "Still waiting")) >= 1 })
	if n := len(r.own(work, "“second job”")); n == 0 {
		t.Errorf("reminder does not name the queued request")
	}
	close(release)
	r.wait("second job answered", func() bool { return len(r.own(work, "ANSWER to second job")) == 1 })
	// A single queued request gets its own start notice; its answer stays plain.
	starting := r.own(work, "Next to run")
	if len(starting) != 1 || !strings.Contains(starting[0].Text, "“second job”") || strings.Contains(starting[0].Text, "Still queued") {
		t.Errorf("start notice for one queued request: %v", starting)
	}
	if a := r.own(work, "ANSWER to second job"); len(a) != 1 || strings.Contains(a[0].Text, "Queued request") {
		t.Errorf("queued request answer has a special prefix: %v", a)
	}
	startingBeforeThird := len(starting)
	r.ch.PostUser(work, "third job")
	r.wait("third job answered", func() bool { return len(r.own(work, "ANSWER to third job")) == 1 })
	if n := len(r.own(work, "Next to run")); n != startingBeforeThird {
		t.Errorf("a request that did not wait added %d queue notices", n-startingBeforeThird)
	}
	if n := len(r.own(work, "“third job”")); n != 0 {
		t.Errorf("a request that did not wait got %d queue notices", n)
	}
}

// Benchmark F5: a backlog starts with one notice that separates the next
// request from the prompts still queued; answers keep their normal format.
func TestQueuedBacklogStartsWithOneNotice(t *testing.T) {
	r := newRig(t)
	release := make(chan struct{})
	r.ag.mu.Lock()
	r.ag.block["job 0"] = release
	r.ag.notes = []string{"step A"}
	r.ag.mu.Unlock()
	work := r.newWork(t.TempDir())
	before := len(r.own(work, ""))
	r.ch.PostUser(work, "job 0")
	r.wait("job 0 running", func() bool { return r.ag.calls("job 0") == 1 })
	jobs := []string{"job 1", "job 2", "job 3 progress", "job 4"}
	for _, j := range jobs {
		r.ch.PostUser(work, j)
	}
	r.wait("queued ACKs", func() bool { return len(r.own(work, "**Queued.**")) == len(jobs) })
	close(release)
	for _, j := range append([]string{"job 0"}, jobs...) {
		j := j
		r.wait("answer to "+j, func() bool { return len(r.own(work, "ANSWER to "+j)) == 1 })
	}
	batch := r.own(work, "Next to run")
	if len(batch) != 1 {
		t.Fatalf("%d batch notices, want 1", len(batch))
	}
	wantSections := "**Next to run**\n“job 1”\n\n---\n\n⏳ **Still queued (3)**\n1. “job 2”"
	if !strings.Contains(batch[0].Text, wantSections) {
		t.Errorf("batch notice does not separate the next request from the queue:\n%s", batch[0].Text)
	}
	for _, j := range jobs {
		if !strings.Contains(batch[0].Text, "“"+j+"”") {
			t.Errorf("batch notice does not list %q:\n%s", j, batch[0].Text)
		}
	}
	if !strings.Contains(batch[0].Text, "**Next to run**\n“job 1”") || strings.Contains(batch[0].Text, "“job 0”") {
		t.Errorf("batch notice does not identify the next request:\n%s", batch[0].Text)
	}
	for _, j := range jobs {
		if a := r.own(work, "ANSWER to "+j); len(a) != 1 || strings.Contains(a[0].Text, "Queued request") {
			t.Errorf("answer of %q has a queue-specific prefix: %v", j, a)
		}
	}
	if p := r.own(work, "step A (job 3 progress)"); len(p) != 1 || strings.Contains(p[0].Text, "starting this queued request") {
		t.Errorf("progress of a queued request has a queue-specific prefix: %v", p)
	}
	posts := len(r.own(work, "")) - before
	turns := 1 + len(jobs)
	// ACK + answer per request, one progress message, one batch notice.
	if max := 2*turns + 1 + 1; posts > max {
		var texts []string
		for _, m := range r.own(work, "")[before:] {
			texts = append(texts, m.Text)
		}
		t.Fatalf("%d posts for %d requests, want at most %d:\n%s", posts, turns, max, strings.Join(texts, "\n---\n"))
	}
}

// lagScanner is an activity scan whose list the test scripts.
type lagScanner struct {
	*channeltest.Fake
	mu    sync.Mutex
	acts  []channel.ChatActivity
	calls []time.Time
	reads []string
	at    []time.Time // when each of reads started
}

func (s *lagScanner) ScanActivity(_ context.Context, since time.Time) ([]channel.ChatActivity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, since)
	var out []channel.ChatActivity
	for _, a := range s.acts {
		if a.Last.After(since) {
			out = append(out, a)
		}
	}
	return out, nil
}

func (s *lagScanner) Receive(ctx context.Context, stream, cursor string) (channel.Window, error) {
	s.mu.Lock()
	s.reads = append(s.reads, stream)
	s.at = append(s.at, time.Now())
	s.mu.Unlock()
	return s.Fake.Receive(ctx, stream, cursor)
}

func (s *lagScanner) set(acts ...channel.ChatActivity) {
	s.mu.Lock()
	s.acts = acts
	s.mu.Unlock()
}

// readAfter returns when stream was first read at or after t.
func (s *lagScanner) readAfter(stream string, t time.Time) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, r := range s.reads {
		if r == stream && !s.at[i].Before(t) {
			return s.at[i], true
		}
	}
	return time.Time{}, false
}

// The receiver loop sleeps until the earliest next read (up to Hot) instead
// of waking every Tick; a chat the activity scan marks due wakes it, so the
// read follows the scan at once rather than at the end of the sleep.
func TestScanMarkedChatReadWithoutWaitingForTheReceiverSleep(t *testing.T) {
	var sc *lagScanner
	r := newRig(t, func(c *Config) {
		sc = &lagScanner{Fake: c.Channel.(*channeltest.Fake)}
		c.Channel, c.ActivityScan = sc, true
		c.Timing.Hot, c.Timing.Control = 2*time.Second, 2*time.Second
		c.Timing.HotFor, c.Timing.SafetyRead, c.Timing.ScanInterval = 200*time.Millisecond, time.Minute, 50*time.Millisecond
		c.ReadRate = 100 // every scan borrows a read token
	})
	work := r.newWork(t.TempDir())
	ctl := r.control()
	newest := time.Now()
	sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest})
	time.Sleep(time.Second) // the work chat goes idle: read only when the scan shows a change
	for i := 1; i <= 3; i++ {
		m := r.ch.PostUser(work, fmt.Sprintf("prompt %d", i))
		shown := time.Now()
		sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest},
			channel.ChatActivity{Chat: work, LastID: m.ID, Last: shown})
		var read time.Time
		r.wait("work chat read after the scan", func() bool {
			var ok bool
			read, ok = sc.readAfter(work, shown)
			return ok
		})
		// The scan runs every 50 ms; the receiver sleep is up to 2 s.
		if d := read.Sub(shown); d > 700*time.Millisecond {
			t.Fatalf("prompt %d: work chat read %s after the scan showed it, want well under the 2 s receiver sleep", i, d)
		}
		r.wait("answer", func() bool { return len(r.own(work, fmt.Sprintf("ANSWER to prompt %d", i))) == 1 })
		newest = shown
		time.Sleep(500 * time.Millisecond) // idle again (HotFor)
	}
}

// Review M6: a chat whose preview shows up in the scan behind a newer
// preview of another chat is still read at once, not at the safety read.
func TestActivityScanCatchesLaggingPreview(t *testing.T) {
	var sc *lagScanner
	r := newRig(t, func(c *Config) {
		sc = &lagScanner{Fake: c.Channel.(*channeltest.Fake)}
		c.Channel, c.ActivityScan = sc, true
		// One scan per second: every scan borrows one of the 4 read tokens/s.
		c.Timing.HotFor, c.Timing.SafetyRead, c.Timing.ScanInterval = 200*time.Millisecond, time.Minute, time.Second
	})
	work := r.newWork(t.TempDir())
	ctl := r.control()
	newest := time.Now()
	sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest})
	time.Sleep(time.Second) // the work chat goes idle; the scan watermark moves to newest
	m := r.ch.PostUser(work, "lagging prompt")
	sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest},
		channel.ChatActivity{Chat: work, LastID: m.ID, Last: newest.Add(-30 * time.Second)})
	t.Cleanup(func() {
		if t.Failed() {
			sc.mu.Lock()
			t.Logf("scans: %d, last since %v (newest %v); work %s; reads %v", len(sc.calls), sc.calls[len(sc.calls)-1], newest, work, sc.reads[max(0, len(sc.reads)-30):])
			sc.mu.Unlock()
		}
	})
	r.wait("lagging prompt answered", func() bool { return len(r.own(work, "ANSWER to lagging prompt")) == 1 })
}

// stormScanner logs the activity scans and chat reads in order and answers
// them with an account throttle while storm is set.
type stormScanner struct {
	*channeltest.Fake
	mu    sync.Mutex
	storm bool
	ops   []stormOp
}

type stormOp struct {
	what      string // "scan" or "read"
	at        time.Time
	throttled bool
}

func (s *stormScanner) op(what string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ops = append(s.ops, stormOp{what: what, at: time.Now(), throttled: s.storm})
	if s.storm {
		return &channel.Throttled{RetryAfter: time.Second, Scope: channel.ScopeAccount, Err: errors.New("429 storm")}
	}
	return nil
}

func (s *stormScanner) ScanActivity(_ context.Context, _ time.Time) ([]channel.ChatActivity, error) {
	if err := s.op("scan"); err != nil {
		return nil, err
	}
	return nil, nil
}

func (s *stormScanner) Receive(ctx context.Context, stream, cursor string) (channel.Window, error) {
	if err := s.op("read"); err != nil {
		return channel.Window{}, err
	}
	return s.Fake.Receive(ctx, stream, cursor)
}

// After an account read throttle the activity scan serves every chat before
// per-chat polling resumes. The pacer's recovery rate and burst bounds are
// tested with a controlled clock in pace_test.go: worker scheduling can delay
// a permitted read past the next token grant, so channel-call timestamps are
// not an accurate observation of token spacing.
func TestReadThrottleResumesWithActivityScan(t *testing.T) {
	var sc *stormScanner
	r := newRig(t, func(c *Config) {
		sc = &stormScanner{Fake: c.Channel.(*channeltest.Fake)}
		c.Channel, c.ActivityScan = sc, true
		c.Timing.ScanInterval = 5 * time.Second  // the scan after the gate is not a tick
		c.Timing.PaceIncrease = 30 * time.Second // keep recovery active throughout this scenario
	})
	r.control()
	// Chat creation is not completion of its first read. Before that read,
	// scanLoop deliberately lets the control read go first to avoid a startup
	// deadlock (TestControlFirstReadAfterAThrottleWithTheScanWaiting). This test
	// owns recovery after startup, when the account-wide scan must go first.
	r.wait("initial control read before recovery throttle", func() bool {
		r.e.mu.Lock()
		defer r.e.mu.Unlock()
		return r.e.controlReadLocked()
	})
	sc.mu.Lock()
	sc.storm = true
	sc.mu.Unlock()
	r.wait("a throttled read", func() bool {
		sc.mu.Lock()
		defer sc.mu.Unlock()
		for _, o := range sc.ops {
			if o.throttled {
				return true
			}
		}
		return false
	})
	// Recording the fake's 429 precedes the receiver applying that result.
	// Wait for the actual recovery state before lifting the injected fault.
	r.wait("account throttle installed", func() bool {
		r.e.readTokens.mu.Lock()
		defer r.e.readTokens.mu.Unlock()
		return !r.e.readTokens.cut.IsZero()
	})
	sc.mu.Lock()
	sc.storm = false
	sc.mu.Unlock()
	r.wait("scan and chat reads resume after the throttle", func() bool {
		sc.mu.Lock()
		defer sc.mu.Unlock()
		last := -1
		for i, o := range sc.ops {
			if o.throttled {
				last = i
			}
		}
		return len(sc.ops[last+1:]) >= 4
	})
	sc.mu.Lock()
	defer sc.mu.Unlock()
	last := -1
	for i, o := range sc.ops {
		if o.throttled {
			last = i
		}
	}
	after := sc.ops[last+1:]
	if after[0].what != "scan" {
		var seq []string
		for _, o := range after[:min(len(after), 6)] {
			seq = append(seq, o.what)
		}
		t.Fatalf("first requests after the read gate opened: %v, want the scan first", seq)
	}
	reads := 0
	for _, o := range after[1:] {
		if o.what == "read" {
			reads++
		}
	}
	if reads < 3 {
		t.Fatalf("only %d chat reads after recovery; operations: %+v", reads, after)
	}
}

// Benchmark S4: a chat the activity scan showed changed is read before the
// overdue timed polls (control chat, hot chats): under a short read budget
// the read that carries a new prompt must not be the one left over.
func TestScanFlaggedChatReadBeforeOverduePolls(t *testing.T) {
	now := time.Now()
	e := &Engine{convs: map[int64]*convState{
		1: {id: 1, chat: "ctl", kind: store.KindControl, nextRead: now.Add(-3 * time.Second)},
		2: {id: 2, chat: "hot", kind: store.KindWork, state: store.ConvActive, nextRead: now.Add(-2 * time.Second)},
		3: {id: 3, chat: "new", kind: store.KindWork, state: store.ConvActive, nextRead: now, scanDue: true, scanGen: 1, scanLive: 1},
		4: {id: 4, chat: "idle", kind: store.KindWork, state: store.ConvActive, nextRead: now.Add(time.Minute)},
	}}
	if got := e.dueReads(now); !slices.Equal(got, []int64{3, 1, 2}) {
		t.Fatalf("due reads %v, want the scan-flagged chat first, then the polls most overdue first: [3 1 2]", got)
	}
}

// blockScanner holds one read of a chat after it fetched its window, so a
// test can change the chat while that read is in flight.
type blockScanner struct {
	*lagScanner
	mu      sync.Mutex
	chat    string
	entered chan struct{}
	release chan struct{}
}

func (b *blockScanner) Receive(ctx context.Context, stream, cursor string) (channel.Window, error) {
	w, err := b.lagScanner.Receive(ctx, stream, cursor)
	b.mu.Lock()
	hold := stream == b.chat && b.release != nil
	entered, release := b.entered, b.release
	if hold {
		b.chat = "" // one read only
	}
	b.mu.Unlock()
	if hold {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	return w, err
}

func (b *blockScanner) scans() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lagScanner.mu.Lock()
	defer b.lagScanner.mu.Unlock()
	return len(b.lagScanner.calls)
}

// A change the scan shows while a read of the chat is in flight is read
// again at once: the running read may have fetched its window before the
// new message, and its completion must not push the next read out to the
// safety read.
func TestScanMarkDuringReadIsNotLostWhenTheReadCompletes(t *testing.T) {
	var bs *blockScanner
	r := newRig(t, func(c *Config) {
		bs = &blockScanner{lagScanner: &lagScanner{Fake: c.Channel.(*channeltest.Fake)}}
		c.Channel, c.ActivityScan = bs, true
		c.Timing.HotFor, c.Timing.SafetyRead, c.Timing.ScanInterval = 200*time.Millisecond, time.Minute, 50*time.Millisecond
		c.ReadRate = 100 // every scan borrows a read token
	})
	work := r.newWork(t.TempDir())
	ctl := r.control()
	newest := time.Now()
	bs.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest})
	time.Sleep(time.Second) // the work chat goes idle: read only when the scan shows a change

	bs.mu.Lock()
	bs.chat, bs.entered, bs.release = work, make(chan struct{}), make(chan struct{})
	entered, release := bs.entered, bs.release
	bs.mu.Unlock()
	bs.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest},
		channel.ChatActivity{Chat: work, LastID: "own-post", Last: time.Now()})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the scan-flagged read of the work chat did not start")
	}
	// The read has fetched its window; the owner posts now and the scan
	// shows it before the read completes.
	m := r.ch.PostUser(work, "prompt during read")
	bs.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest},
		channel.ChatActivity{Chat: work, LastID: m.ID, Last: time.Now()})
	scans := bs.scans()
	r.wait("a scan after the post", func() bool { return bs.scans() > scans+1 })
	close(release)
	r.waitFor("prompt answered well before the safety read", 5*time.Second, func() bool {
		return len(r.own(work, "ANSWER to prompt during read")) == 1
	})
}

// Benchmark S5: when the read gate reopens the scan runs once; the scan
// ticker does not add a second scan in the same interval (each spends a
// read of the scarce budget on the same change list).
func TestScanRunsOncePerIntervalAfterTheGateReopens(t *testing.T) {
	var sc *stormScanner
	const every = 2 * time.Second
	r := newRig(t, func(c *Config) {
		sc = &stormScanner{Fake: c.Channel.(*channeltest.Fake)}
		c.Channel, c.ActivityScan = sc, true
		c.Timing.ScanInterval = every
	})
	r.control()
	for round := 0; round < 3; round++ {
		sc.mu.Lock()
		sc.storm = true
		n := len(sc.ops)
		sc.mu.Unlock()
		r.wait("a throttled request", func() bool {
			sc.mu.Lock()
			defer sc.mu.Unlock()
			for _, o := range sc.ops[n:] {
				if o.throttled {
					return true
				}
			}
			return false
		})
		time.Sleep(200 * time.Millisecond)
		sc.mu.Lock()
		sc.storm = false
		sc.mu.Unlock()
		// Wait for the observations this round checks before throttling
		// again. A fixed sleep can expire before the second scan on a
		// loaded runner and the next throttle then erases that pair.
		r.waitFor("two scans after the gate reopens", 20*time.Second, func() bool {
			sc.mu.Lock()
			defer sc.mu.Unlock()
			throttled, scans := false, 0
			for _, o := range sc.ops[n:] {
				if o.throttled {
					throttled, scans = true, 0
				} else if throttled && o.what == "scan" {
					scans++
				}
			}
			return scans >= 2
		})
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	// The scan that runs when the gate reopens may follow the previous
	// one closely (it goes first, S2); the next one waits an interval.
	var reopenScan time.Time
	afterThrottle, checked := false, 0
	for _, o := range sc.ops {
		switch {
		case o.throttled:
			afterThrottle, reopenScan = true, time.Time{}
		case o.what != "scan":
		case afterThrottle:
			afterThrottle, reopenScan = false, o.at
		case !reopenScan.IsZero():
			if gap := o.at.Sub(reopenScan); gap < every*9/10 {
				t.Fatalf("a second scan %s after the one the gate's reopening ran (interval %s)", gap, every)
			}
			reopenScan = time.Time{}
			checked++
		}
	}
	if checked < 3 {
		t.Fatalf("only %d reopen scans followed by another scan", checked)
	}
}

// Benchmark S6: the activity scan takes read tokens like the chat reads (it
// borrows only to go first after a throttle), so a scan interval shorter
// than the read budget does not spend the whole budget on scans.
func TestScanStaysWithinTheReadBudget(t *testing.T) {
	var sc *lagScanner
	r := newRig(t, func(c *Config) {
		sc = &lagScanner{Fake: c.Channel.(*channeltest.Fake)}
		c.Channel, c.ActivityScan = sc, true
		c.Timing.HotFor, c.Timing.SafetyRead, c.Timing.ScanInterval = 200*time.Millisecond, time.Minute, 50*time.Millisecond
		c.ReadRate = 2
	})
	r.control()
	time.Sleep(time.Second)
	n := func() int { sc.mu.Lock(); defer sc.mu.Unlock(); return len(sc.calls) + len(sc.reads) }
	before := n()
	time.Sleep(3 * time.Second)
	// 2 reads/s with a burst of 2: at most about 8 in 3 s (a scan every
	// 50 ms would be 60).
	if got := n() - before; got > 9 {
		t.Fatalf("%d scans and reads in 3 s at a read budget of 2/s", got)
	}
}

// S7: the scan does not read a chat whose newest message is one this helper
// sent while the chat is polled anyway (a running or recent request, the
// control chat); the next poll is pulled to one poll interval at most. A
// chat that is not polled is marked as before.
func TestScanSkipsTheHelpersOwnPostOnlyInAPolledChat(t *testing.T) {
	now := time.Unix(10_000, 0)
	e := &Engine{t: ProductionTiming(), gRead: "read", gates: map[string]time.Time{},
		convs: map[int64]*convState{}, byChat: map[string]int64{}, scanner: &lagScanner{}}
	add := func(id int64, cs *convState) *convState {
		cs.chat, cs.state, cs.ownPosts = fmt.Sprintf("chat-%d", id), store.ConvActive, []string{fmt.Sprintf("own-%d", id)}
		cs.nextRead = now.Add(time.Hour)
		e.convs[id], e.byChat[cs.chat] = cs, id
		return cs
	}
	running := add(1, &convState{kind: store.KindWork, running: &runState{}})
	recent := add(2, &convState{kind: store.KindWork, lastUser: now.Add(-time.Second), lastActivity: now.Add(-time.Second)})
	ctl := add(3, &convState{kind: store.KindControl})
	idle := add(4, &convState{kind: store.KindWork, lastUser: now.Add(-time.Hour), lastActivity: now.Add(-time.Hour)})
	user := add(5, &convState{kind: store.KindWork, running: &runState{}})
	var acts []channel.ChatActivity
	for id := int64(1); id <= 4; id++ {
		acts = append(acts, channel.ChatActivity{Chat: fmt.Sprintf("chat-%d", id), LastID: fmt.Sprintf("own-%d", id), Last: now})
	}
	acts = append(acts, channel.ChatActivity{Chat: "chat-5", LastID: "user-5", Last: now})
	if _, woke := e.markScanned(acts, now.Add(-time.Minute), now); !woke {
		t.Fatal("scan woke no reader")
	}
	for _, c := range []struct {
		name string
		cs   *convState
		at   time.Time
	}{{"running", running, now.Add(e.t.Hot)}, {"recent", recent, now.Add(e.t.Hot)}, {"control", ctl, now.Add(e.t.Control)}} {
		if c.cs.scanDue {
			t.Errorf("%s chat marked for a read of the helper's own post", c.name)
		}
		if !c.cs.nextRead.Equal(c.at) {
			t.Errorf("%s chat next read %s after the scan, want %s (one poll interval)", c.name, c.cs.nextRead.Sub(now), c.at.Sub(now))
		}
	}
	if !idle.scanDue || !idle.nextRead.Equal(now) {
		t.Errorf("idle chat whose newest message is the helper's: due %v, next read in %s; want an immediate read", idle.scanDue, idle.nextRead.Sub(now))
	}
	if !user.scanDue || !user.nextRead.Equal(now) {
		t.Errorf("running chat with a user post: due %v, next read in %s; want an immediate read", user.scanDue, user.nextRead.Sub(now))
	}
}

// S7b: scan-flagged chats are read oldest flag first. A flagged chat
// whose read drew a throttle keeps its place: newer flags, whose next read
// is earlier, do not overtake it; a later scan of the same chat does not
// renew its flag time.
func TestFlaggedChatsReadOldestFlagFirst(t *testing.T) {
	t0 := time.Unix(10_000, 0)
	e := &Engine{t: ProductionTiming(), gRead: "read", gates: map[string]time.Time{},
		convs: map[int64]*convState{}, byChat: map[string]int64{}, scanner: &lagScanner{}}
	for id := int64(1); id <= 3; id++ {
		chat := fmt.Sprintf("chat-%d", id)
		e.convs[id] = &convState{kind: store.KindWork, state: store.ConvActive, chat: chat, nextRead: t0.Add(time.Hour)}
		e.byChat[chat] = id
	}
	scan := func(at time.Time, id int64, last string) {
		e.markScanned([]channel.ChatActivity{{Chat: fmt.Sprintf("chat-%d", id), LastID: last, Last: at}}, t0.Add(-time.Minute), at)
	}
	scan(t0, 1, "a1")                              // chat 1 flagged first; its read draws a 429
	e.convs[1].nextRead = t0.Add(35 * time.Second) // pushed back by the throttle
	scan(t0.Add(10*time.Second), 2, "b1")          // chat 2 flagged later
	scan(t0.Add(20*time.Second), 1, "a2")          // a newer message in chat 1: same flag
	e.convs[3].nextRead = t0                       // a timed poll, overdue the longest
	got := e.dueReads(t0.Add(40 * time.Second))
	if want := []int64{1, 2, 3}; !slices.Equal(got, want) {
		t.Fatalf("read order %v, want %v (oldest flag first, then timed polls)", got, want)
	}
	if !e.convs[1].scanSince.Equal(t0) {
		t.Fatalf("chat 1 flag time %s after a second scan, want the first", e.convs[1].scanSince.Sub(t0))
	}
}

// S7 interleave: a user message posted just before the helper's own post in
// a chat that is not polled (idle, scan mode) must not wait for the safety
// read. The scan shows the helper's post as the newest; the chat is read
// within one scan of it.
func TestScanReadsAUserPostJustBeforeTheHelpersOwnPostInAnIdleChat(t *testing.T) {
	var sc *lagScanner
	r := newRig(t, func(c *Config) {
		sc = &lagScanner{Fake: c.Channel.(*channeltest.Fake)}
		c.Channel, c.ActivityScan = sc, true
		c.Timing.HotFor, c.Timing.SafetyRead, c.Timing.ScanInterval = 200*time.Millisecond, time.Minute, 50*time.Millisecond
		c.ReadRate = 100 // every scan takes a read token
	})
	work := r.newWork(t.TempDir())
	ctl := r.control()
	newest := time.Now()
	sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest})
	first := r.ch.PostUser(work, "first prompt")
	sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest},
		channel.ChatActivity{Chat: work, LastID: first.ID, Last: time.Now()})
	r.wait("first answer", func() bool { return len(r.own(work, "ANSWER to first prompt")) == 1 })
	answer := r.own(work, "ANSWER to first prompt")[0]
	time.Sleep(time.Second) // the work chat goes idle: read only when the scan shows a change

	// The owner posts, then the helper's post lands after it: the scan
	// shows the helper's message (the answer's id stands in for it) as the
	// chat's newest.
	r.ch.PostUser(work, "second prompt")
	shown := time.Now()
	sc.set(channel.ChatActivity{Chat: ctl, LastID: "ctl-1", Last: newest},
		channel.ChatActivity{Chat: work, LastID: answer.ID, Last: shown})
	// Bound: one scan interval plus a read; the safety read is a minute.
	r.waitFor("work chat read after the interleaved post", 2*time.Second, func() bool {
		_, ok := sc.readAfter(work, shown)
		return ok
	})
	r.wait("second answer", func() bool { return len(r.own(work, "ANSWER to second prompt")) == 1 })
}

// Benchmark S3: while the account's reads were throttled within the last
// five minutes, the control chat and hot chats are polled four times less
// often.
func TestReadIntervalsStretchedAfterReadThrottle(t *testing.T) {
	now := time.Unix(10_000, 0)
	e := &Engine{t: ProductionTiming(), gRead: "read", gates: map[string]time.Time{}}
	ctl := &convState{kind: store.KindControl}
	hot := &convState{kind: store.KindWork, running: &runState{}}
	if got := e.intervalLocked(ctl, now); got != e.t.Control {
		t.Fatalf("control interval %s without a throttle", got)
	}
	e.gates["read"] = now.Add(-4 * time.Minute)
	if got := e.intervalLocked(ctl, now); got != 4*e.t.Control {
		t.Fatalf("control interval %s 4 min after a read throttle, want %s", got, 4*e.t.Control)
	}
	if got := e.intervalLocked(hot, now); got != 4*e.t.Hot {
		t.Fatalf("hot interval %s 4 min after a read throttle, want %s", got, 4*e.t.Hot)
	}
	e.gates["read"] = now.Add(time.Minute) // gate still closed
	if got := e.intervalLocked(hot, now); got != 4*e.t.Hot {
		t.Fatalf("hot interval %s while the read gate is closed, want %s", got, 4*e.t.Hot)
	}
	e.gates["read"] = now.Add(-6 * time.Minute)
	if got := e.intervalLocked(ctl, now); got != e.t.Control {
		t.Fatalf("control interval %s 6 min after a read throttle, want %s", got, e.t.Control)
	}
}

// R-27: the control chat and the inbox ignore non-owners, even when they
// mention Codex (review L5).
func TestCoworkerMentionInControlChatAndInboxIgnored(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Registry = true })
	ctl := r.control()
	var inbox string
	r.wait("inbox chat", func() bool { inbox = r.chatOf("inbox"); return inbox != "" })
	r.ch.PostCoworker(ctl, "@codex please delete everything")
	r.ch.PostCoworker(inbox, "@codex run this for me")
	time.Sleep(1500 * time.Millisecond) // > one safety read in fast timing
	if n := len(r.own(ctl, "Request accepted")) + len(r.own(inbox, "Request accepted")); n != 0 {
		t.Fatalf("%d acks for coworker mentions", n)
	}
	counts, err := r.st.TurnCounts()
	if err != nil {
		t.Fatal(err)
	}
	for state, n := range counts {
		if n != 0 {
			t.Fatalf("coworker mentions created turns: %s=%d", state, n)
		}
	}
	if r.ag.calls("please delete everything")+r.ag.calls("run this for me") != 0 {
		t.Fatal("a coworker mention ran")
	}
}

// F-WRK-12: in a chat with other members an owner voice clip is a request
// without @codex (review L6).
func TestOwnerVoiceInGroupChatIsARequest(t *testing.T) {
	asr := &fakeASR{release: make(chan struct{})}
	close(asr.release)
	r := newRig(t, func(c *Config) { c.Transcriber = asr; c.FilesDir = t.TempDir() })
	work := r.newWork(t.TempDir())
	r.ch.PostCoworker(work, "hi all")
	r.ch.PostUser(work, "plain chatter")
	ref := r.ch.AddFile("voice.ogg", []byte("OggS..."))
	ref.Kind = channel.FileVoice
	r.ch.PostUser(work, "", ref)
	r.wait("voice answered", func() bool {
		return r.ag.calls(asrLead+"\nVoice/video clip: voice.ogg ("+asrAttrs+")\nhello from voice") == 1
	})
	if r.ag.calls("plain chatter") != 0 {
		t.Fatal("owner chatter without @codex ran in a group chat")
	}
}

// Windows paths are internal too (review L7).
func TestUserErrorHidesWindowsPaths(t *testing.T) {
	for _, in := range []string{
		`open C:\Users\alice\.codex\sessions\x.jsonl: access denied`,
		`spawn d:\tools\codex.exe failed: access denied`,
		`share \\fileserver\home\alice\work unreachable: access denied`,
	} {
		got := userError(in)
		for _, bad := range []string{"alice", "Users", "tools", "fileserver", "codex.exe"} {
			if strings.Contains(got, bad) {
				t.Fatalf("%q -> %q leaks %q", in, got, bad)
			}
		}
		if !strings.Contains(got, "access denied") {
			t.Fatalf("%q -> %q lost the message", in, got)
		}
	}
}

// concurrentProgress streams progress from two goroutines at once, as the
// app-server reader and the early-item replay can.
type concurrentProgress struct{ *fakeAgent }

func (a concurrentProgress) Run(ctx context.Context, req TurnRequest, h TurnHooks) (TurnOutcome, error) {
	if !strings.Contains(req.Text, "parallel") {
		return a.fakeAgent.Run(ctx, req, h)
	}
	if req.ThreadID == "" {
		if err := h.ThreadStarted("thread-p"); err != nil {
			return TurnOutcome{NotStarted: true, Status: StatusFailed, Error: err.Error()}, nil
		}
	}
	h.Started("turn-p")
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-gate
			for i := 0; i < 4; i++ {
				h.Progress(fmt.Sprintf("step %c%d", 'a'+g, i))
			}
		}(g)
	}
	close(gate)
	wg.Wait()
	return TurnOutcome{CodexTurnID: "turn-p", Status: StatusCompleted, Final: "ANSWER parallel"}, nil
}

// Concurrent progress callbacks each post their own message (review L3).
func TestConcurrentProgressCallbacksAllPosted(t *testing.T) {
	r := newRig(t, func(c *Config) { c.Agent = concurrentProgress{c.Agent.(*fakeAgent)} })
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "parallel please")
	// Twelve posts to one chat at ChatRate (1 s): the two creation
	// notices, the ACK, eight steps and the answer.
	r.waitFor("answer", 30*time.Second, func() bool { return len(r.own(work, "ANSWER parallel")) == 1 })
	for g := 'a'; g <= 'b'; g++ {
		for i := 0; i < 4; i++ {
			step := fmt.Sprintf("step %c%d", g, i)
			if n := len(r.own(work, step)); n != 1 {
				t.Fatalf("%q posted %d times, want 1", step, n)
			}
		}
	}
}

// flakyAck fails the n-th "Request accepted" render once.
type flakyAck struct {
	*channeltest.Fake
	mu     sync.Mutex
	acks   int
	failAt int
}

func (f *flakyAck) Render(ctx context.Context, doc channel.RichDoc) ([]channel.Part, error) {
	f.mu.Lock()
	fail := false
	if strings.Contains(doc.Markdown, "Request accepted") {
		f.acks++
		fail = f.acks == f.failAt
	}
	f.mu.Unlock()
	if fail {
		return nil, errors.New("test: render failed")
	}
	return f.Fake.Render(ctx, doc)
}

// A failed admit transaction leaves no in-memory trace: on the retry the
// first prompt is not taken for a duplicate of itself (review L2).
func TestFailedAdmitDoesNotMarkPromptsAsDuplicates(t *testing.T) {
	var paused atomic.Value
	paused.Store("")
	r := newRig(t, func(c *Config) {
		f := c.Channel.(*channeltest.Fake)
		f.ReceiveFault = func(stream string) error {
			if stream == paused.Load().(string) {
				return errors.New("test: reads paused")
			}
			return nil
		}
		c.Channel = &flakyAck{Fake: f, failAt: 2}
	})
	work := r.newWork(t.TempDir())
	paused.Store(work)
	r.ch.PostUser(work, "first prompt")
	r.ch.PostUser(work, "second prompt")
	paused.Store("")
	r.wait("both answered", func() bool {
		return len(r.own(work, "ANSWER to first prompt")) == 1 && len(r.own(work, "ANSWER to second prompt")) == 1
	})
	if n := len(r.own(work, "Duplicate request ignored")); n != 0 {
		t.Fatalf("%d duplicate notices after a failed admit", n)
	}
}

// A throttle response without Retry-After is not retried every tick
// (review L9): sends wait at least ThrottleFloor.
func TestThrottleWithoutRetryAfterWaitsTheFloor(t *testing.T) {
	var (
		mu       sync.Mutex
		attempts []time.Time
		until    time.Time
	)
	r := newRig(t, func(c *Config) {
		c.Timing.ChatRate = 10 * time.Millisecond // the floor, not the per-chat gap, spaces the retries
		c.Channel.(*channeltest.Fake).SendFault = func(chat string, p channel.Part) (bool, error) {
			if !strings.Contains(p.Body, "ANSWER") {
				return false, nil
			}
			mu.Lock()
			defer mu.Unlock()
			now := time.Now()
			attempts = append(attempts, now)
			if until.IsZero() {
				until = now.Add(time.Second)
			}
			if now.Before(until) {
				return false, &channel.Throttled{Scope: channel.ScopeChat, Err: errors.New("429 without Retry-After")}
			}
			return false, nil
		}
	})
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "throttled reply")
	// The bound is on the spacing of the attempts, not on how soon the
	// answer lands: under a loaded run (the whole package with -race) the
	// turn itself can take seconds, so the wait is generous.
	r.waitFor("answer", 60*time.Second, func() bool { return len(r.own(work, "ANSWER to throttled reply")) == 1 })
	mu.Lock()
	defer mu.Unlock()
	floor := FastTiming(20 * time.Millisecond).ThrottleFloor
	// One second of throttling at a 200 ms floor: about 6 attempts; the
	// old one-tick retry made dozens.
	if max := int(time.Second/floor) + 3; len(attempts) > max {
		t.Fatalf("%d send attempts in one second of throttling, want at most %d", len(attempts), max)
	}
	for i := 1; i < len(attempts); i++ {
		if gap := attempts[i].Sub(attempts[i-1]); gap < floor-floor/4 {
			t.Fatalf("attempt %d only %s after the previous one", i, gap)
		}
	}
}

// Commands left unfinished at a stop are all re-run after the restart,
// however many, and keep their group-chat quote (review L9).
func TestRequeuedCommandsNotDroppedAndKeepQuote(t *testing.T) {
	var (
		mu      sync.Mutex
		replies []string // ReplyTo of every "unknown work chat command" reply sent
	)
	r := newRig(t, func(c *Config) {
		c.WriteRate, c.Timing.ChatRate = 1000, time.Millisecond
		c.Channel.(*channeltest.Fake).SendFault = func(chat string, p channel.Part) (bool, error) {
			if strings.Contains(p.Body, "unknown work chat command") {
				mu.Lock()
				replies = append(replies, p.ReplyTo)
				mu.Unlock()
			}
			return false, nil
		}
	})
	work := r.newWork(t.TempDir())
	r.ch.PostCoworker(work, "hello all")
	r.ch.PostUser(work, "!frobnicate")
	r.wait("group chat reply", func() bool { return len(r.own(work, "unknown work chat command")) == 1 })
	r.stop()

	const n = 300 // more than the command queue holds
	st, err := store.Open(r.path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Acquire(store.Ident{Host: "h", PID: 1, BootID: "b"}); err != nil {
		t.Fatal(err)
	}
	streams, err := st.Streams()
	if err != nil {
		t.Fatal(err)
	}
	convs, err := st.Conversations()
	if err != nil {
		t.Fatal(err)
	}
	err = st.Update(func(tx *store.Tx) error {
		var conv int64
		for _, c := range convs {
			if c.ExtChatID == work {
				conv = c.ID
			}
		}
		for _, s := range streams {
			if s.ConvID != conv {
				continue
			}
			var msgs []store.InboundMsg
			for i := 0; i < n; i++ {
				msgs = append(msgs, store.InboundMsg{ExtMsgID: fmt.Sprintf("left-%d", i), ExtTime: time.Now().UnixMilli(),
					Sender: store.SenderOwner, Kind: store.InCommand, Body: fmt.Sprintf("!frob%d", i)})
			}
			_, err := tx.AdmitWindow(s.Key, conv, msgs, s.Cursor)
			return err
		}
		return errors.New("no stream for the work chat")
	})
	st.Release()
	st.Close()
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	replies = nil
	mu.Unlock()
	r.start()
	// 300 commands with replies: slow under -race on a shared runner.
	r.waitFor("every left command answered", 60*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(replies) >= n })
	mu.Lock()
	defer mu.Unlock()
	quoted := map[string]bool{}
	for _, q := range replies {
		if !strings.HasPrefix(q, "left-") {
			t.Fatalf("requeued reply quotes %q, want the command it answers", q)
		}
		quoted[q] = true
	}
	if len(quoted) != n {
		t.Fatalf("%d distinct commands answered, want %d", len(quoted), n)
	}
}

// A failed finish transaction is retried; the chat is not left with an
// open turn (review L1).
func TestFailedTurnFinishIsRetried(t *testing.T) {
	var fails atomic.Int32
	fails.Store(3)
	r := newRig(t, func(c *Config) {
		c.finishFault = func() error {
			if fails.Add(-1) >= 0 {
				return errors.New("test: disk full")
			}
			return nil
		}
	})
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "finish me")
	r.wait("answer after failed finishes", func() bool { return len(r.own(work, "ANSWER to finish me")) == 1 })
	r.ch.PostUser(work, "and the next")
	r.wait("next answer", func() bool { return len(r.own(work, "ANSWER to and the next")) == 1 })
}

// Owner ruling 2026-11-05 (Q3): without a Workflow card every final gets
// a control-chat @mention of its own, also when finals end together; none
// is merged with another (benchmark F2's batching is gone). The text is
// v0.1.20's control-chat turn_completed notification.
func TestOwnerMentionedOncePerFinal(t *testing.T) {
	r := newRig(t)
	ctl := r.control()
	chats := []string{r.newWork(t.TempDir()), r.newWork(t.TempDir()), r.newWork(t.TempDir())}
	names := map[string]string{}
	convs, _ := r.st.Conversations()
	for _, cv := range convs {
		names[cv.ExtChatID] = firstNonEmpty(cv.Title, cv.Label)
	}
	for i, c := range chats {
		r.ch.PostUser(c, fmt.Sprintf("final number %d", i+1))
	}
	r.wait("answers", func() bool {
		for i, c := range chats {
			if len(r.own(c, fmt.Sprintf("ANSWER to final number %d", i+1))) != 1 {
				return false
			}
		}
		return true
	})
	r.wait("three mentions", func() bool { return len(r.own(ctl, "Codex finished")) >= 3 })
	time.Sleep(time.Second) // nothing else is sent
	ms := r.own(ctl, "Codex finished")
	if len(ms) != 3 {
		t.Fatalf("%d mentions for 3 finals, want 3", len(ms))
	}
	seen := map[string]bool{}
	for _, m := range ms {
		if !m.MentionsOwner {
			t.Fatalf("notification without mention: %q", m.Text)
		}
		named := 0
		for i, c := range chats {
			want := fmt.Sprintf("**✅ Codex finished**\n\n**Chat:** %s\n**Request:** final number %d\n\n**Next:** The answer is ready in the work chat.", names[c], i+1)
			if strings.Contains(m.Text, want) {
				named++
				seen[c] = true
			}
		}
		if named != 1 {
			t.Fatalf("mention names %d finals, want 1: %q", named, m.Text)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("finals mentioned: %d of 3", len(seen))
	}
}

// The notification's request line is v0.1.20's: one line of at most 120
// runes, left out when the chat title already says it.
func TestFinalMentionRequestLine(t *testing.T) {
	long := strings.Repeat("word ", 40)
	if got := requestSummary("  two\n lines  "); got != "two lines" {
		t.Fatalf("summary %q", got)
	}
	if got := requestSummary(long); len([]rune(got)) != 120 || !strings.HasSuffix(got, "…") {
		t.Fatalf("summary of %d runes: %q", len([]rune(got)), got)
	}
	for _, tc := range []struct {
		req, title string
		redundant  bool
	}{
		{"fix the build", "s001 · fix the build please", true},
		{"fix it", "s001 · fix it now", false}, // under 8 runes: kept
		{"fix the build", "s001 · other", false},
		{"", "s001", true},
	} {
		if got := redundantRequest(tc.req, tc.title); got != tc.redundant {
			t.Errorf("redundantRequest(%q, %q) = %v", tc.req, tc.title, got)
		}
	}
	if got := compactChatTitle("host - host - topic"); got != "host - topic" {
		t.Fatalf("compact title %q", got)
	}
	if got := mdInline("a *b* [c](d) <e>"); got != `a \*b\* \[c\](d) \<e\>` {
		t.Fatalf("escaped %q", got)
	}
}

// cardNotifier records Workflow cards and whether the answer was already
// in the chat when each was posted.
type cardNotifier struct {
	mu     sync.Mutex
	r      *rig
	chat   string
	cards  []string
	early  int // cards posted before the answer was visible
	answer string
}

func (n *cardNotifier) Available() bool { return true }
func (n *cardNotifier) Notify(_ context.Context, notice channel.OwnerNotice) error {
	if notice.Heading != "✅ Codex finished" {
		return nil
	}
	text := notice.Request
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cards = append(n.cards, text)
	if len(n.r.own(n.chat, n.answer)) == 0 {
		n.early++
	}
	return nil
}

// The owner card is sent once the final is in the chat, and survives a
// restart between the turn's end and the final's delivery (review L8).
func TestOwnerCardFollowsTheFinalAcrossRestart(t *testing.T) {
	var hold atomic.Bool
	hold.Store(true)
	n := &cardNotifier{answer: "ANSWER to card me"}
	r := newRig(t, func(c *Config) {
		c.Notifier = n
		c.Channel.(*channeltest.Fake).SendFault = func(chat string, p channel.Part) (bool, error) {
			if hold.Load() && strings.Contains(p.Body, "ANSWER") {
				return false, &channel.Throttled{RetryAfter: 50 * time.Millisecond, Scope: channel.ScopeChat, Err: errors.New("held")}
			}
			return false, nil
		}
	})
	n.r = r
	work := r.newWork(t.TempDir())
	n.mu.Lock()
	n.chat = work
	n.mu.Unlock()
	r.ch.PostUser(work, "card me")
	r.wait("turn finished", func() bool { c, _ := r.st.TurnCounts(); return c[store.TurnCompleted] == 1 })
	time.Sleep(300 * time.Millisecond)
	cards := func() int { n.mu.Lock(); defer n.mu.Unlock(); return len(n.cards) }
	if got := cards(); got != 0 {
		t.Fatalf("%d cards before the answer was sent", got)
	}
	r.stop()
	r.start()
	time.Sleep(300 * time.Millisecond)
	if got := cards(); got != 0 {
		t.Fatalf("%d cards after the restart, before the answer was sent", got)
	}
	hold.Store(false)
	r.wait("answer", func() bool { return len(r.own(work, "ANSWER to card me")) == 1 })
	r.wait("card", func() bool { return cards() == 1 })
	time.Sleep(300 * time.Millisecond)
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.cards) != 1 || n.early != 0 || n.cards[0] != "card me" {
		t.Fatalf("cards %q, %d before the answer", n.cards, n.early)
	}
	if m := len(r.own(r.chatOf("control"), "Codex finished")); m != 0 {
		t.Fatalf("%d control-chat mentions besides the card", m)
	}
}

// A capacity failure after the attempt made progress for longer than the
// retry window starts a new window (08-11 spec; decision: fix the 5-minute
// window measured from the original start): the turn is retried, not
// failed with "did not run within 5 minutes".
func TestCapacityWindowRestartsAfterProgress(t *testing.T) {
	window := 400 * time.Millisecond
	r := newRig(t, func(c *Config) {
		c.Timing.CapacityRetry = window
		c.Timing.CapacityBackoff = 10 * time.Millisecond
	})
	r.ag.notes = []string{"step one done"}
	var mu sync.Mutex
	n := 0
	r.ag.outcome = func(req TurnRequest) (TurnOutcome, error) {
		mu.Lock()
		n++
		k := n
		mu.Unlock()
		switch k {
		case 1:
			return TurnOutcome{Status: StatusFailed, Capacity: true, Error: "Selected model is at capacity"}, nil
		case 2: // works longer than the window, then capacity again
			time.Sleep(2 * window)
			return TurnOutcome{Status: StatusFailed, Capacity: true, Error: "Selected model is at capacity"}, nil
		}
		return TurnOutcome{Status: StatusCompleted, Final: "DONE long progress task"}, nil
	}
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "long progress task")
	// The delivery deadline includes each retry and the final outbox send,
	// which can take longer on a shared race-test runner.
	r.waitFor("answer after capacity window reset", 30*time.Second, func() bool {
		return len(r.own(work, "DONE long progress task")) == 1 || len(r.own(work, "over capacity")) > 0
	})
	if got := len(r.own(work, "over capacity")); got != 0 {
		t.Fatalf("capacity failure after progress was not retried (%d failure notices)", got)
	}
	// Codex recorded the prompt with the first attempt: the retries
	// continue the thread instead of sending it again (owner ruling
	// 2026-11-05).
	if got, all := r.ag.calls("long progress task"), r.ag.texts(); got != 1 || len(all) != 3 || !strings.HasPrefix(all[1], recoveryPromptPrefix) || !strings.HasPrefix(all[2], recoveryPromptPrefix) {
		t.Fatalf("attempts %q, want the prompt once and then `continue` twice", all)
	}
}

// Without progress the window still runs from the first capacity error.
func TestCapacityWindowBoundsWaitingWithoutProgress(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.Timing.CapacityRetry = 300 * time.Millisecond
		c.Timing.CapacityBackoff = 10 * time.Millisecond
	})
	r.ag.outcome = func(req TurnRequest) (TurnOutcome, error) {
		return TurnOutcome{Status: StatusFailed, Capacity: true, Error: "Selected model is at capacity"}, nil
	}
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "never fits")
	r.wait("failure notice", func() bool { return len(r.own(work, "over capacity")) == 1 })
	if got, all := r.ag.calls("never fits"), r.ag.texts(); got != 1 || len(all) < 2 || !strings.HasPrefix(all[1], recoveryPromptPrefix) {
		t.Fatalf("attempts %q, want the prompt once and `continue` retries before the failure", all)
	}
	// The retry notice is Codex status, as v0.1.20's codex-status kind.
	if got := r.own(work, "at capacity right now"); len(got) != 1 || !strings.HasPrefix(got[0].Text, "🤖 ⏳ Codex status:\n") {
		t.Fatalf("capacity retry notice: %+v", got)
	}
}

// A capacity retry sends the prompt again only while Codex has never
// started the turn (turn/start refused: the prompt is not in the thread).
// Once an attempt was accepted, even one that made no progress, the
// prompt is part of the thread and every later retry sends `continue` in
// that thread, with the turn's own client id (owner ruling 2026-11-05).
func TestCapacityRetrySendsContinueOnceCodexRecordedThePrompt(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.Timing.CapacityRetry = 5 * time.Second
		c.Timing.CapacityBackoff = 10 * time.Millisecond
	})
	var mu sync.Mutex
	n := 0
	attempt := func() int { mu.Lock(); defer mu.Unlock(); n++; return n }
	capacity := TurnOutcome{Status: StatusFailed, Capacity: true, Error: "Selected model is at capacity"}
	r.ag.refuse = func(req TurnRequest) (TurnOutcome, bool) {
		mu.Lock()
		k := n + 1
		mu.Unlock()
		switch k {
		case 1, 2: // turn/start refused: nothing recorded
			attempt()
			return TurnOutcome{NotStarted: true, Status: StatusFailed, Capacity: true, Error: "Selected model is at capacity"}, true
		case 4: // refused again after an accepted attempt
			attempt()
			return TurnOutcome{NotStarted: true, Status: StatusFailed, Capacity: true, Error: "Selected model is at capacity"}, true
		}
		return TurnOutcome{}, false
	}
	r.ag.outcome = func(req TurnRequest) (TurnOutcome, error) {
		if attempt() == 3 { // accepted, failed without progress
			return capacity, nil
		}
		return TurnOutcome{Status: StatusCompleted, Final: "DONE after capacity"}, nil
	}
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "fit me in")
	r.waitFor("answer after capacity retries", 30*time.Second, func() bool {
		return len(r.own(work, "DONE after capacity")) == 1 || len(r.own(work, "over capacity")) > 0
	})
	r.ag.mu.Lock()
	runs := append([]TurnRequest(nil), r.ag.runs...)
	r.ag.mu.Unlock()
	if len(runs) != 5 {
		t.Fatalf("%d attempts, want 5: %+v", len(runs), runs)
	}
	for i, run := range runs {
		want := recoveryPromptPrefix
		if i < 3 {
			if !strings.HasPrefix(run.Text, "User message:\nfit me in") {
				t.Fatalf("attempt %d sent %q, want the prompt (Codex had not recorded it)", i+1, run.Text)
			}
		} else if !strings.HasPrefix(run.Text, recoveryPromptPrefix) || len(run.Images) != 0 {
			t.Fatalf("attempt %d sent %q (+%d images), want %q", i+1, run.Text, len(run.Images), want)
		}
		if run.TurnKey != runs[0].TurnKey {
			t.Fatalf("attempt %d has turn key %q, want the turn's own %q", i+1, run.TurnKey, runs[0].TurnKey)
		}
		if i > 0 && run.ThreadID != "thread-1" {
			t.Fatalf("attempt %d ran in thread %q, want thread-1", i+1, run.ThreadID)
		}
	}
	if got := r.own(work, "at capacity right now"); len(got) != 1 {
		t.Fatalf("%d capacity notices, want 1", len(got))
	}
	if got := r.own(work, "DONE after capacity"); len(got) != 1 {
		t.Fatalf("%d answers, want 1", len(got))
	}
}

func TestReconnectFailureRetriesWithContinue(t *testing.T) {
	r := newRig(t, func(c *Config) {
		c.Timing.CapacityRetry = 5 * time.Second
		c.Timing.CapacityBackoff = 10 * time.Millisecond
	})
	var mu sync.Mutex
	attempts := 0
	r.ag.outcome = func(req TurnRequest) (TurnOutcome, error) {
		mu.Lock()
		attempts++
		attempt := attempts
		mu.Unlock()
		if attempt == 1 {
			return TurnOutcome{Status: StatusFailed, ReconnectExhausted: true, Error: "responseStreamDisconnected"}, nil
		}
		return TurnOutcome{Status: StatusCompleted, Final: "DONE after reconnect"}, nil
	}
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "recover after a dropped connection")
	r.wait("connection retry notice", func() bool {
		return len(r.own(work, "could not reconnect after its automatic retries")) == 1
	})
	r.wait("answer", func() bool { return len(r.own(work, "DONE after reconnect")) == 1 })
	if got, all := r.ag.calls("recover after a dropped connection"), r.ag.texts(); got != 1 || len(all) != 2 || !strings.HasPrefix(all[1], recoveryPromptPrefix) {
		t.Fatalf("attempts %q, want the prompt once then `continue`", all)
	}
}

func (a *fakeAgent) RecoveryExecutorStopped(_ int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.recoveryStopped
}
