package engine

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
)

type steerAgent struct {
	*fakeAgent
	smu                 sync.Mutex
	inputs              []TurnRequest
	reject              bool
	current             string
	targets             []string
	failure             error
	delivered, terminal bool
	probes              int
	approval            bool
}

func (a *steerAgent) Steer(_ context.Context, r TurnRequest, expected string) error {
	a.smu.Lock()
	defer a.smu.Unlock()
	a.inputs = append(a.inputs, r)
	a.targets = append(a.targets, expected)
	if a.failure != nil {
		return a.failure
	}
	if a.reject {
		return ErrSteerExpired
	}
	return nil
}
func (a *steerAgent) ObserveSteer(_ context.Context, _ int64, _, _, _ string) (string, bool, error) {
	a.smu.Lock()
	defer a.smu.Unlock()
	a.probes++
	if a.delivered {
		return "native-active", false, nil
	}
	return "", a.terminal, nil
}

func (a *steerAgent) ApprovalWait(int64, string, string) (bool, bool) {
	a.smu.Lock()
	defer a.smu.Unlock()
	return a.approval, false
}

func (a *steerAgent) count() int { a.smu.Lock(); defer a.smu.Unlock(); return len(a.inputs) }

func TestOrdinaryInputSteersWithoutAnotherTurnSlot(t *testing.T) {
	a := &steerAgent{fakeAgent: newAgent()}
	release := make(chan struct{})
	a.block["first work"] = release
	r := newRig(t, func(c *Config) { c.Agent = a; c.Turns = 1; c.FilesDir = t.TempDir() })
	r.ag = a.fakeAgent
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "first work")
	r.wait("first execution", func() bool { return len(a.runLog()) == 1 })
	r.ch.PostUser(work, "helper queue queued work")
	body := "change direction\n" + teamsRequestSafety
	r.ch.PostUser(work, body)
	r.wait("steer at full concurrency", func() bool { return a.count() == 1 })
	if len(a.runLog()) != 1 {
		t.Fatal("steer created another execution")
	}
	a.smu.Lock()
	prompt := a.inputs[0].Text
	a.smu.Unlock()
	user, instructions, ok := strings.Cut(prompt, "\n\nTeams helper safety:\n")
	if !ok || user != "User message:\n"+body || !strings.Contains(instructions, teamsSteerSafety) || strings.Contains(instructions, teamsRequestSafety) {
		t.Fatalf("steer changed the user message or kept the new-task rule:\n%s", prompt)
	}
	const directoryLead = "write them under this local directory:\n"
	_, rst, ok := strings.Cut(a.runLog()[0].Text, directoryLead)
	ownerRoot, _, _ := strings.Cut(rst, "\n")
	if !ok || ownerRoot == "" {
		t.Fatal("first request has no artifact directory")
	}
	if !strings.Contains(instructions, ownerRoot) {
		t.Fatal("steer changed the active execution's artifact directory")
	}
	close(release)
	r.wait("queued execution", func() bool { return len(a.runLog()) == 2 })
	runs := a.runLog()
	if !runs[1].Queue || strings.Contains(runs[1].Text, "helper queue") || !strings.Contains(runs[1].Text, "queued work") {
		t.Fatalf("queued request: %+v", runs[1])
	}
	r.wait("one answer per execution", func() bool { return len(r.own(work, "ANSWER to queued work")) == 1 })
	if len(r.own(work, "It is queued for a later turn")) != 0 {
		t.Fatal("successful steer reported a fallback")
	}
}

func TestExpiredSteerBecomesNewTurnWithoutReplay(t *testing.T) {
	a := &steerAgent{fakeAgent: newAgent(), reject: true}
	release := make(chan struct{})
	a.block["first work"] = release
	r := newRig(t, func(c *Config) { c.Agent = a; c.Turns = 1 })
	r.ag = a.fakeAgent
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "first work")
	r.wait("running", func() bool { return len(a.runLog()) == 1 })
	r.ch.PostUser(work, "after boundary")
	r.wait("queued notice before the original turn ends", func() bool {
		return len(r.own(work, "It is queued for a later turn")) == 1
	})
	if a.count() != 1 || len(a.runLog()) != 1 {
		t.Fatal("the rejected input was submitted again while the original turn was running")
	}
	turns, err := r.st.OpenTurns()
	if err != nil || len(turns) != 2 || turns[1].State != store.TurnQueued || !turns[1].Queue {
		t.Fatalf("fallback was not stored as a separate queued task: %v, %v", turns, err)
	}
	// A different native turn can become visible before the queue drains.
	// The fallback must remain a separate task rather than steer into it.
	a.smu.Lock()
	a.current = "next-native-turn"
	a.smu.Unlock()
	close(release)
	r.wait("new answer", func() bool { return len(r.own(work, "ANSWER to after boundary")) == 1 })
	runs := a.runLog()
	if a.count() != 1 || len(runs) != 2 || !runs[1].Queue || len(r.own(work, "It is queued for a later turn")) != 1 {
		t.Fatal("the request did not start once after a single fallback notice")
	}
}

func TestExpiredSteerRetriesAtomicFallbackAfterOutboxWriteFailure(t *testing.T) {
	a := &steerAgent{fakeAgent: newAgent(), reject: true}
	release := make(chan struct{})
	a.block["first work"] = release
	r := newSharedRig(t, func(c *Config) { c.Agent = a; c.Turns = 1 })
	r.ag = a.fakeAgent
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "first work")
	r.wait("running", func() bool { return len(a.runLog()) == 1 })

	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(r.path)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(t.Context(), `CREATE TRIGGER fail_steer_notice BEFORE INSERT ON outbox
WHEN NEW.delivery_key GLOB 'turn:*:steer-queued:*'
BEGIN SELECT RAISE(ABORT, 'injected fallback notice failure'); END`); err != nil {
		t.Fatal(err)
	}
	r.ch.PostUser(work, "data to requeue")
	r.wait("fallback transaction hit the injected failure", func() bool {
		r.logMu.Lock()
		defer r.logMu.Unlock()
		return strings.Contains(r.log.String(), "injected fallback notice failure")
	})
	turns, err := r.st.OpenTurns()
	if err != nil || len(turns) != 2 || turns[1].State != store.TurnStarting || !turns[1].Steering {
		t.Fatalf("the failed notice write did not roll back the queue change: %v, %v", turns, err)
	}
	if _, err := db.ExecContext(t.Context(), "DROP TRIGGER fail_steer_notice"); err != nil {
		t.Fatal(err)
	}
	r.wait("fallback notice after storage recovery", func() bool {
		return len(r.own(work, "It is queued for a later turn")) == 1
	})
	close(release)
	r.wait("fallback answer", func() bool { return len(r.own(work, "ANSWER to data to requeue")) == 1 })
	if a.count() != 1 || len(a.runLog()) != 2 || len(r.own(work, "It is queued for a later turn")) != 1 {
		t.Fatal("a local retry duplicated the steer, execution, or notice")
	}
}

func TestExplicitQueueKeepsCommandTextOpaque(t *testing.T) {
	r := newRig(t)
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "helper queue helper cancel all")
	r.wait("opaque queued input", func() bool { return len(r.ag.runLog()) == 1 })
	run := r.ag.runLog()[0]
	if !run.Queue || !strings.Contains(run.Text, "helper cancel all") {
		t.Fatalf("%+v", run)
	}
	// The same body in different submission modes must not be body-deduplicated.
	r.ch.PostUser(work, "helper cancel all")
	r.wait("command answered", func() bool { return len(r.own(work, "Nothing")) > 0 || len(r.own(work, "cancel")) > 0 })
}

func (a *fakeAgent) runLog() []TurnRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]TurnRequest(nil), a.runs...)
}

func (a *steerAgent) CurrentTurn(int64, string) string {
	a.smu.Lock()
	defer a.smu.Unlock()
	return a.current
}

// Neither external execution nor waiting for a native queued input should
// consume an extra helper execution just to append an ordinary user message.
func TestOrdinaryInputTargetsNativeTurnWithOrWithoutQueuedObserver(t *testing.T) {
	for _, queue := range []bool{false, true} {
		t.Run(map[bool]string{false: "external-only", true: "queue-awaiting-dispatch"}[queue], func(t *testing.T) {
			a := &steerAgent{fakeAgent: newAgent()}
			release := make(chan struct{})
			a.block["later task"] = release
			r := newRig(t, func(c *Config) { c.Agent = a; c.Turns = 1; c.FilesDir = t.TempDir() })
			r.ag = a.fakeAgent
			work := r.newWork(t.TempDir())
			r.ch.PostUser(work, "seed")
			r.wait("seed completed", func() bool { return len(r.own(work, "ANSWER to seed")) == 1 })
			a.smu.Lock()
			a.current = "native-active"
			a.smu.Unlock()
			if queue {
				r.ch.PostUser(work, "helper queue later task")
				r.wait("queued observer", func() bool { return len(a.runLog()) == 2 })
			}
			r.ch.PostUser(work, "additional direction")
			r.wait("input delivered", func() bool { return a.count() == 1 })
			a.smu.Lock()
			target, prompt := a.targets[0], a.inputs[0].Text
			a.smu.Unlock()
			const directoryLead = "write them under this local directory:\n"
			_, rest, ok := strings.Cut(a.runLog()[0].Text, directoryLead)
			dir, _, _ := strings.Cut(rest, "\n")
			if !ok || dir == "" || !strings.Contains(prompt, directoryLead+dir+"\n") ||
				!strings.Contains(prompt, `"version":2`) {
				t.Fatal("steer into native turn lost the original conversation directory or manifest version")
			}
			if target != "native-active" {
				t.Fatalf("wrong target %q", target)
			}
			want := 1
			if queue {
				want = 2
			}
			if len(a.runLog()) != want {
				t.Fatal("additional input created an execution")
			}
			a.smu.Lock()
			a.current = ""
			a.smu.Unlock()
			close(release)
		})
	}
}

func TestUncertainSteerRecoversWithoutReplay(t *testing.T) {
	for _, delivered := range []bool{true, false} {
		t.Run(map[bool]string{true: "confirmed", false: "unconfirmed"}[delivered], func(t *testing.T) {
			a := &steerAgent{fakeAgent: newAgent(), failure: errors.New("connection lost after write")}
			r := newSharedRig(t, func(c *Config) {
				c.Agent = a
				c.Timing.QueueReminder, c.Timing.Maintenance = 200*time.Millisecond, 40*time.Millisecond
			})
			r.ag = a.fakeAgent
			work := r.newWork(t.TempDir())
			r.ch.PostUser(work, "seed")
			r.wait("seed", func() bool { return len(r.own(work, "ANSWER to seed")) == 1 })
			a.smu.Lock()
			a.current = "native-active"
			a.smu.Unlock()
			r.ch.PostUser(work, "uncertain input")
			a.waitForSteerProbe(r)
			r.ch.PostUser(work, "helper queue following request")
			r.ch.PostUser(work, "helper unpause")
			r.wait("manual probe feedback", func() bool {
				return len(r.own(work, "checking whether Codex received the additional input")) == 1
			})
			r.wait("specific queue reminder", func() bool {
				return len(r.own(work, "checking whether Codex received earlier additional input")) >= 1
			})
			if len(a.runLog()) != 1 {
				t.Fatal("a request ran before reconciliation")
			}
			if !delivered {
				db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(r.path)+"?_pragma=busy_timeout(5000)")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if _, err := db.ExecContext(t.Context(), `CREATE TRIGGER fail_steer_settlement BEFORE INSERT ON outbox
WHEN NEW.delivery_key GLOB 'turn:*:steer-unconfirmed:*'
BEGIN SELECT RAISE(ABORT, 'injected settlement failure'); END`); err != nil {
					t.Fatal(err)
				}
				a.smu.Lock()
				a.terminal = true
				a.smu.Unlock()
				r.wait("settlement hit injected failure", func() bool {
					r.logMu.Lock()
					defer r.logMu.Unlock()
					return strings.Contains(r.log.String(), "injected settlement failure")
				})
				turns, err := r.st.OpenTurns()
				if err != nil || len(turns) != 2 || turns[0].State != store.TurnStarting || turns[0].CodexTurnID != "native-active" {
					t.Fatalf("failed settlement did not retain target and queue: %v, %v", turns, err)
				}
				if _, err := db.ExecContext(t.Context(), "DROP TRIGGER fail_steer_settlement"); err != nil {
					t.Fatal(err)
				}
			} else {
				a.smu.Lock()
				a.delivered = true
				a.smu.Unlock()
			}
			r.wait("following request runs automatically", func() bool {
				return len(r.own(work, "ANSWER to following request")) == 1
			})
			wantNotices := 1
			if delivered {
				wantNotices = 0
			}
			if a.count() != 1 || len(a.runLog()) != 2 ||
				len(r.own(work, "could not confirm whether it received your additional input")) != wantNotices {
				t.Fatal("reconciliation replayed input, duplicated a notice, or reported a false outcome")
			}
		})
	}
}

func (a *steerAgent) waitForSteerProbe(r *rig) {
	r.wait("steer RPC attempted", func() bool {
		a.smu.Lock()
		defer a.smu.Unlock()
		return a.probes > 0
	})
}

func TestUncertainSteerRecoversAtStartup(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "target-persisted", true: "legacy-pause"}[legacy], func(t *testing.T) {
			a := &steerAgent{fakeAgent: newAgent(), failure: errors.New("connection lost after write")}
			r := newSharedRig(t, func(c *Config) { c.Agent = a })
			r.ag = a.fakeAgent
			work := r.newWork(t.TempDir())
			r.ch.PostUser(work, "seed")
			r.wait("seed", func() bool { return len(r.own(work, "ANSWER to seed")) == 1 })
			a.smu.Lock()
			a.current = "native-active"
			a.smu.Unlock()
			r.ch.PostUser(work, "uncertain input")
			a.waitForSteerProbe(r)
			r.ch.PostUser(work, "helper queue following request")
			r.wait("following request queued", func() bool {
				rows, err := r.st.OpenTurns()
				return err == nil && len(rows) == 2
			})
			if legacy {
				rows, _ := r.st.OpenTurns()
				if err := r.st.Update(func(tx *store.Tx) error {
					return tx.Pause(rows[0].ConvID, legacySteerPause)
				}); err != nil {
					t.Fatal(err)
				}
				db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(r.path)+"?_pragma=busy_timeout(5000)")
				if err != nil {
					t.Fatal(err)
				}
				_, err = db.ExecContext(t.Context(), "UPDATE turns SET codex_turn_id=NULL WHERE id=?", rows[0].ID)
				db.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			r.stop()
			a.smu.Lock()
			a.current = ""
			a.terminal = true
			a.smu.Unlock()
			r.start()
			r.wait("following request after startup", func() bool { return len(r.own(work, "ANSWER to following request")) == 1 })
			if a.count() != 1 || len(a.runLog()) != 2 ||
				len(r.own(work, "could not confirm whether it received your additional input")) != 1 {
				t.Fatal("startup reconciliation replayed input or duplicated its notice")
			}
		})
	}
}
