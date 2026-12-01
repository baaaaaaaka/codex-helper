package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
)

// trySteer delivers ordinary input before reserving a new-turn slot.
// Native TUI work needs no helper execution observer: the existing mirror
// owns its output. A helper execution keeps its single existing observer.
func (e *Engine) trySteer(ctx context.Context, id int64) bool {
	agent, ok := e.ag.(SteeringAgent)
	if !ok {
		return false
	}
	e.mu.Lock()
	cs := e.convs[id]
	if cs == nil || (cs.kind != store.KindWork && cs.kind != store.KindControl) || cs.state != store.ConvActive || cs.paused || e.draining() || e.stopping.Load() || !e.readyLocked(cs) {
		e.mu.Unlock()
		return false
	}
	rs := cs.running
	activeTurnID := int64(0)
	if rs != nil {
		activeTurnID = rs.turnID
	}
	if cs.steering || cs.steerCheck != nil {
		e.mu.Unlock()
		return true
	}
	if rs != nil && rs.cancelled {
		e.mu.Unlock()
		return true
	}
	thread := cs.threadID
	expected := agent.CurrentTurn(id, thread)
	if expected == "" && rs != nil && !rs.steerExpired {
		expected = rs.codexTurnID
	}
	if expected == "" {
		e.mu.Unlock()
		return rs != nil
	}
	cs.steering = true
	e.starting++
	e.mu.Unlock()
	cleanup := func() { e.mu.Lock(); cs.steering = false; e.starting--; e.mu.Unlock() }
	var tr store.Turn
	var req TurnRequest
	var questionReply bool
	got := false
	err := e.update(func(tx *store.Tx) error {
		var err error
		blocked, x := pendingSettings(tx, id, cs.kind == store.KindControl)
		if x != nil {
			return x
		}
		if blocked {
			return nil
		}
		if _, yes, x := tx.ModelSwitch(id); x != nil {
			return x
		} else if yes {
			return nil
		}
		tr, got, err = tx.NextSteer(id, activeTurnID)
		if err != nil || !got {
			return err
		}
		in, _, err := tx.Inbound(tr.InboundID)
		if err != nil {
			return err
		}
		files, err := tx.InboundFiles(in.ID)
		if err != nil {
			return err
		}
		if text := voiceFailure(in.Body, files); text != "" {
			msgs, err := e.notice(fmt.Sprintf("turn:%d:voice", tr.ID), text)
			if err != nil {
				return err
			}
			got = false
			return tx.FinishTurn(tr.ID, store.TurnFailed, "voice transcription failed", msgs)
		}
		req = TurnRequest{ConvID: id, ThreadID: thread, TurnKey: "cxp-steer-" + tr.TurnKey}
		if yes, x := tx.IsQuestionReply(in.ID); x != nil {
			return x
		} else if yes {
			questionReply = true
			origin, x := tx.QuestionInputThread(in.ID)
			if x != nil {
				return x
			}
			if origin != thread {
				got = false
				return e.rejectQuestionReply(tx, tr)
			}
			req.Text, req.Images = in.Body, nil
		} else if cs.kind == store.KindControl {
			// Control Q&A keeps its history envelope. Only native question
			// replies bypass it and may enter the running control turn.
			got = false
			return nil
		} else {
			req.Text, req.Images = codexInput(in.Body, files, e.conversationOutboundDir(id), teamsSteerSafety)
		}
		tr.TurnKey = req.TurnKey
		tr.ThreadID, tr.CodexTurnID = thread, expected
		return tx.MarkSteering(tr.ID, thread, expected)
	})
	if err != nil || !got {
		cleanup()
		e.wakeSender()
		if err != nil {
			e.logf("claim steer in %d: %v", id, err)
		}
		return false
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer func() { cleanup(); e.wakeRunner(id) }()
		if dir := e.conversationOutboundDir(id); dir != "" {
			if err := os.MkdirAll(dir, 0700); err != nil {
				e.logf("output directory of steer %d: %v", tr.ID, err)
			}
		}
		callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		err := agent.Steer(callCtx, req, expected)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, ErrSteerExpired) {
			e.mu.Lock()
			if rs != nil && cs.running == rs {
				rs.steerExpired = true
			}
			e.mu.Unlock()
			// Question replies retain their question-specific routing.
			var msgs []store.OutMsg
			if !questionReply {
				var renderErr error
				key := fmt.Sprintf("turn:%d:steer-queued", tr.ID)
				msgs, renderErr = e.notice(key, textSteerQueued)
				if renderErr != nil {
					e.logf("render queued steer %d: %v", tr.ID, renderErr)
				}
			}
			// Commit the fallback and its notice together.
			if err = e.persist(ctx, "release steer", func(tx *store.Tx) error {
				if err := tx.Unsteer(tr.ID, !questionReply); err != nil {
					return err
				}
				_, err := tx.Enqueue(id, msgs)
				return err
			}); err != nil {
				e.logf("release steer %d: %v", tr.ID, err)
			} else if len(msgs) > 0 {
				e.wakeSender()
			}
			return
		}
		var rejected *InputRejected
		if errors.As(err, &rejected) {
			if x := e.persist(ctx, "record rejected steer", func(tx *store.Tx) error {
				msgs, x := e.notice(fmt.Sprintf("turn:%d:rejected", tr.ID), "Codex did not accept the additional input: "+userError(rejected.Reason))
				if x != nil {
					return x
				}
				return tx.FinishTurn(tr.ID, store.TurnNotStarted, rejected.Reason, msgs)
			}); x != nil {
				e.logf("record rejected steer %d: %v", tr.ID, x)
			}
			e.wakeSender()
			return
		}
		if err != nil {
			e.logf("steer %d outcome unknown: %v", tr.ID, err)
			e.startSteerCheck(ctx, cs, tr, false)
			return
		}
		// The row records delivery; its execution's existing observer or the
		// history mirror publishes the answer. Never publish it a second time.
		if err = e.persist(ctx, "record steer delivery", func(tx *store.Tx) error {
			if err := tx.MarkRunning(tr.ID, expected); err != nil {
				return err
			}
			return tx.FinishTurn(tr.ID, store.TurnCompleted, "", nil)
		}); err != nil {
			e.logf("record steer %d: %v", tr.ID, err)
		}
	}()
	return true
}

const legacySteerPause = "steer outcome unknown"

// A starting steer is itself a durable scheduling barrier. A separate check
// can wait for native evidence without holding an execution slot or pausing
// admission of later messages.
func (e *Engine) startSteerCheck(ctx context.Context, cs *convState, tr store.Turn, startup bool) {
	e.mu.Lock()
	if cs.steerCheck != nil {
		e.mu.Unlock()
		return
	}
	check := make(chan struct{}, 1)
	cs.steerCheck = check
	e.mu.Unlock()
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer func() {
			e.mu.Lock()
			cs.steerCheck = nil
			delete(e.orphans, tr.ID)
			e.mu.Unlock()
			e.wakeRunner(cs.id)
		}()
		if startup && !e.awaitFirstRead(ctx, cs) {
			return
		}
		for attempt := 0; ctx.Err() == nil; attempt++ {
			probe, cancel := context.WithTimeout(ctx, 10*time.Second)
			var deliveredTurn string
			var terminal bool
			var err error
			if observer, ok := e.ag.(SteerObserver); ok {
				deliveredTurn, terminal, err = observer.ObserveSteer(probe, cs.id, tr.ThreadID, tr.TurnKey, tr.CodexTurnID)
			} else {
				var found TurnOutcome
				var delivered bool
				found, delivered, err = e.ag.Lookup(probe, cs.id, tr.ThreadID, tr.TurnKey)
				if delivered {
					deliveredTurn = found.CodexTurnID
				}
			}
			cancel()
			if err != nil && (attempt < 3 || attempt%30 == 0) {
				e.logf("check additional input %d: %v", tr.ID, err)
			}
			if err == nil && (deliveredTurn != "" || terminal || e.previousExecutorStopped(cs.id)) {
				e.settleSteerCheck(ctx, cs, tr, deliveredTurn)
				return
			}
			delay := min(time.Second<<min(attempt, 4), 10*time.Second)
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-check:
			case <-ctx.Done():
			}
			timer.Stop()
		}
	}()
}

func (e *Engine) settleSteerCheck(ctx context.Context, cs *convState, tr store.Turn, deliveredTurn string) {
	const unconfirmed = "Codex ended the previous request. The helper could not confirm whether it received your additional input. Later queued requests can continue."
	releasedLegacyPause := false
	err := e.persist(ctx, "settle additional input", func(tx *store.Tx) error {
		releasedLegacyPause = false
		current, ok, err := tx.Turn(tr.ID)
		if err != nil || !ok || current.State != store.TurnStarting || !current.Steering || current.TurnKey != tr.TurnKey {
			return err
		}
		state, reason := store.TurnCompleted, ""
		var msgs []store.OutMsg
		if deliveredTurn == "" {
			state, reason = store.TurnInterrupted, "additional input delivery unconfirmed"
			msgs, err = e.notice(fmt.Sprintf("turn:%d:steer-unconfirmed", tr.ID), unconfirmed)
			if err != nil {
				return err
			}
		}
		if deliveredTurn != "" && current.CodexTurnID != deliveredTurn {
			if err := tx.MarkRunning(tr.ID, deliveredTurn); err != nil {
				return err
			}
		}
		if err := tx.FinishTurn(tr.ID, state, reason, msgs); err != nil {
			return err
		}
		conv, ok, err := tx.Conversation(cs.id)
		if err != nil || !ok || conv.PausedReason != legacySteerPause {
			return err
		}
		_, err = tx.UnpauseDiscardHeld(cs.id)
		releasedLegacyPause = err == nil
		return err
	})
	if err != nil {
		e.logf("settle additional input %d: %v", tr.ID, err)
		return
	}
	e.wakeSender()
	if releasedLegacyPause {
		e.mu.Lock()
		cs.paused = false
		e.mu.Unlock()
	}
}
