package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
)

// runActivityLocked describes the current helper-owned turn using the same
// clock and thresholds as its silence notices. The caller holds e.mu.
func (e *Engine) runActivityLocked(cs *convState) string {
	rs := cs.running
	if rs == nil || rs.cancelled || rs.switching {
		return ""
	}
	if e.questionWaiting[cs.id] {
		return "Waiting for your response."
	}
	now := e.now()
	if now.Before(rs.waitUntil) {
		return "Waiting for a scheduled tool."
	}
	last := rs.lastEvent.Load()
	if last <= 0 {
		return ""
	}
	quiet := now.Sub(fromMS(max(last, ms(rs.waitUntil))))
	if rs.waitID == "" && e.t.SilenceStuck > 0 && quiet >= e.t.SilenceStuck {
		return "No Codex activity for " + quietDuration(quiet) + ". It may be stuck."
	}
	hint := e.t.SilenceHint
	if rs.waitID != "" && hint <= 0 {
		hint = e.t.SilenceStuck
	}
	if hint > 0 && quiet >= hint {
		return "No Codex activity for " + quietDuration(quiet) + "."
	}
	return ""
}

// watchSilence posts the R-19 hints while a turn's Codex stays silent. It
// never stops the turn (F-TRN-18, v0.1.20 parity: "I will not retry
// automatically"; only the user's `helper cancel running` stops it). The
// returned func ends the watch.
func (e *Engine) watchSilence(ctx context.Context, cs *convState, tr store.Turn, rs *runState) func() {
	every := time.Duration(0)
	for _, d := range []time.Duration{e.t.SilenceHint, e.t.SilenceStuck} {
		if d > 0 && (every == 0 || d < every) {
			every = d
		}
	}
	if every == 0 {
		return func() {}
	}
	every /= 10
	if every < e.t.Tick {
		every = e.t.Tick
	}
	stop := make(chan struct{})
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		tick := time.NewTicker(every)
		defer tick.Stop()
		activityEpisode := rs.lastEvent.Load()
		var lastHint time.Time
		hints := 0
		stuck := false
		waitHint := false
		for {
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			now := e.now()
			e.mu.Lock()
			waiting := e.questionWaiting[cs.id]
			waitUntil, waitID := rs.waitUntil, rs.waitID
			last := rs.lastEvent.Load()
			e.mu.Unlock()
			if !waitUntil.IsZero() {
				if now.Before(waitUntil) {
					continue
				}
				if ms(waitUntil) > last {
					last = ms(waitUntil)
				}
			}
			if waiting {
				last = ms(now)
				rs.lastEvent.Store(last)
			}
			if last != activityEpisode {
				activityEpisode, lastHint, hints, stuck = last, time.Time{}, 0, false
			}
			quiet := now.Sub(fromMS(last))
			// Only explicit native waits use the quieter policy. Ordinary turns
			// retain the existing repeated hints, wording and thresholds.
			if waitID != "" {
				after := e.t.SilenceHint
				if after <= 0 {
					after = e.t.SilenceStuck
				}
				if !waitHint && after > 0 && quiet >= after {
					pending, err := e.st.PendingProgress(cs.id)
					if err != nil || pending {
						continue
					}
					waitHint = e.silenceNoticeForWaitState(cs, rs, waitID, waitUntil, fmt.Sprintf("turn:%d:wait-silence", tr.ID), "This run has not reported a result. You can keep waiting, or send `helper cancel running` to stop this run.")
				}
				continue
			}
			regularDue := e.t.SilenceHint > 0 && quiet >= e.t.SilenceHint && (hints == 0 || (e.t.SilenceRepeat > 0 && now.Sub(lastHint) >= e.t.SilenceRepeat))
			// Keep the standalone stuck threshold when regular hints or their
			// repeat cadence are disabled. Otherwise stuck wording uses the next
			// regular send, which gives the default schedule its ~17-minute time.
			stuckDue := e.t.SilenceStuck > 0 && quiet >= e.t.SilenceStuck && !stuck &&
				(e.t.SilenceHint <= 0 || e.t.SilenceRepeat <= 0 || hints == 0)
			if !regularDue && !stuckDue {
				continue
			}
			// Do not add periodic hints behind undelivered substantive output.
			pending, err := e.st.PendingProgress(cs.id)
			if err != nil || pending {
				continue
			}
			if e.silenceNoticeForWaitState(cs, rs, waitID, waitUntil, fmt.Sprintf("turn:%d:silence:%d:%d", tr.ID, activityEpisode, hints+1), textSilence(quiet, e.t.SilenceCancelHint, e.t.SilenceStuck)) {
				lastHint = now
				hints++
				if e.t.SilenceStuck > 0 && quiet >= e.t.SilenceStuck {
					stuck = true
				}
			}
		}
	}()
	return func() { close(stop) }
}

// Commit a silence notice only if the wait state used to choose it is still
// current. nativeWait uses the same per-turn lock, so a transition cannot
// overtake this check while the notice is being committed.
func (e *Engine) silenceNoticeForWaitState(cs *convState, rs *runState, waitID string, waitUntil time.Time, key, text string) bool {
	rs.silenceMu.Lock()
	defer rs.silenceMu.Unlock()
	e.mu.Lock()
	valid := e.convs[cs.id] == cs && cs.running == rs && !rs.cancelled && !rs.switching &&
		!e.questionWaiting[cs.id] && rs.waitID == waitID && rs.waitUntil.Equal(waitUntil)
	e.mu.Unlock()
	return valid && e.silenceNotice(cs.id, key, text)
}

func (e *Engine) silenceNotice(conv int64, key, text string) bool {
	if conv == e.inboxID {
		return true // the inbox carries protocol records only
	}
	if err := e.update(func(tx *store.Tx) error { return e.enqueueStatus(tx, conv, key, text) }); err != nil {
		e.logf("silence hint in %d: %v", conv, err)
		return false
	}
	e.wakeSender()
	return true
}

// remindQueued posts a reminder for every turn still queued after each
// QueueReminder period (R-35).
func (e *Engine) remindQueued() {
	if e.t.QueueReminder <= 0 {
		return
	}
	turns, err := e.st.OpenTurns()
	if err != nil {
		e.logf("queue reminders: %v", err)
		return
	}
	now := e.now()
	open := map[int64]bool{}
	for _, tr := range turns {
		open[tr.ID] = true
		if tr.State != store.TurnQueued || tr.QueuedAt == 0 {
			continue
		}
		waited := now.Sub(fromMS(tr.QueuedAt))
		n := int(waited / e.t.QueueReminder)
		cs := e.conv(tr.ConvID)
		if n < 1 || cs == nil || tr.ConvID == e.inboxID {
			continue
		}
		e.mu.Lock()
		posted := e.reminded[tr.ID]
		e.mu.Unlock()
		if posted >= n {
			continue
		}
		var eligible bool
		check := func(tx *store.Tx) (string, error) {
			reason, err := e.queueWait(tx, tr)
			if err != nil || reason == "" || (reason == "paused" && posted >= 1) {
				return "", err
			}
			pending, err := tx.PendingQueueReminder(tr.ConvID, tr.ID)
			if err != nil || pending {
				return "", err
			}
			return reason, nil
		}
		if err := e.st.Read(func(tx *store.Tx) error {
			reason, err := check(tx)
			eligible = reason != ""
			return err
		}); err != nil {
			e.logf("check queue reminder in %d: %v", tr.ConvID, err)
			continue
		}
		if !eligible {
			continue
		}
		var enqueued bool
		err := e.update(func(tx *store.Tx) error {
			reason, err := check(tx)
			if err != nil || reason == "" {
				return err
			}
			in, _, err := tx.Inbound(tr.InboundID)
			if err != nil {
				return err
			}
			key := fmt.Sprintf("turn:%d:waiting:%d:%s", tr.ID, n, reason)
			if err := e.enqueueNotice(tx, tr.ConvID, key, textStillQueued(in.Body, waited, reason)); err != nil {
				return err
			}
			enqueued = true
			return nil
		})
		if err != nil {
			e.logf("queue reminder in %d: %v", tr.ConvID, err)
			continue
		}
		if !enqueued {
			continue
		}
		e.mu.Lock()
		e.reminded[tr.ID] = n
		e.mu.Unlock()
		e.wakeSender()
	}
	e.mu.Lock()
	for id := range e.reminded {
		if !open[id] {
			delete(e.reminded, id)
		}
	}
	e.mu.Unlock()
}

// queueWait determines the current blocker using the same snapshot as the
// enqueue or send. Approval state is observed from native request events.
func (e *Engine) queueWait(tx *store.Tx, tr store.Turn) (string, error) {
	current, ok, err := tx.Turn(tr.ID)
	if err != nil || !ok || current.State != store.TurnQueued {
		return "", err
	}
	e.mu.Lock()
	cs := e.convs[tr.ConvID]
	if cs == nil {
		e.mu.Unlock()
		return "", nil
	}
	running, paused, checking := cs.running != nil, cs.paused, cs.steerCheck != nil
	thread, turn := cs.threadID, ""
	if running {
		turn = cs.running.codexTurnID
	}
	e.mu.Unlock()
	if checking {
		return "steer", nil
	}
	if a, ok := e.ag.(interface {
		ApprovalWait(int64, string, string) (bool, bool)
	}); ok && thread != "" {
		waiting, unconfirmed := a.ApprovalWait(tr.ConvID, thread, turn)
		if unconfirmed {
			return "approval-unconfirmed", nil
		}
		if waiting {
			return "approval", nil
		}
	}
	if paused {
		return "paused", nil
	}
	if running {
		return "running", nil
	}
	_, state, err := tx.QueueHead(tr.ConvID)
	if state == store.QueueWaitingDelivery {
		return "delivery", err
	}
	return "", err
}

func (e *Engine) queueReminderSendable(tx *store.Tx, row store.Outbox) (valid bool, err error) {
	parts := strings.Split(row.DeliveryKey, ":")
	if len(parts) < 5 || parts[0] != "turn" || parts[2] != "waiting" {
		return true, nil
	}
	if len(parts) == 5 {
		return false, nil // a legacy reminder carries no blocker to verify
	}
	id, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return false, nil
	}
	reason, err := e.queueWait(tx, store.Turn{ID: id, ConvID: row.ConvID})
	return reason != "" && parts[4] == reason, err
}

// Texts of R-19 (v0.1.20 codexIdleStatusMessage + codexIdleStatusCancelHint
// and codexSuspectedStuckMessage, B:92-99).
const textSilent = "Still working. No new Codex update yet."

const textSilenceCancel = "This is taking longer than usual. To stop the running request, send `helper cancel running` in this chat."

func textSilence(quiet, cancelHintAfter, stuckAfter time.Duration) string {
	if stuckAfter > 0 && quiet >= stuckAfter {
		return textStuck(quiet)
	}
	if cancelHintAfter > 0 && quiet >= cancelHintAfter {
		return textSilent + "\n\n" + textSilenceCancel
	}
	return textSilent
}

func textStuck(quiet time.Duration) string {
	return "Codex has not produced any update for " + quietDuration(quiet) + ". It may be stuck.\n\nI will not retry automatically. To stop the running request, send `helper cancel running` in this chat."
}

// quietDuration is v0.1.20's formatCodexQuietDuration (B:12065).
func quietDuration(d time.Duration) string {
	r := d.Round(time.Minute)
	if r < time.Minute {
		return "less than 1m"
	}
	return strings.TrimSuffix(r.String(), "0s")
}

// textQueuedAck acknowledges a request that waits behind another one in
// the same chat (owner ruling 2026-11-05: short, says when it runs and how
// to cancel it). isRunning reports whether a request of the chat runs (or
// waits for Codex capacity), running is its prompt ("" if unknown, as for
// an attachment-only request), ahead the number of other queued requests
// before this one. `helper cancel` cancels the newest queued request (this
// one, until another arrives); `helper cancel running` interrupts the
// running one.
func textQueuedAck(running string, isRunning bool, ahead int) string {
	head := "⏳ **Queued.** Your request will run after the current one finishes"
	if !isRunning {
		head = "⏳ **Queued.** Your request will run when the current work in this chat finishes"
	}
	switch {
	case ahead == 1:
		head += ", behind 1 other queued request"
	case ahead > 1:
		head += fmt.Sprintf(", behind %d other queued requests", ahead)
	}
	lines := []string{head + "."}
	cancel := "To cancel it: `helper cancel` (cancels the newest queued request)."
	if p := promptLine(running); isRunning && p != "" {
		lines = append(lines, "", "**Running now:** "+p)
	}
	if isRunning {
		cancel += " To interrupt the running one: `helper cancel running`."
	}
	lines = append(lines, "", cancel)
	return strings.Join(lines, "\n")
}

// promptLine is a prompt on one line as v0.1.20 listed it: at most 180
// characters, backquotes made plain quotes.
func promptLine(p string) string {
	p = strings.ReplaceAll(strings.Join(strings.Fields(p), " "), "`", "'")
	if r := []rune(p); len(r) > 180 {
		p = strings.TrimSpace(string(r[:179])) + "…"
	}
	return p
}

// textStartingBatch is the one notice when one or more queued requests start.
func textStartingBatch(quoted []string) string {
	if len(quoted) == 0 {
		return ""
	}
	const show = 9
	var b strings.Builder
	fmt.Fprintf(&b, "▶️ **Next to run**\n%s", quoted[0])
	if len(quoted) == 1 {
		return b.String()
	}
	remaining := len(quoted) - 1
	fmt.Fprintf(&b, "\n\n---\n\n⏳ **Still queued (%d)**", remaining)
	for i, q := range quoted[1:] {
		if i == show {
			fmt.Fprintf(&b, "\n…and %d more.", remaining-show)
			break
		}
		fmt.Fprintf(&b, "\n%d. %s", i+1, q)
	}
	return b.String()
}

func textStillQueued(prompt string, waited time.Duration, wait string) string {
	reason := "An earlier request in this chat is still running."
	switch wait {
	case "approval":
		reason = "Codex is waiting for approval in its terminal."
	case "approval-unconfirmed":
		reason = "The helper could not confirm delivery of an approval response to Codex."
	case "steer":
		reason = "The helper is checking whether Codex received earlier additional input."
	case "delivery":
		reason = "The helper is still delivering messages from an earlier request to this chat."
	case "paused":
		reason = "This chat is paused; `helper unpause` resumes it."
	}
	return "⏳ Still waiting (queued for " + minutes(waited) + "): " + quotePrompt(prompt) + "\n\n" + reason +
		" It runs after this clears. If this looks stale, send `helper status` here. To drop the last queued request, send `helper cancel last`."
}

// quotePrompt is a short one-line quote of the owner's prompt.
func quotePrompt(s string) string {
	s = clipText(strings.Join(strings.Fields(s), " "), 80)
	if s == "" {
		return "(attachments only)"
	}
	return "“" + s + "”"
}

// minutes renders a duration for chat text ("7 min"; seconds below one
// minute).
func minutes(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%d s", int(d.Round(time.Second)/time.Second))
	}
	return fmt.Sprintf("%d min", int(d.Round(time.Minute)/time.Minute))
}
