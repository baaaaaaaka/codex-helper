package engine

import (
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/channel"
	"github.com/baaaaaaaka/codex-helper/internal/channel/channeltest"
	"github.com/baaaaaaaka/codex-helper/internal/core/store"
)

func TestQueueReminderDuringEarlierDeliveryBackoff(t *testing.T) {
	var fail, attempted atomic.Bool
	fail.Store(true)
	r := newRig(t, func(c *Config) {
		c.Timing.QueueReminder, c.Timing.Maintenance = 150*time.Millisecond, 40*time.Millisecond
		c.Timing.MaxBackoff, c.Timing.ChatRate = time.Second, 20*time.Millisecond
		c.Channel.(*channeltest.Fake).SendFault = func(_ string, p channel.Part) (bool, error) {
			if fail.Load() && strings.Contains(p.Body, "ANSWER to earlier request") {
				attempted.Store(true)
				return false, &channel.Rejected{Err: errors.New("injected delivery rejection")}
			}
			return false, nil
		}
	})
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "earlier request")
	r.wait("earlier reply was rejected transiently", attempted.Load)
	r.ch.PostUser(work, "helper queue following request")
	r.wait("delivery reminder", func() bool {
		return len(r.own(work, "still delivering messages from an earlier request")) > 0
	})
	if r.ag.calls("following request") != 0 || len(r.own(work, "ANSWER to earlier request")) != 0 {
		t.Fatal("later execution bypassed earlier delivery")
	}
	fail.Store(false)
	r.wait("both requests finish", func() bool {
		return len(r.own(work, "ANSWER to earlier request")) == 1 &&
			len(r.own(work, "ANSWER to following request")) == 1
	})
}

func TestQueueReminderDropsStaleApprovalBeforeSend(t *testing.T) {
	a := &steerAgent{fakeAgent: newAgent(), approval: true}
	release := make(chan struct{})
	a.block["waiting for review"] = release
	r := newRig(t, func(c *Config) {
		c.Agent = a
		c.Timing.ChatRate = 20 * time.Millisecond
		c.Timing.QueueReminder, c.Timing.Maintenance = 150*time.Millisecond, 40*time.Millisecond
	})
	r.ag = a.fakeAgent
	work := r.newWork(t.TempDir())
	r.ch.PostUser(work, "waiting for review")
	r.wait("approval owner running", func() bool { return a.calls("waiting for review") == 1 })
	r.ch.PostUser(work, "helper queue later")
	r.wait("approval reminder", func() bool { return len(r.own(work, "waiting for approval in its terminal")) > 0 })
	a.smu.Lock()
	a.approval = false
	a.smu.Unlock()
	convs, err := r.st.Conversations()
	if err != nil {
		t.Fatal(err)
	}
	var convID int64
	for _, c := range convs {
		if c.ExtChatID == work {
			convID = c.ID
			break
		}
	}
	var staleID int64
	if err := r.st.Update(func(tx *store.Tx) error {
		turns, err := tx.OpenTurnsOf(convID)
		if err != nil {
			return err
		}
		if len(turns) != 2 {
			t.Fatalf("expected one running and one queued turn, got %v", turns)
		}
		if err := r.e.enqueueNotice(tx, convID, "turn:"+strconv.FormatInt(turns[1].ID, 10)+":waiting:999:approval", "obsolete approval reminder"); err != nil {
			return err
		}
		rows, err := tx.PendingOutbox(convID)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if strings.Contains(row.Body, "obsolete approval reminder") {
				staleID = row.ID
			}
		}
		return nil
	}); err != nil || staleID == 0 {
		t.Fatalf("enqueue stale reminder: id=%d %v", staleID, err)
	}
	r.e.wakeSender()
	r.wait("stale reminder dropped", func() bool {
		var state string
		_ = r.st.Read(func(tx *store.Tx) error {
			row, _, err := tx.Outbox(staleID)
			state = row.State
			return err
		})
		return state == store.OutDropped
	})
	close(release)
	r.wait("later request completes", func() bool { return len(r.own(work, "ANSWER to later")) == 1 })
	if len(r.own(work, "obsolete approval reminder")) != 0 {
		t.Fatal("stale reminder reached Teams")
	}
}
