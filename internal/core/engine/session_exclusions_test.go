package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
	"github.com/baaaaaaaka/codex-helper/internal/e2e/rollout"
	"github.com/baaaaaaaka/codex-helper/internal/sessionexclude"
)

func TestSessionExclusionBlocksDiscoveryAndContinue(t *testing.T) {
	root := filepath.Join(t.TempDir(), "private")
	r, sessions := mirrorRig(t, func(c *Config) {
		c.SessionExclusions = sessionexclude.Roots{root}
	})
	r.mirrorInitialised()
	stage := t.TempDir()
	write := func(id, cwd, prompt string) *rollout.Writer {
		t.Helper()
		w, err := rollout.New(stage, cwd, rollout.Options{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.AppendTurn(rollout.Turn{Prompt: prompt, Answer: prompt + " answer"}); err != nil {
			t.Fatal(err)
		}
		// Publish a complete rollout, with a file timestamp past the service
		// baseline even on filesystems with coarse timestamp resolution.
		publishedAt := time.Now().Add(time.Second)
		if err := os.Chtimes(w.Path, publishedAt, publishedAt); err != nil {
			t.Fatal(err)
		}
		relative, err := filepath.Rel(stage, w.Path)
		if err != nil {
			t.Fatal(err)
		}
		dest := filepath.Join(sessions, relative)
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(w.Path, dest); err != nil {
			t.Fatal(err)
		}
		w.Path = dest
		return w
	}
	hidden := write("00000000-0000-7000-8000-000000000001", filepath.Join(root, "nested"), "hidden local")
	visible := write("00000000-0000-7000-8000-000000000002", root+"-copy", "visible local")
	work := r.localChat()
	r.wait("visible mirror", func() bool { return len(r.own(work, "visible local answer")) == 1 })
	r.wait("hidden source classified", func() bool {
		_, marked, err := r.st.SessionExclusionState()
		return err == nil && marked[hidden.Path] != ""
	})
	list, err := r.e.dashDiscover()
	if err != nil || findDashSession(list, hidden.SessionID) != nil || findDashSession(list, visible.SessionID) == nil {
		t.Fatalf("dashboard = %#v, %v", list, err)
	}
	ctl := r.control()
	r.ch.PostUser(ctl, "continue "+hidden.SessionID)
	r.wait("excluded ID rejected", func() bool {
		return len(r.own(ctl, "Codex session not found: "+hidden.SessionID)) == 1
	})
	if r.chatOf("s002") != "" {
		t.Fatal("excluded session acquired a chat")
	}
}

func TestSessionExclusionRestartsWithoutBackfill(t *testing.T) {
	root := filepath.Join(t.TempDir(), "private")
	var exclusions sessionexclude.Roots
	r, sessions := mirrorRig(t, func(c *Config) { c.SessionExclusions = exclusions })
	r.mirrorInitialised()
	w, err := rollout.New(sessions, root, rollout.Options{})
	if err != nil {
		t.Fatal(err)
	}
	appendTurn := func(prompt string) {
		t.Helper()
		if _, err := w.AppendTurn(rollout.Turn{Prompt: prompt, Answer: prompt + " answer"}); err != nil {
			t.Fatal(err)
		}
	}
	appendTurn("before exclusion")
	work := r.localChat()
	r.wait("original answer", func() bool { return len(r.own(work, "before exclusion answer")) == 1 })
	r.stop()

	// Seed a deferred send from before the change. It must be dropped before
	// the restarted sender gains access to either chat.
	st, err := store.OpenWith(r.path, store.Options{Exclusive: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Acquire(store.Ident{Host: "h", PID: 1, BootID: "b"}); err != nil {
		t.Fatal(err)
	}
	queueKey := "mirror:" + w.SessionID + ":deferred:1"
	replyKey := "turn:999:final:1"
	err = st.Update(func(tx *store.Tx) error {
		src, ok, err := tx.Source(w.Path)
		if err != nil || !ok {
			t.Fatalf("source absent: %v", err)
		}
		_, err = tx.Enqueue(src.ConvID, []store.OutMsg{
			{Kind: store.OutMirror, DeliveryKey: queueKey, Body: "hidden retry", BodyHash: []byte("hidden")},
			{Kind: store.OutFinal, DeliveryKey: replyKey, Body: "normal Teams reply", BodyHash: []byte("normal")},
		})
		return err
	})
	st.Release()
	st.Close()
	if err != nil {
		t.Fatal(err)
	}

	exclusions = sessionexclude.Roots{root}
	appendTurn("while excluded")
	r.start()
	r.wait("excluded retry dropped", func() bool {
		rows, _ := r.st.OutboxByKeyPrefix(queueKey)
		return len(rows) == 1 && rows[0].State == store.OutDropped
	})
	r.wait("normal reply sent", func() bool {
		rows, _ := r.st.OutboxByKeyPrefix(replyKey)
		return len(rows) == 1 && rows[0].State == store.OutSent
	})
	r.ch.PostUser(work, "direct request during exclusion")
	r.wait("direct Teams request answered", func() bool {
		return len(r.own(work, "ANSWER to direct request during exclusion")) == 1
	})
	r.stop()

	// A rollout created during service downtime has never been classified.
	w2, err := rollout.New(sessions, root, rollout.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w2.AppendTurn(rollout.Turn{Prompt: "unseen excluded prompt", Answer: "unseen excluded answer"}); err != nil {
		t.Fatal(err)
	}
	exclusions = nil
	r.start()
	r.wait("unseen rollout baselined", func() bool {
		var ok bool
		_ = r.st.Read(func(tx *store.Tx) error {
			src, exists, err := tx.Source(w2.Path)
			ok = exists && src.Offset > 0 && src.State == store.SrcBaseline
			return err
		})
		return ok
	})
	appendTurn("after exclusion")
	r.wait("new answer in original Teams chat", func() bool { return len(r.own(work, "after exclusion answer")) == 1 })
	if r.chatOf("s001") != work || r.chatOf("s002") != "" {
		t.Fatal("the original binding changed or excluded backlog acquired a chat")
	}
	for _, text := range []string{"while excluded", "hidden retry", "unseen excluded"} {
		if len(r.own(work, text)) != 0 {
			t.Fatalf("excluded text reached Teams: %q", text)
		}
	}
}

func TestSessionExclusionRejectsOldDashboardSelection(t *testing.T) {
	root := filepath.Join(t.TempDir(), "private")
	var exclusions sessionexclude.Roots
	r, sessions := mirrorRig(t, func(c *Config) { c.SessionExclusions = exclusions })
	w, err := rollout.New(sessions, root, rollout.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctl := r.control()
	r.ch.PostUser(ctl, "sessions")
	r.wait("saved dashboard", func() bool { return r.e.dashLoad() != nil })
	r.stop()
	exclusions = sessionexclude.Roots{root}
	r.start()
	r.wait("engine started", func() bool {
		roots, _, err := r.st.SessionExclusionState()
		return err == nil && len(roots) == 1
	})
	list, err := r.e.dashDiscover()
	if err != nil {
		t.Fatal(err)
	}
	view := r.e.dashLoad()
	if view == nil {
		t.Fatal("saved dashboard disappeared")
	}
	for _, item := range view.Items {
		if item.Thread == w.SessionID {
			if _, err := r.e.dashResolve(list, item.N); err != errDashMissing {
				t.Fatalf("excluded old menu action = %v", err)
			}
			return
		}
	}
	t.Fatal("test did not save the old session selection")
}
