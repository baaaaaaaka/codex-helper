package codexagent

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/codex"
	"github.com/baaaaaaaka/codex-helper/internal/core/engine"
	"github.com/baaaaaaaka/codex-helper/internal/e2e/fakecodex"
)

func TestRealCodexSharedModelInheritance(t *testing.T) {
	bin := os.Getenv("E2E_REAL_CODEX")
	if bin == "" {
		t.Skip("offline native contract: E2E_REAL_CODEX is not set")
	}
	home := t.TempDir()
	responses := fakecodex.NewResponses()
	defer responses.Close()
	if err := fakecodex.WriteCodexHome(home, responses.URL()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	cfg := Config{Server: codex.Config{Bin: bin, Env: fakecodex.CodexEnv(home), Dir: home, SharedDir: home}}
	a := New(cfg)
	defer a.Close()
	var thread string
	run := func(a *Agent, text, model, effort string, queue bool) {
		t.Helper()
		out, err := a.Run(ctx, engine.TurnRequest{
			ConvID: 1, ThreadID: thread, Cwd: home, TurnKey: text, Text: text,
			Model: model, Effort: effort, Queue: queue,
		}, engine.TurnHooks{ThreadStarted: func(id string) error { thread = id; return nil }})
		if err != nil || out.Status != engine.StatusCompleted {
			t.Fatalf("%s: %+v, %v", text, out, err)
		}
	}
	check := func(text, model, effort string) {
		t.Helper()
		for _, r := range responses.Requests() {
			if strings.Contains(r.UserText, text) && r.Model == model && r.Effort == effort {
				return
			}
		}
		t.Fatalf("no %q request using %s/%s: %+v", text, model, effort, responses.Requests())
	}
	run(a, "native-model-initial", "gpt-5-codex", "high", false)
	check("native-model-initial", "gpt-5-codex", "high")
	lease, err := a.pool.Acquire(ctx, key(1), a.serverConfig(home))
	if err != nil {
		t.Fatal(err)
	}
	srv := lease.Server()
	if err := srv.ApplyThreadSettings(ctx, thread, "gpt-5", "low"); err != nil {
		lease.Release()
		t.Fatal(err)
	}
	lease.Release()
	run(a, "native-model-teams", "", "", false)
	check("native-model-teams", "gpt-5", "low")
	run(a, "native-model-queued", "", "", true)
	check("native-model-queued", "gpt-5", "low")
	a.Close()
	cold := New(cfg)
	defer cold.Close()
	run(cold, "native-model-cold", "", "", false)
	check("native-model-cold", "gpt-5", "low")
	model, effort, err := cold.NativeModelSettings(ctx, 1, thread, home)
	if model != "gpt-5" || effort != "low" || err != nil {
		t.Fatalf("thread settings reported %q/%q: %v", model, effort, err)
	}
	if err := cold.ApplyIdleModelSettings(ctx, 1, thread, home, "gpt-5-codex", "high"); err != nil {
		t.Fatal(err)
	}
	cold.Close()
	reopened := New(cfg)
	defer reopened.Close()
	model, effort, err = reopened.NativeModelSettings(ctx, 1, thread, home)
	if model != "gpt-5-codex" || effort != "high" || err != nil {
		t.Errorf("settings immediately after cold reopen reported %q/%q: %v", model, effort, err)
	}
	run(reopened, "native-model-switch-cold", "", "", false)
	check("native-model-switch-cold", "gpt-5-codex", "high")
	if err := reopened.ApplyIdleModelSettings(ctx, 1, thread, home, "", "low"); err != nil {
		t.Fatal(err)
	}
	run(reopened, "native-model-effort-only", "", "", false)
	check("native-model-effort-only", "gpt-5-codex", "low")
}
