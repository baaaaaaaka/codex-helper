package transcript

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRecentRolloutFindsLazyFirstTurn(t *testing.T) {
	root := t.TempDir()
	created := time.Date(2026, 12, 14, 23, 59, 59, 0, time.UTC)
	ms := created.UnixMilli()
	thread := fmt.Sprintf("%08x-%04x-7000-8000-000000000000", ms>>16, ms&0xffff)
	// The rollout is created after midnight, a day after the thread ID.
	dir := filepath.Join(root, "2026", "12", "15")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "rollout-2026-12-15T00-00-00-"+thread+".jsonl")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := RecentRollout(t.Context(), root, thread); got != path {
		t.Fatalf("got %q, want %q", got, path)
	}
	copy := filepath.Join(dir, "rollout-2026-12-15T00-01-00-"+thread+".jsonl")
	if err := os.WriteFile(copy, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := RecentRollout(t.Context(), root, thread); got != "" {
		t.Fatalf("selected %q despite another copy", got)
	}
}

func TestAnswerModelUsesOnlyMatchingTurn(t *testing.T) {
	context := func(turn, model string) string {
		return fmt.Sprintf(`{"type":"turn_context","payload":{"turn_id":%q,"model":%q,"effort":"medium"}}`+"\n", turn, model)
	}
	end := func(turn string) string {
		return fmt.Sprintf(`{"type":"event_msg","payload":{"type":"task_complete","turn_id":%q,"last_agent_message":"answer"}}`+"\n", turn)
	}
	path := writeLines(t,
		`{"type":"session_meta","payload":{"id":"session","cwd":"/work"}}`+"\n",
		context("a", "gpt-6.2-sol"), end("a"),
		`{"type":"event_msg","payload":{"type":"task_started","turn_id":"b"}}`+"\n", end("b"),
		context("c", "model-c"), context("c", "different-model"), end("c"),
		context("d", "model-d"),
	)
	tr := NewTracker("session", 0, 0, nil)
	got := map[string]string{}
	for _, o := range readAll(t, path, tr) {
		if o.Kind == OutputFinal {
			got[o.TurnID], _ = o.AnswerModel.Settings()
		}
	}
	for turn, want := range map[string]string{"a": "gpt-6.2-sol", "b": "", "c": ""} {
		if model, ok := got[turn]; !ok || model != want {
			t.Errorf("mirrored %s: %q, present=%v, want %q", turn, model, ok, want)
		}
		if model, _ := ReadAnswerModel(t.Context(), path, "session", turn).Settings(); model != want {
			t.Errorf("fallback %s: %q, want %q", turn, model, want)
		}
	}
	if model, _ := ReadAnswerModel(t.Context(), path, "session", "d").Settings(); model != "" {
		t.Errorf("unfinished evidence: %q", model)
	}
	if model, _ := ReadAnswerModel(t.Context(), path, "other-session", "a").Settings(); model != "" {
		t.Errorf("wrong session: %q", model)
	}
}

func TestAnswerModelFallbackRecognizesEscapedRecordTypes(t *testing.T) {
	path := writeLines(t,
		`{"type":"session_meta","payload":{"id":"session"}}`+"\n",
		`{"type" : "turn\u005fcontext","payload":{"turn_id":"a","model":"model-a"}}`+"\n",
		`{"type":"event_msg","payload":{"type":"task\u005fcomplete","turn_id":"a"}}`+"\n",
	)
	if model, _ := ReadAnswerModel(t.Context(), path, "session", "a").Settings(); model != "model-a" {
		t.Fatalf("escaped record types lost answer model: %q", model)
	}
}
