package turns

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/e2e/harness"
	"github.com/baaaaaaaka/codex-helper/internal/e2e/steps"
)

// R-6 (with R-30): several messages in one chat are answered in order.
// Codex runs one turn at a time per session (FIFO), and each answer appears
// in Teams in the same order as the prompts.
func TestR06_AnswersInOrder(t *testing.T) {
	harness.Parallel(t)
	queueMask := func(prompt, before, after string) harness.Mask {
		prefix := "   | <p>" + prompt + "</p>\n   | <hr/>\n   | <p><strong>🔧 Helper:</strong></p>\n"
		const queued = "   | <p>⏳ <strong>Queued.</strong> Your request will run "
		const cancel = "   | <p>To cancel it: <code>helper cancel</code> (cancels the newest queued request)."
		beforeStart := queued + "when the current work in this chat finishes" + before + ".</p>\n" + cancel + "</p>\n"
		afterStart := queued + "after the current one finishes" + after + ".</p>\n" +
			"   | <p><strong>Running now:</strong> Step 1: E2E-R6-first-1</p>\n" +
			cancel + " To interrupt the running one: <code>helper cancel running</code>.</p>\n"
		return harness.Mask{
			Pattern: regexp.MustCompile(regexp.QuoteMeta(prefix) + "(?:" + regexp.QuoteMeta(beforeStart) + "|" + regexp.QuoteMeta(afterStart) + ")"),
			Replace: prefix + "   | <queue status depends on when the first turn starts>\n",
			Reason:  "the first turn can start before or after the queued request is acknowledged",
		}
	}
	s := harness.NewScenario(t, "R-6", harness.Options{
		Guarantees: []string{"R-6", "R-30", "R-3"},
		Title:      "three prompts in one chat are executed FIFO and answered in order",
		Golden: harness.GoldenOptions{Masks: []harness.Mask{
			queueMask("helper queue Step 2: E2E-R6-second-2", ", behind 1 other queued request", ""),
			queueMask("helper queue Step 3: E2E-R6-third-3", ", behind 2 other queued requests", ", behind 1 other queued request"),
		}},
	})
	defer s.Finish()
	tokens := []string{s.Token("first"), s.Token("second"), s.Token("third")}
	s.Codex.SetScript(func(call harness.CodexCall) harness.CodexBehavior {
		return harness.CodexBehavior{Block: call.HasToken(tokens[0]), Delay: 700 * time.Millisecond}
	})

	control := steps.ReadyControlChat(s)
	work, _ := steps.NewWorkChat(s, control, "r06")

	for i, tok := range tokens {
		if _, err := s.Graph.PostAsUser(work.ID, fmt.Sprintf("helper queue Step %d: %s", i+1, tok)); err != nil {
			t.Fatalf("post: %v", err)
		}
		time.Sleep(150 * time.Millisecond) // distinct Teams timestamps, same poll window
	}
	s.WaitFor("both later requests acknowledged as queued", steps.AnswerTimeout, func() (bool, string) {
		var queued int
		for _, msg := range s.Graph.Messages(work.ID) {
			text := msg.PlainText()
			if strings.Contains(text, "Queued.") && (strings.Contains(text, tokens[1]) || strings.Contains(text, tokens[2])) {
				queued++
			}
		}
		return queued == 2, fmt.Sprintf("%d/2 queued", queued)
	})
	if !s.WaitCodexCalls(tokens[0], 1, steps.AnswerTimeout) {
		return
	}
	s.Codex.Release(s.Codex.CallsWithToken(tokens[0])[0].Seq)
	s.WaitFor("all three answers posted", 60*time.Second, func() (bool, string) {
		done := 0
		for _, tok := range tokens {
			for _, c := range s.Codex.CallsWithToken(tok) {
				if c.Answer != "" && len(s.SUTMessagesContaining(work.ID, c.Answer)) > 0 {
					done++
					break
				}
			}
		}
		return done == len(tokens), fmt.Sprintf("%d/3 answered", done)
	})
	s.Settle(3*time.Second, 15*time.Second)

	// Codex order and non-overlap.
	var calls []harness.CodexCall
	for _, tok := range tokens {
		cs := s.Codex.CallsWithToken(tok)
		s.Check("R-3 one Codex call for "+tok, len(cs) == 1, "1", fmt.Sprint(len(cs)))
		if len(cs) > 0 {
			calls = append(calls, cs[0])
		}
	}
	if len(calls) == 3 {
		inOrder := calls[0].Seq < calls[1].Seq && calls[1].Seq < calls[2].Seq
		s.Check("R-30 Codex executes prompts FIFO", inOrder, "seq(first) < seq(second) < seq(third)",
			fmt.Sprintf("seqs %d,%d,%d", calls[0].Seq, calls[1].Seq, calls[2].Seq))
		overlap := false
		for i := 1; i < 3; i++ {
			if !calls[i-1].Ended.IsZero() && calls[i].Started.Before(calls[i-1].Ended) {
				overlap = true
			}
		}
		s.Check("R-30 at most one running turn per session", !overlap, "no overlap", fmt.Sprintf("overlap=%v", overlap))

		// Teams order of the finals.
		msgs := s.SUTMessages(work.ID)
		pos := func(sub string) int {
			for i, m := range msgs {
				if strings.Contains(m.PlainText(), sub) {
					return i
				}
			}
			return -1
		}
		p := []int{pos(calls[0].Answer), pos(calls[1].Answer), pos(calls[2].Answer)}
		ordered := p[0] >= 0 && p[0] < p[1] && p[1] < p[2]
		s.Check("R-6 answers appear in prompt order", ordered, "answer1 < answer2 < answer3 in chat",
			fmt.Sprintf("positions %v", p), s.Transcript(work.ID, 30)...)
		for i, c := range calls {
			n := len(s.SUTMessagesContaining(work.ID, c.Answer))
			s.Check(fmt.Sprintf("R-2 answer %d posted once", i+1), n == 1, "1", fmt.Sprint(n))
		}
	}
}
