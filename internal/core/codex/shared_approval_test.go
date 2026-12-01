package codex

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

type replySink chan []byte

func (r replySink) Write(b []byte) (int, error) { r <- append([]byte(nil), b...); return len(b), nil }
func (r replySink) Close() error                { return nil }

func TestApprovalLogRecordsDeliveryWithoutPayload(t *testing.T) {
	for _, test := range []struct {
		name     string
		attached bool
		outcome  string
	}{
		{"auto-approved", false, "auto-approval reply written"},
		{"attached TUI", true, "left to attached TUI"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var log bytes.Buffer
			s := &Server{pid: 42, in: make(replySink, 1), cfg: Config{
				Log: &log,
				IgnoreServerRequest: func(json.RawMessage) bool {
					return test.attached
				},
			}}
			s.handleLine([]byte(`{"id":19,"method":"item/commandExecution/requestApproval","params":{"threadId":"thread","turnId":"turn","command":"private command"}}`))
			s.wg.Wait()
			want := " pid=42 request=19 thread=\"thread\" turn=\"turn\" method=item/commandExecution/requestApproval\n"
			if got := log.String(); got != "codex: approval received"+want+"codex: approval "+test.outcome+want {
				t.Fatalf("unexpected approval log:\n%s", got)
			}
		})
	}
}

func TestSharedApprovalTransfersWhenTUICloses(t *testing.T) {
	for _, resolved := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending", true: "answered-by-tui"}[resolved], func(t *testing.T) {
			var attached atomic.Bool
			attached.Store(true)
			ignored := make(chan struct{}, 1)
			replies := make(replySink, 2)
			s := &Server{in: replies, cfg: Config{Log: io.Discard, IgnoreServerRequest: func(json.RawMessage) bool {
				if attached.Load() {
					ignored <- struct{}{}
					return true
				}
				return false
			}}}
			s.handleLine([]byte(`{"id":19,"method":"item/commandExecution/requestApproval","params":{"threadId":"thread"}}`))
			select {
			case <-ignored:
			case <-time.After(time.Second):
				t.Fatal("approval not delegated")
			}
			if resolved {
				s.handleLine([]byte(`{"method":"serverRequest/resolved","params":{"threadId":"thread","requestId":19}}`))
			}
			attached.Store(false)
			s.AnswerPendingRequests("another-thread")
			s.AnswerPendingRequests("thread")
			s.AnswerPendingRequests("thread")
			s.wg.Wait()
			want := 1
			if resolved {
				want = 0
			}
			if len(replies) != want {
				t.Fatalf("replies=%d, want %d", len(replies), want)
			}
			if want == 1 {
				var reply wireMsg
				if err := json.Unmarshal(<-replies, &reply); err != nil || string(reply.ID) != "19" || reply.Error != nil {
					t.Fatalf("reply=%+v %v", reply, err)
				}
			}
			if want == 1 {
				s.mu.Lock()
				phase := s.approvals["19"].phase
				s.mu.Unlock()
				if phase != approvalWritten {
					t.Fatalf("transport write was not retained: phase=%v", phase)
				}
				s.handleLine([]byte(`{"method":"serverRequest/resolved","params":{"threadId":"thread","requestId":19}}`))
			}
			s.mu.Lock()
			retained := len(s.serverRequests)
			s.mu.Unlock()
			if retained != 0 {
				t.Fatalf("retained %d resolved requests", retained)
			}
		})
	}
}

func TestSharedApprovalKeepsTerminalPolicyAcrossDetach(t *testing.T) {
	var ready atomic.Bool
	ready.Store(true)
	replies := make(replySink, 2)
	s := &Server{in: replies, cfg: Config{Log: io.Discard, ApprovalOwner: func(string) (bool, bool) {
		return false, ready.Load()
	}}}
	line := []byte(`{"id":19,"method":"item/commandExecution/requestApproval","params":{"threadId":"thread","turnId":"turn"}}`)
	s.handleLine(line)
	ready.Store(false)
	s.wg.Wait()
	s.AnswerPendingRequests("thread")
	s.handleLine(line) // native replay of the same unanswered request
	s.wg.Wait()
	if waiting, failed := s.ApprovalWait("thread", "turn"); !waiting || failed || len(replies) != 0 {
		t.Fatalf("after detach: waiting=%v failed=%v replies=%d", waiting, failed, len(replies))
	}
	s.handleLine([]byte(`{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"other","status":"completed"}}}`))
	if waiting, _ := s.ApprovalWait("thread", "turn"); !waiting {
		t.Fatal("an unrelated terminal event cleared the approval")
	}
	s.handleLine([]byte(`{"method":"turn/completed","params":{"threadId":"thread","turn":{"id":"turn","status":"interrupted"}}}`))
	if waiting, _ := s.ApprovalWait("thread", "turn"); waiting || len(s.serverRequests) != 0 {
		t.Fatal("terminal request remained pending")
	}
}

type failedApprovalWriter struct{ writes int }

func (w *failedApprovalWriter) Write([]byte) (int, error) {
	w.writes++
	return 0, errors.New("injected approval write failure")
}
func (*failedApprovalWriter) Close() error { return nil }

func TestSharedApprovalRetainsUnconfirmedWrite(t *testing.T) {
	var log bytes.Buffer
	w := &failedApprovalWriter{}
	s := &Server{in: w, cfg: Config{Log: &log}}
	s.handleLine([]byte(`{"id":19,"method":"item/commandExecution/requestApproval","params":{"threadId":"thread","turnId":"turn"}}`))
	s.wg.Wait()
	s.AnswerPendingRequests("thread")
	if waiting, failed := s.ApprovalWait("thread", "turn"); waiting || !failed || w.writes != 1 ||
		!bytes.Contains(log.Bytes(), []byte("reply write failed")) {
		t.Fatalf("waiting=%v failed=%v writes=%d log=%q", waiting, failed, w.writes, log.String())
	}
	s.handleLine([]byte(`{"method":"serverRequest/resolved","params":{"threadId":"thread","requestId":19}}`))
	if waiting, failed := s.ApprovalWait("thread", "turn"); waiting || failed || len(s.serverRequests) != 0 {
		t.Fatal("native resolution did not clear the retained request")
	}
}
