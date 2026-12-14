package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
)

func TestTurnReloadsOnlyAfterMissingThreadRejection(t *testing.T) {
	const missing = `{"code":-32600,"message":"thread not found: target"}`
	const start = `{"turn":{"id":"started"}}`
	type reply struct {
		method string
		result string
		err    string
	}
	rejected := reply{method: "turn/start", err: missing}
	resume := reply{method: "thread/resume", result: `{"thread":{"id":"target"}}`}
	for _, test := range []struct {
		name    string
		queue   bool
		replies []reply
		want    string
	}{
		{"resume and retry", false, []reply{rejected, resume, {method: "turn/start", result: start}}, "started"},
		{"stop after a second rejection", false, []reply{rejected, resume, rejected}, ""},
		{"resume failed", false, []reply{rejected, {method: "thread/resume", err: missing}}, ""},
		{"different thread", false, []reply{{method: "turn/start", err: `{"code":-32600,"message":"thread not found: other"}`}}, ""},
		{"queued input", true, []reply{
			{method: "thread/settings/update", result: "{}"},
			{method: "thread/queue/add", err: missing}, resume,
			{method: "thread/settings/update", result: "{}"},
			{method: "thread/queue/add", result: `{"queuedSubmission":{"id":"queued"}}`},
			{method: "thread/queue/start", err: missing},
		}, "started"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := goalTestServer()
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			s.in = writer
			lease := &Lease{p: NewPool(PoolConfig{}), e: &entry{srv: s, loaded: map[string]bool{"target": true}}}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			dispatched := make(chan string, 1)
			wire := make(chan error, 1)
			go func() {
				defer reader.Close()
				decoder := json.NewDecoder(reader)
				for _, response := range test.replies {
					var request wireMsg
					if err := decoder.Decode(&request); err != nil {
						wire <- err
						return
					}
					var params struct {
						Thread string `json:"threadId"`
						Client string `json:"clientUserMessageId"`
					}
					if err := json.Unmarshal(request.Params, &params); err != nil || request.Method != response.method || params.Thread != "target" {
						wire <- fmt.Errorf("expected %s on target, got %s %s", response.method, request.Method, request.Params)
						return
					}
					if (request.Method == "turn/start" || request.Method == "thread/queue/add") && params.Client != "same-request" {
						wire <- fmt.Errorf("client ID changed: %q", params.Client)
						return
					}
					if response.err != "" {
						s.handleLine([]byte(fmt.Sprintf(`{"id":%s,"error":%s}`, request.ID, response.err)))
					} else {
						s.handleLine([]byte(fmt.Sprintf(`{"id":%s,"result":%s}`, request.ID, response.result)))
					}
					if request.Method == "thread/queue/start" {
						dispatched <- "started"
					}
				}
				wire <- nil
			}()
			turn, err := s.submitTurn(ctx, TurnStartParams{ThreadID: "target", ClientID: "same-request", Model: "test", Queue: test.queue}, dispatched,
				func(ctx context.Context) error { return lease.Reload(ctx, "target") })
			writer.Close()
			if wireErr := <-wire; wireErr != nil {
				t.Fatal(wireErr)
			}
			var rejected *ErrNotStarted
			if turn != test.want || (test.want == "" && !errors.As(err, &rejected)) || (test.want != "" && err != nil) {
				t.Fatalf("turn=%q err=%v, want %q", turn, err, test.want)
			}
			if test.name == "resume failed" && lease.e.loaded["target"] {
				t.Fatal("failed resume kept a stale cache entry")
			}
		})
	}
}
