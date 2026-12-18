package fakecodex

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type terminalFlushRecorder struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
	err    error
}

func (w terminalFlushRecorder) FlushError() error {
	if strings.Contains(w.Body.String(), "event: response.completed\n") {
		if w.err != nil {
			return w.err
		}
		w.cancel()
	}
	return nil
}

func (w terminalFlushRecorder) Flush() { _ = w.FlushError() }

func TestResponsesCompletionUsesTerminalFlushResult(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "client closes after receiving terminal event"},
		{name: "terminal flush fails", err: io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/responses", strings.NewReader("{}"))
			w := terminalFlushRecorder{ResponseRecorder: httptest.NewRecorder(), cancel: cancel, err: tc.err}
			var responses Responses
			responses.serve(w, req)
			records := responses.Requests()
			finished := tc.err == nil
			if len(records) != 1 || records[0].Finished != finished || records[0].Cancelled == finished {
				t.Fatalf("terminal flush result: context=%v, records=%+v", ctx.Err(), records)
			}
		})
	}
}
