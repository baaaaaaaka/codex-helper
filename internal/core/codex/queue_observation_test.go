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

func TestQueuedDispatchObservation(t *testing.T) {
	type exchange struct {
		method string
		body   string
	}
	listError := exchange{"thread/queue/list", `"error":{"code":-32603,"message":"temporary queue read error"}`}
	queued := exchange{"thread/queue/list", `"result":{"data":[{"id":"queued","clientUserMessageId":"request"}]}`}
	empty := exchange{"thread/queue/list", `"result":{"data":[]}`}
	historyError := exchange{"thread/turns/list", `"error":{"code":-32603,"message":"temporary history read error"}`}
	history := exchange{"thread/turns/list", `"result":{"data":[{"id":"unrelated","items":[{"type":"userMessage","clientId":"other"}]},{"id":"dispatched","items":[{"type":"userMessage","clientId":"request"}]}]}`}
	for _, test := range []struct {
		name      string
		exchanges []exchange
		want      string
		wantError error
	}{
		{"recovers after both queries fail", []exchange{listError, empty, historyError, empty, history}, "dispatched", nil},
		{"healthy queue resets failure count", []exchange{listError, listError, queued, listError, empty, history}, "dispatched", nil},
		{"stops observing after repeated failures", []exchange{listError, listError, listError}, "", ErrQueuedDispatchUncertain},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := goalTestServer()
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			s.in = writer
			replied := make(chan error, 1)
			go func() {
				defer reader.Close()
				decoder := json.NewDecoder(reader)
				for _, response := range test.exchanges {
					var request wireMsg
					if err := decoder.Decode(&request); err != nil {
						replied <- err
						return
					}
					if request.Method != response.method {
						replied <- fmt.Errorf("unexpected RPC %s, want %s", request.Method, response.method)
						return
					}
					s.handleLine([]byte(fmt.Sprintf(`{"id":%s,%s}`, request.ID, response.body)))
				}
				replied <- nil
			}()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			turn, err := s.waitQueuedDispatch(ctx, TurnStartParams{ThreadID: "target", ClientID: "request"}, nil, time.Millisecond)
			writer.Close()
			if wireErr := <-replied; wireErr != nil {
				t.Fatal(wireErr)
			}
			if turn != test.want || !errors.Is(err, test.wantError) || s.Disconnected() {
				t.Fatalf("turn=%q err=%v disconnected=%v, want %q / %v on connected server", turn, err, s.Disconnected(), test.want, test.wantError)
			}
		})
	}
}
