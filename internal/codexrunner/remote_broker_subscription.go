package codexrunner

import (
	"bytes"
	"encoding/json"
	"sync"
)

// brokerSubscription observes the native reply to the TUI's subscription RPC.
// A lease, an open socket, or a failed resume is insufficient to route approvals.
type brokerSubscription struct {
	mu      sync.Mutex
	thread  string
	ready   func(bool)
	pending map[string]string
	active  bool
	started bool
	closed  bool
}

func (s *brokerSubscription) request(raw []byte) {
	if !bytes.Contains(raw, []byte("\x22thread/")) {
		return
	}
	var req struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			Thread string `json:"threadId"`
		} `json:"params"`
	}
	if json.Unmarshal(raw, &req) != nil || len(req.ID) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	switch req.Method {
	case "thread/start":
		if s.thread != "" || s.started {
			return
		}
	case "thread/resume":
		if s.thread == "" || s.thread != req.Params.Thread {
			return
		}
	case "thread/unsubscribe":
		if !s.active || (s.thread != "" && s.thread != req.Params.Thread) {
			return
		}
	default:
		return
	}
	if s.pending == nil {
		s.pending = make(map[string]string)
	}
	if len(s.pending) < 16 {
		s.pending[string(req.ID)] = req.Method
	}
}

func (s *brokerSubscription) awaitingResponse() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending) > 0
}

func (s *brokerSubscription) response(id string, success bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	method, pending := s.pending[id]
	delete(s.pending, id)
	if s.closed || !pending || !success {
		return
	}
	if method == "thread/start" {
		s.started = true
	}
	active := method != "thread/unsubscribe"
	if s.active != active {
		s.active = active
		s.ready(active)
	}
}

func (s *brokerSubscription) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.pending = nil
	if s.active {
		s.ready(false)
	}
}

type subscriptionResponse struct {
	scanner appServerTopLevelJSONScanner
	id      string
	size    int
	result  bool
	success bool
	matched bool
	stopped bool
}

func (r *subscriptionResponse) scan(chunk []byte) {
	for _, c := range chunk {
		if r.stopped {
			return
		}
		r.size++
		event := r.scanner.FeedByte(c)
		switch event.FieldStart {
		case "result", "error":
			r.result = true
			r.success = event.FieldStart == "result"
		case "method":
			r.stopped = true
		}
		if event.FieldComplete == "id" {
			r.id = string(event.RawValue)
		}
		if r.result && r.id != "" && !r.stopped {
			r.matched, r.stopped = true, true
		}
		r.stopped = r.stopped || event.Invalid || r.size >= defaultRemoteBrokerClassificationPrefixLimit
	}
}
