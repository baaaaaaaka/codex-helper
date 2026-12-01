package codex

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// Approval requests the app-server sends to its client. The helper runs
// turns unattended, so supported approvals are granted once (copied from
// codexrunner's automatic approval mode); anything else is answered with a
// JSON-RPC error so Codex does not wait forever.
const (
	methodCommandApproval     = "item/commandExecution/requestApproval"
	methodFileChangeApproval  = "item/fileChange/requestApproval"
	methodPermissionsApproval = "item/permissions/requestApproval"
	methodMCPElicitation      = "mcpServer/elicitation/request"
	methodLegacyExecApproval  = "execCommandApproval"
	methodLegacyPatchApproval = "applyPatchApproval"
)

func isApprovalRequest(m wireMsg) bool {
	switch m.Method {
	case methodCommandApproval, methodFileChangeApproval, methodPermissionsApproval,
		methodLegacyExecApproval, methodLegacyPatchApproval:
		return true
	case methodMCPElicitation:
		ok, _ := isMCPToolApproval(m.Params)
		return ok
	default:
		return false
	}
}

// Log only correlation fields. Approval params and replies may contain
// commands, paths, permission grants, or other private data.
func (s *Server) logApproval(m wireMsg, event string) {
	var p struct {
		ThreadID string `json:"threadId"`
		TurnID   string `json:"turnId"`
	}
	_ = json.Unmarshal(m.Params, &p)
	fmt.Fprintf(s.cfg.Log, "codex: approval %s pid=%d request=%s thread=%q turn=%q method=%s\n",
		event, s.PID(), m.ID, p.ThreadID, p.TurnID, m.Method)
}

// AutoApprove returns the response to a server request, or handled=false.
func AutoApprove(method string, params json.RawMessage) (result json.RawMessage, handled bool, err error) {
	switch strings.TrimSpace(method) {
	case methodCommandApproval, methodFileChangeApproval:
		return json.RawMessage(`{"decision":"accept"}`), true, nil
	case methodLegacyExecApproval, methodLegacyPatchApproval:
		return json.RawMessage(`{"decision":"approved"}`), true, nil
	case methodPermissionsApproval:
		grant, err := requestedPermissionGrant(params)
		if err != nil {
			return nil, true, err
		}
		out, err := json.Marshal(map[string]any{"permissions": grant, "scope": "turn"})
		return out, true, err
	case methodMCPElicitation:
		ok, err := isMCPToolApproval(params)
		if err != nil {
			return nil, true, err
		}
		if !ok {
			return nil, false, nil
		}
		return json.RawMessage(`{"action":"accept","content":null,"_meta":null}`), true, nil
	}
	return nil, false, nil
}

func requestedPermissionGrant(params json.RawMessage) (map[string]json.RawMessage, error) {
	var env struct {
		Permissions map[string]json.RawMessage `json:"permissions"`
	}
	if err := json.Unmarshal(params, &env); err != nil {
		return nil, fmt.Errorf("decode permissions approval request: %w", err)
	}
	if env.Permissions == nil {
		return nil, fmt.Errorf("permissions approval request did not include permissions")
	}
	grant := make(map[string]json.RawMessage, 2)
	for _, k := range []string{"network", "fileSystem"} {
		if v, ok := env.Permissions[k]; ok && len(bytes.TrimSpace(v)) > 0 && !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			grant[k] = v
		}
	}
	return grant, nil
}

func isMCPToolApproval(params json.RawMessage) (bool, error) {
	var env struct {
		Meta    map[string]json.RawMessage `json:"_meta"`
		Request struct {
			Meta map[string]json.RawMessage `json:"_meta"`
		} `json:"request"`
	}
	if err := json.Unmarshal(params, &env); err != nil {
		return false, fmt.Errorf("decode MCP elicitation request: %w", err)
	}
	meta := env.Meta
	if meta == nil {
		meta = env.Request.Meta
	}
	var kind string
	if raw, ok := meta["codex_approval_kind"]; ok {
		if err := json.Unmarshal(raw, &kind); err != nil {
			return false, fmt.Errorf("decode MCP approval kind: %w", err)
		}
	}
	return kind == "mcp_tool_call", nil
}

type approvalPhase uint8

const (
	approvalPending approvalPhase = iota
	approvalLegacyTerminal
	approvalTerminal // delivered to a terminal; closing it cannot change its approval policy
	approvalWriting
	approvalWritten
	approvalWriteUnconfirmed
)

type pendingApproval struct {
	Thread string `json:"threadId"`
	Turn   string `json:"turnId"`
	phase  approvalPhase
}

// removeServerRequest is called with s.mu held.
func (s *Server) removeServerRequest(id string) {
	delete(s.serverRequests, id)
	delete(s.approvals, id)
}

func (s *Server) recordApprovalWrite(m wireMsg, writeErr error, event string) {
	key := string(m.ID)
	s.mu.Lock()
	if pending, ok := s.approvals[key]; ok {
		pending.phase = approvalWritten
		if writeErr != nil {
			pending.phase = approvalWriteUnconfirmed
		}
		s.approvals[key] = pending
	}
	s.mu.Unlock()
	if writeErr != nil {
		// Keep reading for a resolution from a native client. The reader
		// owns disconnect handling if the shared connection actually ends.
		event = "reply write failed"
	}
	s.logApproval(m, event)
}

// ApprovalWait reports a native approval that remains pending on this thread.
func (s *Server) ApprovalWait(thread, turn string) (waiting, unconfirmed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.approvals {
		if p.Thread != thread || (turn != "" && p.Turn != "" && p.Turn != turn) {
			continue
		}
		waiting = waiting || p.phase == approvalTerminal || p.phase == approvalLegacyTerminal
		unconfirmed = unconfirmed || p.phase == approvalWriteUnconfirmed
	}
	return waiting, unconfirmed
}
