package codexhistory

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"strings"
	"time"
)

type Message struct {
	Role      string
	Content   string
	Timestamp time.Time
	sourceID  string
}

// messageProjector turns canonical history records into preview records before
// visible-message limits and mirror deduplication are applied.
type messageProjector func(Message) (Message, bool)

var sessionPreviewTailInitialBytes int64 = 256 * 1024

var sessionMessagesWindowReadHook func(offset, size int64)

const fallbackMessageDedupWindow = 100 * time.Millisecond

type messageSeenState struct {
	bytes              int64
	delta              *sessionPreviewSeenDelta
	parent             *messageSeenState
	sourceKeys         map[string]bool
	fallbackTimes      map[string]time.Time
	fallbackSourceKind map[string]string
}

func newMessageSeenState() *messageSeenState {
	return &messageSeenState{
		sourceKeys:         map[string]bool{},
		fallbackTimes:      map[string]time.Time{},
		fallbackSourceKind: map[string]string{},
	}
}

func ReadSessionMessages(filePath string, maxMessages int) ([]Message, error) {
	return readSessionMessages(filePath, maxMessages, nil)
}

func ReadSessionPreviewMessages(filePath string, maxMessages int) ([]Message, error) {
	if maxMessages > 0 {
		return readRecentSessionMessages(filePath, maxMessages, projectPreviewMessage)
	}
	return readSessionPreviewMessagesCached(filePath)
}

func ReadSessionPreviewText(filePath string, maxMessages int, maxLen int) (string, error) {
	return ReadSessionPreviewTextContext(context.Background(), filePath, maxMessages, maxLen)
}

func ReadSessionPreviewTextContext(ctx context.Context, filePath string, maxMessages, maxLen int) (string, error) {
	if maxMessages > 0 {
		msgs, err := readRecentSessionMessagesContext(ctx, filePath, maxMessages, projectPreviewMessage)
		if err != nil {
			return "", err
		}
		return FormatPreviewMessages(msgs, maxLen), nil
	}
	msgs, text, err := readSessionPreviewCacheValue(ctx, filePath, maxLen > 0)
	if err == nil && maxLen > 0 {
		text = FormatPreviewMessages(msgs, maxLen)
	}
	return text, err
}

func readSessionMessages(filePath string, maxMessages int, project messageProjector) ([]Message, error) {
	return readSessionMessagesContext(context.Background(), filePath, maxMessages, project)
}

func readSessionMessagesContext(ctx context.Context, filePath string, maxMessages int, project messageProjector) ([]Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var ring []Message
	reader := bufio.NewReaderSize(f, 64*1024)
	seenMessages := newMessageSeenState()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		line, err := reader.ReadBytes('\n')
		if err != nil && err != io.EOF {
			return nil, err
		}
		line = bytes.TrimSpace(line)
		if len(line) > 0 {
			for _, msg := range parseLineMessages(line) {
				if project != nil {
					var keep bool
					msg, keep = project(msg)
					if !keep {
						continue
					}
				}
				if !markMessageSeen(msg, seenMessages, project != nil) {
					continue
				}
				appendMessage(&ring, msg, maxMessages)
			}
		}
		if err == io.EOF {
			break
		}
	}
	return ring, nil
}

func readRecentSessionMessages(filePath string, maxMessages int, project messageProjector) ([]Message, error) {
	return readRecentSessionMessagesContext(context.Background(), filePath, maxMessages, project)
}

func readRecentSessionMessagesContext(ctx context.Context, filePath string, maxMessages int, project messageProjector) ([]Message, error) {
	if maxMessages <= 0 {
		return readSessionMessagesContext(ctx, filePath, maxMessages, project)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size <= 0 {
		return nil, nil
	}
	window := sessionPreviewTailInitialBytes
	if window <= 0 {
		window = 256 * 1024
	}
	if window > size {
		window = size
	}
	for {
		offset := size - window
		msgs, err := readSessionMessagesWindowFrom(ctx, f, offset, window, maxMessages, project)
		if err != nil {
			return nil, err
		}
		if len(msgs) >= maxMessages || offset == 0 {
			return msgs, nil
		}
		if window > size/2 {
			window = size
		} else {
			window *= 2
			if window > size {
				window = size
			}
		}
	}
}

func readSessionMessagesWindow(filePath string, offset int64, size int64, maxMessages int, project messageProjector, seenStates ...*messageSeenState) ([]Message, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readSessionMessagesWindowFrom(context.Background(), f, offset, size, maxMessages, project, seenStates...)
}

func readSessionMessagesWindowFrom(ctx context.Context, f *os.File, offset, size int64, maxMessages int, project messageProjector, seenStates ...*messageSeenState) ([]Message, error) {
	if size <= 0 {
		return nil, nil
	}
	var ring []Message
	seen := newMessageSeenState()
	if len(seenStates) > 0 && seenStates[0] != nil {
		seen = seenStates[0]
	}
	err := visitSessionMessagesWindowFrom(ctx, f, offset, size, project, func(msg Message) {
		if markMessageSeen(msg, seen, project != nil) {
			appendMessage(&ring, msg, maxMessages)
		}
	})
	return ring, err
}

func visitSessionMessagesWindowFrom(ctx context.Context, f *os.File, offset, size int64, project messageProjector, visit func(Message)) error {
	if sessionMessagesWindowReadHook != nil {
		sessionMessagesWindowReadHook(offset, size)
	}
	return readJSONLWindow(ctx, f, offset, size, func(line []byte) error {
		for _, msg := range parseLineMessages(line) {
			if project != nil {
				var keep bool
				msg, keep = project(msg)
				if !keep {
					continue
				}
			}
			visit(msg)
		}
		return nil
	})
}

func markMessageSeen(msg Message, seen *messageSeenState, dedupeUserMirrors bool) bool {
	if seen == nil {
		return true
	}
	if key := sourceMessageDedupKey(msg.sourceID); key != "" {
		if seen.hasSource(key) {
			return false
		}
		seen.sourceKeys[key] = true
		seen.bytes += int64(len(key) + 64)
		if seen.delta != nil {
			seen.delta.sourceKeys = append(seen.delta.sourceKeys, key)
		}
	}
	// Codex can persist one logical message as both event_msg and response_item
	// records with different (or missing) source IDs. Preview projection opts user
	// messages into the same short-window mirror collapse; canonical history keeps
	// its original repeated-user record semantics.
	key := fallbackMessageDedupKey(msg, dedupeUserMirrors)
	if key == "" {
		return true
	}
	sourceKind := messageSourceKind(msg.sourceID)
	if previous, kind, ok := seen.fallback(key); ok &&
		withinMessageDedupWindow(previous, msg.Timestamp) &&
		fallbackSourcesCanMirror(kind, sourceKind) {
		return false
	}
	if _, ok := seen.fallbackTimes[key]; !ok {
		seen.bytes += int64(len(key) + len(sourceKind) + 128)
	} else {
		seen.bytes += int64(len(sourceKind) - len(seen.fallbackSourceKind[key]))
	}
	seen.fallbackTimes[key] = msg.Timestamp
	seen.fallbackSourceKind[key] = sourceKind
	if seen.delta != nil {
		seen.delta.fallback = append(seen.delta.fallback, persistentSessionPreviewFallbackMessage{Key: key, Timestamp: msg.Timestamp, SourceKind: sourceKind})
	}
	return true
}

func (s *messageSeenState) hasSource(key string) bool {
	return s.sourceKeys[key] || (s.parent != nil && s.parent.hasSource(key))
}
func (s *messageSeenState) fallback(key string) (time.Time, string, bool) {
	if v, ok := s.fallbackTimes[key]; ok {
		return v, s.fallbackSourceKind[key], true
	}
	if s.parent != nil {
		return s.parent.fallback(key)
	}
	return time.Time{}, "", false
}

func messageSourceKind(sourceID string) string {
	sourceID = strings.TrimSpace(sourceID)
	if idx := strings.IndexByte(sourceID, ':'); idx > 0 {
		return sourceID[:idx]
	}
	return ""
}

func fallbackSourcesCanMirror(previous string, current string) bool {
	// Missing IDs are common on legacy event_msg records, so an unknown kind
	// must remain eligible for the time/content fallback. Distinct IDs from the
	// same concrete source kind are separate messages and must not be collapsed.
	return previous == "" || current == "" || previous != current
}

func fallbackMessageDedupKey(msg Message, includeUser bool) string {
	if msg.Timestamp.IsZero() {
		return ""
	}
	role := strings.TrimSpace(msg.Role)
	content := strings.TrimSpace(msg.Content)
	if role == "" || content == "" {
		return ""
	}
	switch role {
	case "assistant", "assistant_commentary":
	case "user":
		if !includeUser {
			return ""
		}
	default:
		return ""
	}
	sum := sha256.Sum256([]byte(content))
	return "fallback:" + role + ":" + hex.EncodeToString(sum[:])
}

func withinMessageDedupWindow(left time.Time, right time.Time) bool {
	if left.IsZero() || right.IsZero() {
		return false
	}
	delta := right.Sub(left)
	if delta < 0 {
		delta = -delta
	}
	return delta <= fallbackMessageDedupWindow
}

func sourceMessageDedupKey(sourceID string) string {
	sourceID = strings.TrimSpace(sourceID)
	if sourceID == "" {
		return ""
	}
	return "source:" + sourceID
}

func projectPreviewMessage(msg Message) (Message, bool) {
	switch msg.Role {
	case "user":
		if shouldSkipFirstPrompt(msg.Content) {
			return Message{}, false
		}
		msg.Content = firstPromptTitleText(msg.Content)
	case "assistant", "assistant_commentary":
	default:
		return Message{}, false
	}
	msg.Content = strings.TrimSpace(msg.Content)
	return msg, msg.Content != ""
}

func appendMessage(ring *[]Message, msg Message, maxMessages int) {
	if maxMessages > 0 && len(*ring) >= maxMessages {
		*ring = append((*ring)[1:], msg)
		return
	}
	*ring = append(*ring, msg)
}

func parseLineMessages(line []byte) []Message {
	var env codexEnvelope
	if json.Unmarshal(line, &env) != nil {
		return nil
	}
	ts := parseTimestamp(env.Timestamp)

	switch env.Type {
	case "response_item":
		return parseResponseItem(env.Payload, ts)
	case "event_msg":
		return parseEventMsg(env.Payload, ts)
	case "item.completed":
		return parseItemCompletedLine(line, ts)
	case "turn.completed":
		return parseTurnCompletedLine(line, ts)
	case "turn.failed":
		return parseTurnFailedLine(line, ts)
	}
	switch env.Method {
	case "item/completed":
		return parseItemCompletedRaw(env.Params, ts)
	case "turn/completed":
		return parseTurnCompletedRaw(env.Params, ts)
	case "turn/failed":
		return parseTurnFailedRaw(env.Params, ts)
	}
	return nil
}

// parseResponseItem handles the main message types in Codex sessions.
func parseResponseItem(raw json.RawMessage, ts time.Time) []Message {
	var header struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &header) != nil {
		return nil
	}

	switch header.Type {
	case "message":
		var payload codexResponsePayload
		if json.Unmarshal(raw, &payload) != nil {
			return nil
		}
		return parseMessagePayload(payload, ts)
	case "agent_message", "assistant_message":
		var payload codexResponsePayload
		if json.Unmarshal(raw, &payload) != nil {
			return nil
		}
		return parseAgentMessagePayload(payload, ts)
	case "function_call":
		return parseFunctionCall(raw, ts)
	case "function_call_output":
		return parseFunctionCallOutput(raw, ts)
	case "custom_tool_call":
		var payload codexResponsePayload
		if json.Unmarshal(raw, &payload) != nil {
			return nil
		}
		return parseCustomToolCall(payload, ts)
	case "custom_tool_call_output":
		var payload codexResponsePayload
		if json.Unmarshal(raw, &payload) != nil {
			return nil
		}
		return parseCustomToolCallOutput(payload, ts)
	case "reasoning":
		return parseReasoning(raw, ts)
	}
	return nil
}

func parseAgentMessagePayload(payload codexResponsePayload, ts time.Time) []Message {
	text := firstNonEmptyString(
		extractContentText(payload.Message),
		extractContentText(payload.Text),
		extractContentText(payload.Content),
	)
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	role := "assistant"
	if strings.ToLower(payload.Phase) == "commentary" {
		role = "assistant_commentary"
	}
	return []Message{{Role: role, Content: text, Timestamp: ts, sourceID: messageSourceID(payload.Type, payload.ID)}}
}

func parseMessagePayload(payload codexResponsePayload, ts time.Time) []Message {
	role := strings.ToLower(payload.Role)

	// Skip developer/system messages
	if role != "user" && role != "assistant" {
		return nil
	}

	text := extractContentText(payload.Content)
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}

	// Skip system-injected user messages (AGENTS.md, environment_context, etc.)
	if role == "user" && shouldSkipFirstPrompt(text) {
		return nil
	}

	displayRole := role
	if role == "assistant" {
		phase := strings.ToLower(payload.Phase)
		if phase == "commentary" {
			displayRole = "assistant_commentary"
		}
	}

	return []Message{{Role: displayRole, Content: text, Timestamp: ts, sourceID: messageSourceID(payload.Type, payload.ID)}}
}

func parseFunctionCall(raw json.RawMessage, ts time.Time) []Message {
	var fc struct {
		ID        string          `json:"id"`
		CallID    string          `json:"call_id"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if json.Unmarshal(raw, &fc) != nil {
		return nil
	}
	name := fc.Name
	if name == "" {
		name = "function_call"
	}

	label := "Tool: " + name
	if args := formatJSONFieldText(fc.Arguments); args != "" {
		label += "\n" + args
	}

	return []Message{{Role: "tool", Content: label, Timestamp: ts, sourceID: messageSourceID("function_call", firstNonEmptyString(fc.ID, fc.CallID))}}
}

func parseFunctionCallOutput(raw json.RawMessage, ts time.Time) []Message {
	var fco struct {
		ID     string          `json:"id"`
		CallID string          `json:"call_id"`
		Output json.RawMessage `json:"output"`
	}
	if json.Unmarshal(raw, &fco) != nil {
		return nil
	}
	text := strings.TrimSpace(formatJSONFieldText(fco.Output))
	if text == "" {
		return nil
	}
	return []Message{{Role: "tool_result", Content: text, Timestamp: ts, sourceID: messageSourceID("function_call_output", firstNonEmptyString(fco.ID, fco.CallID))}}
}

func parseCustomToolCall(payload codexResponsePayload, ts time.Time) []Message {
	name := payload.Name
	if name == "" {
		name = "custom_tool"
	}
	label := "Tool: " + name
	text := extractContentText(payload.Content)
	if text != "" {
		label += "\n" + strings.TrimSpace(text)
	}
	return []Message{{Role: "tool", Content: label, Timestamp: ts, sourceID: messageSourceID(payload.Type, payload.ID)}}
}

func parseCustomToolCallOutput(payload codexResponsePayload, ts time.Time) []Message {
	text := extractContentText(payload.Content)
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	return []Message{{Role: "tool_result", Content: text, Timestamp: ts, sourceID: messageSourceID(payload.Type, payload.ID)}}
}

func parseReasoning(raw json.RawMessage, ts time.Time) []Message {
	var reasoning struct {
		ID      string `json:"id"`
		Type    string `json:"type"`
		Summary []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"summary"`
	}
	if json.Unmarshal(raw, &reasoning) != nil {
		return nil
	}
	var parts []string
	for _, item := range reasoning.Summary {
		if text := strings.TrimSpace(item.Text); text != "" {
			parts = append(parts, text)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return []Message{{Role: "thinking", Content: strings.Join(parts, "\n"), Timestamp: ts, sourceID: messageSourceID(reasoning.Type, reasoning.ID)}}
}

func parseEventMsg(raw json.RawMessage, ts time.Time) []Message {
	var event struct {
		ID      string          `json:"id"`
		Type    string          `json:"type"`
		Phase   string          `json:"phase"`
		Content json.RawMessage `json:"content"`
		Message json.RawMessage `json:"message"`
		Text    json.RawMessage `json:"text"`
		Payload json.RawMessage `json:"payload"`
	}
	if json.Unmarshal(raw, &event) != nil {
		return nil
	}

	// Preserve event user records for legacy/canonical history. Preview projection
	// normalizes and collapses them with response_item/user mirrors.
	if event.Type == "user_message" {
		text := strings.TrimSpace(firstNonEmptyString(
			extractContentText(event.Content),
			extractContentText(event.Message),
			extractContentText(event.Text),
		))
		if text != "" {
			return []Message{{Role: "user", Content: text, Timestamp: ts, sourceID: messageSourceID(event.Type, event.ID)}}
		}
	}
	if event.Type == "agent_message" || event.Type == "assistant_message" {
		text := firstNonEmptyString(
			extractContentText(event.Message),
			extractContentText(event.Text),
			extractContentText(event.Content),
			extractContentText(event.Payload),
		)
		text = strings.TrimSpace(text)
		if text == "" {
			return nil
		}
		role := "assistant"
		if strings.ToLower(event.Phase) == "commentary" {
			role = "assistant_commentary"
		}
		return []Message{{Role: role, Content: text, Timestamp: ts, sourceID: messageSourceID(event.Type, event.ID)}}
	}
	return nil
}

func parseItemCompletedLine(line []byte, ts time.Time) []Message {
	var env struct {
		Item    json.RawMessage `json:"item"`
		Payload json.RawMessage `json:"payload"`
		Params  json.RawMessage `json:"params"`
	}
	if json.Unmarshal(line, &env) != nil {
		return nil
	}
	if len(bytes.TrimSpace(env.Item)) > 0 {
		return parseCompletedItem(env.Item, ts)
	}
	if len(bytes.TrimSpace(env.Payload)) > 0 {
		return parseItemCompletedRaw(env.Payload, ts)
	}
	if len(bytes.TrimSpace(env.Params)) > 0 {
		return parseItemCompletedRaw(env.Params, ts)
	}
	return nil
}

func parseItemCompletedRaw(raw json.RawMessage, ts time.Time) []Message {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	var payload struct {
		Item json.RawMessage `json:"item"`
	}
	if json.Unmarshal(raw, &payload) == nil && len(bytes.TrimSpace(payload.Item)) > 0 {
		return parseCompletedItem(payload.Item, ts)
	}
	return parseCompletedItem(raw, ts)
}

func parseCompletedItem(raw json.RawMessage, ts time.Time) []Message {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	return parseResponseItem(raw, ts)
}

func parseTurnCompletedLine(line []byte, ts time.Time) []Message {
	var env struct {
		Payload json.RawMessage `json:"payload"`
		Params  json.RawMessage `json:"params"`
	}
	if json.Unmarshal(line, &env) != nil {
		return nil
	}
	if len(bytes.TrimSpace(env.Payload)) > 0 {
		if msgs := parseTurnCompletedRaw(env.Payload, ts); len(msgs) > 0 {
			return msgs
		}
	}
	if len(bytes.TrimSpace(env.Params)) > 0 {
		if msgs := parseTurnCompletedRaw(env.Params, ts); len(msgs) > 0 {
			return msgs
		}
	}
	return parseTurnCompletedRaw(json.RawMessage(line), ts)
}

func parseTurnCompletedRaw(raw json.RawMessage, ts time.Time) []Message {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	var payload struct {
		Turn struct {
			Items []json.RawMessage `json:"items"`
		} `json:"turn"`
		Items []json.RawMessage `json:"items"`
	}
	if json.Unmarshal(raw, &payload) != nil {
		return nil
	}
	items := payload.Turn.Items
	if len(items) == 0 {
		items = payload.Items
	}
	if len(items) == 0 {
		return nil
	}
	var out []Message
	for _, item := range items {
		out = append(out, parseCompletedItem(item, ts)...)
	}
	return out
}

func parseTurnFailedLine(line []byte, ts time.Time) []Message {
	var env struct {
		Payload json.RawMessage `json:"payload"`
		Params  json.RawMessage `json:"params"`
	}
	if json.Unmarshal(line, &env) != nil {
		return nil
	}
	if len(bytes.TrimSpace(env.Payload)) > 0 {
		if msgs := parseTurnFailedRaw(env.Payload, ts); len(msgs) > 0 {
			return msgs
		}
	}
	if len(bytes.TrimSpace(env.Params)) > 0 {
		if msgs := parseTurnFailedRaw(env.Params, ts); len(msgs) > 0 {
			return msgs
		}
	}
	return parseTurnFailedRaw(json.RawMessage(line), ts)
}

func parseTurnFailedRaw(raw json.RawMessage, ts time.Time) []Message {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	var payload struct {
		ID          string `json:"id"`
		TurnID      string `json:"turn_id"`
		TurnIDCamel string `json:"turnId"`
		Turn        struct {
			ID string `json:"id"`
		} `json:"turn"`
		Error struct {
			Code              string `json:"code"`
			Message           string `json:"message"`
			AdditionalDetails string `json:"additionalDetails"`
		} `json:"error"`
		Message   string `json:"message"`
		Code      string `json:"code"`
		WillRetry bool   `json:"willRetry"`
	}
	if json.Unmarshal(raw, &payload) != nil {
		return nil
	}
	text := firstNonEmptyString(
		payload.Error.Message,
		payload.Message,
		payload.Error.AdditionalDetails,
		payload.Error.Code,
		payload.Code,
	)
	if strings.TrimSpace(text) == "" && payload.WillRetry {
		text = "Codex stream disconnected; reconnecting"
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	sourceID := firstNonEmptyString(payload.ID, payload.TurnID, payload.TurnIDCamel, payload.Turn.ID)
	return []Message{{Role: "assistant_commentary", Content: text, Timestamp: ts, sourceID: messageSourceID("turn.failed", sourceID)}}
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func messageSourceID(kind string, id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	kind = strings.TrimSpace(kind)
	if kind == "" {
		kind = "item"
	}
	return kind + ":" + id
}

func formatJSONFieldText(raw json.RawMessage) string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return ""
	}
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return ""
		}
		return formatMaybeJSONText(s)
	}
	var parsed any
	if json.Unmarshal(raw, &parsed) == nil {
		if formatted, err := json.MarshalIndent(parsed, "", "  "); err == nil {
			return string(formatted)
		}
	}
	return string(raw)
}

func formatMaybeJSONText(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	var parsed any
	if json.Unmarshal([]byte(text), &parsed) == nil {
		if formatted, err := json.MarshalIndent(parsed, "", "  "); err == nil {
			return string(formatted)
		}
	}
	return text
}
