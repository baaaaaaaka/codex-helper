package transcript

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// RecentRollout finds the initial rollout when app-server has not returned
// its path and the mirror has not discovered it. The native UUIDv7 gives the
// creation day, so this never walks the sessions tree.
func RecentRollout(ctx context.Context, sessions, thread string) string {
	if sessions == "" || len(thread) != 36 || thread[8] != '-' || thread[14] != '7' ||
		strings.ContainsAny(thread, `/\`) {
		return ""
	}
	ms, err := strconv.ParseInt(thread[:8]+thread[9:13], 16, 64)
	if err != nil {
		return ""
	}
	day := time.UnixMilli(ms).UTC()
	path := ""
	for _, delta := range []int{0, -1, 1} {
		if ctx.Err() != nil {
			return ""
		}
		dir := filepath.Join(sessions, day.AddDate(0, 0, delta).Format("2006/01/02"))
		f, err := os.Open(dir)
		if err != nil {
			continue
		}
		names, _ := f.Readdirnames(256)
		f.Close()
		for _, name := range names {
			if strings.HasPrefix(name, "rollout-") && strings.HasSuffix(name, "-"+thread+".jsonl") {
				if path != "" {
					return ""
				}
				path = filepath.Join(dir, name)
			}
		}
	}
	return path
}

// AnswerModel is evidence from turn_context records with an explicit turn ID.
// A conflicting model leaves the answer unattributed.
type AnswerModel struct {
	model, effort string
	conflict      bool
}

func (m AnswerModel) Settings() (model, effort string) {
	if m.conflict {
		return "", ""
	}
	return m.model, m.effort
}

func (m *AnswerModel) observe(ev Event) {
	if ev.Kind != KindTurnStarted || ev.TurnID == "" || ev.Info == nil {
		return
	}
	model := strings.TrimSpace(ev.Info.Model)
	if model == "" {
		return
	}
	if m.model != "" && m.model != model {
		m.conflict = true
		return
	}
	effort := ""
	if ev.Info.Effort != nil {
		effort = *ev.Info.Effort
	}
	if m.model == "" {
		m.model, m.effort = model, effort
	} else if m.effort != effort {
		m.effort = ""
	}
}

// ReadAnswerModel is the bounded fallback when a turn finishes before the
// mirror has read it. It verifies the header and reads only the recent tail
// of this file, without advancing the mirror cursor.
func ReadAnswerModel(ctx context.Context, path, thread, turn string) AnswerModel {
	const headerLimit = 256 << 10
	const tailLimit = 8 << 20
	if ctx.Err() != nil || thread == "" || turn == "" {
		return AnswerModel{}
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return AnswerModel{}
	}
	f, err := os.Open(path)
	if err != nil {
		return AnswerModel{}
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) {
		return AnswerModel{}
	}
	h := bufio.NewReader(io.NewSectionReader(f, 0, headerLimit))
	line, headEnd, over, cut, complete, _ := readLine(h)
	if !complete || over || cut {
		return AnswerModel{}
	}
	ev := ParseLine(Line{Data: line})
	if ev.Kind != KindSessionMeta || ev.ThreadID != thread {
		return AnswerModel{}
	}
	start := max(headEnd, actual.Size()-tailLimit)
	r := bufio.NewReaderSize(io.NewSectionReader(f, start, actual.Size()-start), 64<<10)
	if start > headEnd {
		var b [1]byte
		if _, err := f.ReadAt(b[:], start-1); err != nil {
			return AnswerModel{}
		}
		if b[0] != '\n' {
			readLine(r) // skip the partial record at the start of the window
		}
	}
	var model AnswerModel
	for ctx.Err() == nil {
		data, _, over, cut, complete, err := readLine(r)
		if !complete || err != nil {
			break
		}
		if over || cut {
			continue
		}
		// Only turn_context and task_complete can affect this lookup. Keep
		// escaped JSON on the full parser path, since an escaped type value
		// can still name either record.
		if !bytes.Contains(data, []byte("turn_context")) &&
			!bytes.Contains(data, []byte("task_complete")) &&
			!bytes.Contains(data, []byte(`\u`)) {
			continue
		}
		ev := ParseLine(Line{Data: data})
		if ev.TurnID != turn || (ev.ThreadID != "" && ev.ThreadID != thread) {
			continue
		}
		if ev.Kind == KindTurnComplete {
			after, err := f.Stat()
			if err == nil && after.Size() == actual.Size() && after.ModTime().Equal(actual.ModTime()) && ctx.Err() == nil {
				return model
			}
			break
		}
		model.observe(ev)
	}
	return AnswerModel{}
}
