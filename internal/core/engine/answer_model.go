package engine

import (
	"context"
	"time"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
	"github.com/baaaaaaaka/codex-helper/internal/core/transcript"
)

type answerTurn struct{ thread, turn string }

func (e *Engine) rememberAnswerModels(thread string, outputs []transcript.Output) {
	for _, o := range outputs {
		if o.Kind != transcript.OutputEnd || thread == "" || o.TurnID == "" || o.AnswerModel == (transcript.AnswerModel{}) {
			continue
		}
		e.mirror.mu.Lock()
		// This is a hint for the runner, not a history index.
		if len(e.mirror.answerModels) >= 256 || e.mirror.answerModels == nil {
			e.mirror.answerModels = make(map[answerTurn]transcript.AnswerModel)
		}
		e.mirror.answerModels[answerTurn{thread, o.TurnID}] = o.AnswerModel
		e.mirror.mu.Unlock()
	}
}

func (e *Engine) answerModel(ctx context.Context, conv int64, thread, turn, path string) transcript.AnswerModel {
	if thread == "" || turn == "" {
		return transcript.AnswerModel{}
	}
	if e.mirror != nil {
		e.mirror.mu.Lock()
		model, ok := e.mirror.answerModels[answerTurn{thread, turn}]
		e.mirror.mu.Unlock()
		if ok {
			return model
		}
	}
	if path == "" && e.cfg.SessionsDir != "" {
		_ = e.st.Read(func(tx *store.Tx) (err error) {
			path, err = tx.AnswerSource(conv, thread)
			return err
		})
	}
	ctx, cancel := context.WithTimeout(ctx, max(50*time.Millisecond, e.t.answerModelLookup))
	defer cancel()
	if path == "" {
		path = transcript.RecentRollout(ctx, e.cfg.SessionsDir, thread)
	}
	if path == "" {
		return transcript.AnswerModel{}
	}
	return transcript.ReadAnswerModel(ctx, path, thread, turn)
}
