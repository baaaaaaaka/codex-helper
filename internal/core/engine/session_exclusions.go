package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/baaaaaaaka/codex-helper/internal/core/store"
	"github.com/baaaaaaaka/codex-helper/internal/core/transcript"
)

const mirrorExcluded = "directory-excluded" // in-memory discovery state

var errExcludedSourceUnavailable = errors.New("excluded transcript unavailable")

// reconcileSessionExclusions runs before the sender and mirror workers.
// The source mark survives a restart, so reopening a directory skips its
// excluded history while keeping the original bound chat and delivery keys.
func (e *Engine) reconcileSessionExclusions(srcs []store.TranscriptSource) ([]store.TranscriptSource, error) {
	previous, marked, err := e.st.SessionExclusionState()
	if err != nil {
		return nil, err
	}
	roots := e.cfg.SessionExclusions
	if len(roots) == 0 && len(previous) == 0 && len(marked) == 0 {
		return srcs, nil
	}

	// A file created while the service was stopped or before discovery
	// reached its date directory may have no source row yet.
	if slices.ContainsFunc(previous, func(path string) bool { return !roots.Matches(path) }) {
		known := make(map[string]bool, len(srcs))
		for _, src := range srcs {
			known[src.Path] = true
		}
		found, err := transcript.Walk(e.cfg.SessionsDir)
		if err != nil {
			return nil, err
		}
		for _, f := range found {
			if known[f.Path] {
				continue
			}
			m, err := e.readMeta(f.Path)
			if err != nil || !previous.Matches(m.Cwd) || roots.Matches(m.Cwd) || !m.Interactive() || m.Subagent() {
				continue
			}
			srcs = append(srcs, store.TranscriptSource{Path: f.Path, ThreadID: m.ID, State: store.SrcBaseline})
			marked[f.Path] = m.Cwd
		}
	}

	jobs, err := e.st.ImportJobs()
	if err != nil {
		return nil, err
	}
	for _, j := range jobs {
		if len(roots) == 0 || !roots.Matches(e.sessionCwd(j.Conv, j.Thread, e.importPath(j))) {
			continue
		}
		if err := e.update(func(tx *store.Tx) error {
			if err := tx.SuppressImportDelivery(j.ID); err != nil {
				return err
			}
			if err := tx.DeleteImportJob(j.ID); err != nil {
				return err
			}
			if j.Kind == importNew {
				conv, found, err := tx.Conversation(j.Conv)
				if err != nil {
					return err
				}
				if found && conv.State == store.ConvCreating {
					return tx.SetMeta(discoveredKey(j.Conv), discoveredPending)
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	visible := srcs[:0]
	for _, src := range srcs {
		recorded := marked[src.Path]
		cwd := recorded
		if cwd == "" && (len(roots) != 0 || len(previous) != 0) {
			cwd = e.sessionCwd(src.ConvID, src.ThreadID, src.Path)
		}
		switch {
		case roots.Matches(cwd):
			if recorded == "" || !slices.Equal(roots, previous) {
				if err := e.recordExcludedSource(src, cwd); err != nil {
					return nil, err
				}
			} else if src.ConvID != 0 {
				if err := e.update(func(tx *store.Tx) error { return tx.ReleaseExcludedSessionProgress(src.ConvID) }); err != nil {
					return nil, err
				}
			}
			e.mirror.known[src.Path] = mirrorExcluded
			continue
		case cwd != "" && (recorded != "" || previous.Matches(cwd)):
			updated, err := e.resumeExcludedSource(src)
			if err != nil {
				if errors.Is(err, errExcludedSourceUnavailable) {
					// Keep the mark across a second restart if the file is absent.
					if recorded == "" {
						if err := e.recordExcludedSource(src, cwd); err != nil {
							return nil, err
						}
					}
					e.mirror.reopen[src.Path] = src
					continue
				}
				return nil, err
			}
			src = updated
		}
		visible = append(visible, src)
	}
	if !slices.Equal(roots, previous) {
		if err := e.update(func(tx *store.Tx) error { return tx.SetAppliedSessionExclusions(roots) }); err != nil {
			return nil, err
		}
	}
	return visible, nil
}

// A binding supplies the directory when the local rollout was moved or is
// temporarily unavailable. Check the rollout for unbound or old threads.
func (e *Engine) sessionCwd(conv int64, thread, path string) string {
	if path != "" {
		if m, err := e.readMeta(path); err == nil && m.ID == thread && m.Cwd != "" {
			return m.Cwd
		}
	}
	e.mu.Lock()
	cs := e.convs[conv]
	if cs != nil && cs.threadID == thread && cs.cwd != "" {
		cwd := cs.cwd
		e.mu.Unlock()
		return cwd
	}
	e.mu.Unlock()
	return ""
}

func (e *Engine) sourceDirectoryExcluded(src store.TranscriptSource) bool {
	return len(e.cfg.SessionExclusions) != 0 && e.cfg.SessionExclusions.Matches(e.sessionCwd(src.ConvID, src.ThreadID, src.Path))
}

func (e *Engine) recordExcludedSource(src store.TranscriptSource, cwd string) error {
	e.mu.Lock()
	if src.ConvID == 0 {
		src.ConvID = e.byThread[src.ThreadID]
	}
	var label, url string
	var creating bool
	if cs := e.convs[src.ConvID]; cs != nil {
		label, url = cs.label, cs.url
		creating = cs.state == store.ConvCreating
	}
	e.mu.Unlock()
	return e.update(func(tx *store.Tx) error {
		if src.ID == 0 {
			if src.State == "" {
				src.State = store.SrcBaseline
			}
			id, err := tx.UpsertSource(src)
			if err != nil {
				return err
			}
			src.ID = id
		}
		ns, _, err := tx.Meta(mirrorNSKey(src.ID))
		if err != nil {
			return err
		}
		var discovered string
		if src.ConvID != 0 {
			discovered, _, err = tx.Meta(discoveredKey(src.ConvID))
			if err != nil {
				return err
			}
		}
		if discovered == "" || creating {
			label = "" // a normal Teams work chat retains its ready messages
		}
		if err := tx.SuppressSessionDelivery(src.ConvID, src.ThreadID, ns, label, url); err != nil {
			return err
		}
		if src.ConvID != 0 {
			if err := tx.ReleaseExcludedSessionProgress(src.ConvID); err != nil {
				return err
			}
		}
		if creating && discovered != "" {
			if err := tx.SetMeta(discoveredKey(src.ConvID), discoveredPending); err != nil {
				return err
			}
		}
		return tx.SetExcludedTranscript(src.ID, cwd)
	})
}

func (e *Engine) resumeExcludedSource(src store.TranscriptSource) (store.TranscriptSource, error) {
	info, err := e.statFile(src.Path)
	if err != nil {
		return src, fmt.Errorf("%w: %v", errExcludedSourceUnavailable, err)
	}
	m, err := e.readMeta(src.Path)
	if err != nil {
		return src, fmt.Errorf("%w: %v", errExcludedSourceUnavailable, err)
	}
	if m.ID != src.ThreadID {
		return src, fmt.Errorf("%w: %q has changed thread", errExcludedSourceUnavailable, src.Path)
	}
	off, line, err := transcript.CompletePrefix(src.Path, info)
	if err != nil {
		return src, fmt.Errorf("%w: %v", errExcludedSourceUnavailable, err)
	}
	if src.ConvID == 0 {
		e.mu.Lock()
		src.ConvID = e.byThread[src.ThreadID]
		e.mu.Unlock()
	}
	src.State = store.SrcBaseline
	if src.ConvID != 0 && e.convOpen(src.ConvID) {
		src.State = store.SrcTracking
	}
	src.Offset, src.Line = off, line
	src.Size, src.MTime, src.Inode = max(info.Size, off), ms(info.MTime), info.Inode
	err = e.update(func(tx *store.Tx) error {
		id, err := tx.UpsertSource(src)
		if err != nil {
			return err
		}
		src.ID = id
		if err := tx.RewindSource(id, src.ConvID, src.State); err != nil {
			return err
		}
		if err := tx.AdvanceSource(id, off, line, src.Size, src.MTime, src.Inode, nil); err != nil {
			return err
		}
		if err := tx.DeleteHistoryCheck(src.Path); err != nil {
			return err
		}
		if err := tx.DeleteMeta(realignKey(id)); err != nil {
			return err
		}
		return tx.ResumeExcludedTranscript(id, off)
	})
	return src, err
}

// applyDirectoryExclusion runs before discovery can inspect prompts or create
// a Teams chat. Successful exclusions stay out of the poll loop.
func (e *Engine) applyDirectoryExclusion(src store.TranscriptSource, m transcript.SessionMeta) bool {
	if !e.cfg.SessionExclusions.Matches(m.Cwd) {
		return false
	}
	if err := e.recordExcludedSource(src, m.Cwd); err != nil {
		e.logf("exclude local session %s: %v", m.ID, err)
		return true
	}
	e.mirror.mu.Lock()
	e.mirror.known[src.Path] = mirrorExcluded
	delete(e.mirror.checked, src.Path)
	e.mirror.mu.Unlock()
	return true
}

func (e *Engine) retryExcludedSource(ctx context.Context, f transcript.Found) bool {
	src, ok := e.mirror.reopen[f.Path]
	if !ok {
		return false
	}
	if ctx.Err() == nil {
		resumed, err := e.resumeExcludedSource(src)
		if err == nil {
			delete(e.mirror.reopen, f.Path)
			if resumed.State == store.SrcTracking {
				e.track(resumed, resumed.Offset)
			} else {
				e.recordBaseline([]store.TranscriptSource{resumed})
			}
		} else {
			e.logf("resume excluded session %s: %v", src.ThreadID, err)
		}
	}
	return true
}

func (e *Engine) skipExcludedSource(f *mirrorFile) bool {
	if len(e.cfg.SessionExclusions) == 0 {
		return false
	}
	e.mirror.mu.Lock()
	excluded := e.mirror.known[f.src.Path] == mirrorExcluded
	e.mirror.mu.Unlock()
	return excluded
}
