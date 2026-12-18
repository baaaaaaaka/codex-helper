package store

import (
	"fmt"

	"github.com/baaaaaaaka/codex-helper/internal/sessionexclude"
)

// SuppressSessionDelivery drops pending local-mirror output and notices. A
// dropped row retains its delivery key for deduplication and recovery.
func (t *Tx) SuppressSessionDelivery(conv int64, thread, namespace, label, url string) error {
	for _, key := range []string{thread, namespace} {
		if key == "" {
			continue
		}
		prefix := "mirror:" + key + ":"
		if err := t.dropSessionOutput(`kind='mirror' AND delivery_key>=? AND delivery_key<?`, prefix, "mirror:"+key+";"); err != nil {
			return err
		}
		if _, err := t.exec(`DELETE FROM pending_notifications WHERE key>=? AND key<?`, prefix, "mirror:"+key+";"); err != nil {
			return err
		}
	}
	if conv == 0 {
		return nil
	}
	if err := t.dropSessionOutput(`delivery_key GLOB ?`, fmt.Sprintf("notify:local:%d:*", conv)); err != nil {
		return err
	}
	if url != "" {
		if err := t.dropSessionOutput(`(delivery_key GLOB 'announce:*' OR delivery_key GLOB 'notify:m[0-9a-f]*:*') AND instr(body,?)>0`, url); err != nil {
			return err
		}
	}
	if _, err := t.exec(`DELETE FROM pending_notifications WHERE conv_id=? AND kind='local'`, conv); err != nil {
		return err
	}
	if label != "" {
		if err := t.dropSessionOutput(`conv_id=? AND kind='notice' AND delivery_key GLOB ?`, conv, "ready:"+label+":*"); err != nil {
			return err
		}
	}
	return nil
}

func (t *Tx) dropSessionOutput(where string, args ...any) error {
	_, err := t.exec(`UPDATE outbox SET state='dropped',recovery_review=0,note='session directory excluded'
		WHERE (state IN ('queued','sending','unknown') OR (state='dropped' AND recovery_review=1)) AND (`+where+`)`, args...)
	return err
}

// ReleaseExcludedSessionProgress lets already-completed Teams tasks deliver
// their finals when the corresponding local transcript reader is suppressed.
func (t *Tx) ReleaseExcludedSessionProgress(conv int64) error {
	rows, err := collect(scanTurn)(t.rows(`SELECT `+turnCols+` FROM turns WHERE id IN
		(SELECT hold_turn FROM outbox WHERE conv_id=? AND hold_turn IS NOT NULL AND state='queued')`, conv))
	if err != nil {
		return err
	}
	for _, tr := range rows {
		if terminalTurnState(tr.State) {
			if err := t.CompleteTranscriptProgress(tr.ID, tr.CodexTurnID); err != nil {
				return err
			}
		}
	}
	return nil
}

// SuppressImportDelivery drops parts of a cancelled local history import.
func (t *Tx) SuppressImportDelivery(id int64) error {
	return t.dropSessionOutput(`delivery_key GLOB ?`, fmt.Sprintf("import:%d:*", id))
}

// SessionExclusionState reads the policy last applied by Teams and its
// suppressed source marks in the same snapshot.
func (s *Store) SessionExclusionState() (sessionexclude.Roots, map[string]string, error) {
	var roots sessionexclude.Roots
	marked := map[string]string{}
	err := s.Read(func(tx *Tx) error {
		paths, err := collect(func(sc scanner) (string, error) {
			var path string
			err := sc.Scan(&path)
			return path, err
		})(tx.rows(`SELECT path FROM applied_session_exclusion_roots ORDER BY path`))
		if err != nil {
			return err
		}
		roots = paths
		rows, err := tx.rows(`SELECT s.path,e.cwd FROM excluded_transcript_sources e JOIN transcript_sources s ON s.id=e.source_id WHERE e.cwd IS NOT NULL`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var path, cwd string
			if err := rows.Scan(&path, &cwd); err != nil {
				return err
			}
			marked[path] = cwd
		}
		return rows.Err()
	})
	return roots, marked, err
}

func (t *Tx) SetAppliedSessionExclusions(roots sessionexclude.Roots) error {
	if _, err := t.exec(`DELETE FROM applied_session_exclusion_roots`); err != nil {
		return err
	}
	for _, path := range roots {
		if _, err := t.exec(`INSERT INTO applied_session_exclusion_roots(path) VALUES(?)`, path); err != nil {
			return err
		}
	}
	return nil
}

func (t *Tx) SetExcludedTranscript(id int64, cwd string) error {
	_, err := t.exec(`INSERT INTO excluded_transcript_sources(source_id,cwd) VALUES(?,?)
		ON CONFLICT(source_id) DO UPDATE SET cwd=excluded.cwd WHERE cwd IS NOT excluded.cwd`, id, cwd)
	return err
}

// ResumeExcludedTranscript removes the active mark and records where newly
// visible history starts, including when that source has no Teams chat yet.
func (t *Tx) ResumeExcludedTranscript(id, offset int64) error {
	_, err := t.exec(`INSERT INTO excluded_transcript_sources(source_id,resume_offset) VALUES(?,?)
		ON CONFLICT(source_id) DO UPDATE SET cwd=NULL,resume_offset=excluded.resume_offset`, id, offset)
	return err
}

func (t *Tx) ExcludedTranscriptResumeOffset(id int64) (int64, error) {
	var offset int64
	err := t.row(`SELECT COALESCE((SELECT resume_offset FROM excluded_transcript_sources WHERE source_id=?),0)`, id).Scan(&offset)
	return offset, err
}
