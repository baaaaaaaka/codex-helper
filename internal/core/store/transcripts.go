package store

import (
	"context"
	"database/sql"
	"fmt"
)

// Source reads a transcript source by path.
func (t *Tx) Source(path string) (TranscriptSource, bool, error) {
	return one(t.row(`SELECT `+sourceCols+` FROM transcript_sources WHERE path = ?`, path), scanSource)
}

// SourceByID reads a transcript source by id.
func (t *Tx) SourceByID(id int64) (TranscriptSource, bool, error) {
	return one(t.row(`SELECT `+sourceCols+` FROM transcript_sources WHERE id = ?`, id), scanSource)
}

// AnswerSource finds the tracked rollout for this conversation and thread.
// A second tracked copy would make the filename ambiguous.
func (t *Tx) AnswerSource(conv int64, thread string) (string, error) {
	rows, err := collect(func(s scanner) (string, error) {
		var path string
		err := s.Scan(&path)
		return path, err
	})(t.rows(`SELECT path FROM transcript_sources WHERE conv_id=? AND thread_id=? AND state='tracking' LIMIT 2`, conv, thread))
	if err != nil || len(rows) != 1 {
		return "", err
	}
	return rows[0], nil
}

// UpsertSource inserts a source (with its initial offset) or updates the
// metadata of an existing one: thread, conversation, state and the observed
// size/mtime/inode. It never moves an existing offset; use AdvanceSource.
// Nothing is written when nothing changed.
func (t *Tx) UpsertSource(src TranscriptSource) (int64, error) {
	return t.upsertSource(src, func(args ...any) *sql.Row { return t.row(upsertSourceSQL, args...) })
}

// UpsertSources is UpsertSource for several sources in order, with the
// statement prepared once for all of them. It returns their ids.
func (t *Tx) UpsertSources(srcs []TranscriptSource) ([]int64, error) {
	if len(srcs) == 0 {
		return nil, nil
	}
	stmt, err := t.tx.PrepareContext(context.Background(), upsertSourceSQL)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	row := func(args ...any) *sql.Row { return stmt.QueryRowContext(context.Background(), args...) }
	ids := make([]int64, 0, len(srcs))
	for _, src := range srcs {
		id, err := t.upsertSource(src, row)
		if err != nil {
			return ids, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

const upsertSourceSQL = `INSERT INTO transcript_sources(path,thread_id,conv_id,state,offset,line,size,mtime,inode,updated_at)
VALUES (?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(path) DO UPDATE SET thread_id=excluded.thread_id, conv_id=excluded.conv_id, state=excluded.state,
  size=excluded.size, mtime=excluded.mtime, inode=excluded.inode, updated_at=excluded.updated_at
WHERE thread_id IS NOT excluded.thread_id OR conv_id IS NOT excluded.conv_id OR state IS NOT excluded.state
   OR size IS NOT excluded.size OR mtime IS NOT excluded.mtime OR inode IS NOT excluded.inode
RETURNING id`

func (t *Tx) upsertSource(src TranscriptSource, row func(args ...any) *sql.Row) (int64, error) {
	if src.Offset < 0 || src.Line < 0 {
		return 0, fmt.Errorf("%w: negative offset", ErrState)
	}
	var id int64
	err := row(src.Path, nullStr(src.ThreadID), nullInt(src.ConvID), src.State, src.Offset, src.Line,
		src.Size, src.MTime, nullInt(src.Inode), t.now).Scan(&id)
	if err == nil {
		return id, nil
	}
	// The conflict update was skipped (unchanged): RETURNING yields no row.
	cur, ok, err2 := t.Source(src.Path)
	if err2 != nil {
		return 0, err2
	}
	if !ok {
		return 0, err
	}
	return cur.ID, nil
}

// AdvanceSource moves a source's processed position and enqueues the
// messages produced from the records before it, in one transaction (the
// progress-with-output invariant, §3.9). Re-running from an older offset
// re-enqueues the same delivery keys, which are no-ops. An unchanged call
// writes nothing. The offset never goes back to 0 once it had progress.
func (t *Tx) AdvanceSource(id, offset, line, size, mtime, inode int64, outputs []OutMsg) error {
	cur, ok, err := t.SourceByID(id)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: transcript source %d", ErrNotFound, id)
	}
	if offset < 0 || line < 0 || (offset == 0 && cur.Offset > 0) {
		return fmt.Errorf("%w: source %d offset %d -> %d", ErrState, id, cur.Offset, offset)
	}
	if len(outputs) > 0 {
		if cur.ConvID == 0 {
			return fmt.Errorf("%w: source %d has no conversation", ErrState, id)
		}
		if _, err := t.Enqueue(cur.ConvID, outputs); err != nil {
			return err
		}
	}
	if cur.Offset == offset && cur.Line == line && cur.Size == size && cur.MTime == mtime && cur.Inode == inode {
		return nil
	}
	_, err = t.exec(`UPDATE transcript_sources SET offset = ?, line = ?, size = ?, mtime = ?, inode = ?, updated_at = ? WHERE id = ?`,
		offset, line, size, mtime, nullInt(inode), t.now, id)
	return err
}

// RewindSource binds a source to conversation conv in state and moves its
// processed position back to the start of the file (a history import,
// F-MIR-5): the file is read again from its first record. Records already
// delivered keep their delivery keys, so re-reading posts none of them
// twice.
func (t *Tx) RewindSource(id, conv int64, state string) error {
	if err := t.DeleteMirrorCheckpoint(id); err != nil {
		return err
	}
	res, err := t.exec(`UPDATE transcript_sources SET offset = 0, line = 0, conv_id = ?, state = ?, updated_at = ? WHERE id = ?`,
		nullInt(conv), state, t.now, id)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return fmt.Errorf("%w: transcript source %d", ErrNotFound, id)
	}
	return nil
}

// ThreadConvs lists the conversations bound to Codex thread threadID,
// oldest first: the in-transaction check that a thread gets one open work
// chat (a history import racing discovery, F-MIR-5).
func (t *Tx) ThreadConvs(threadID string) ([]int64, error) {
	rows, err := t.rows(`SELECT conv_id FROM threads WHERE thread_id = ? ORDER BY conv_id`, threadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// Sources lists every transcript source (loaded once at start; unchanged
// files are then detected by stat against this copy, without DB access).
func (s *Store) Sources() ([]TranscriptSource, error) {
	return collect(scanSource)(s.r.QueryContext(context.Background(), `SELECT `+sourceCols+` FROM transcript_sources ORDER BY id`))
}

// SetGate records a throttling gate (Retry-After) that must survive restart.
func (t *Tx) SetGate(key string, until int64, reason string) error {
	_, err := t.exec(`INSERT INTO gates(key,until,reason) VALUES (?,?,?)
ON CONFLICT(key) DO UPDATE SET until = excluded.until, reason = excluded.reason
WHERE excluded.until > gates.until`, key, until, nullStr(reason))
	return err
}

// Gates returns the unexpired gates.
func (s *Store) Gates(now int64) ([]Gate, error) {
	rows, err := s.r.QueryContext(context.Background(), `SELECT key,until,COALESCE(reason,'') FROM gates WHERE until > ? ORDER BY key`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Gate
	for rows.Next() {
		var g Gate
		if err := rows.Scan(&g.Key, &g.Until, &g.Reason); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}
