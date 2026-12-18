package config

import (
	"database/sql"

	"github.com/baaaaaaaka/codex-helper/internal/sessionexclude"
)

const sessionExclusionsSchema = `CREATE TABLE IF NOT EXISTS session_exclusions(path_key TEXT PRIMARY KEY, path TEXT NOT NULL)`

// SessionExclusions reads only the configured roots.
func (s *Store) SessionExclusions() (sessionexclude.Roots, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureDB(); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT path FROM session_exclusions ORDER BY path`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var roots sessionexclude.Roots
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, err
		}
		roots = append(roots, path)
	}
	return roots, rows.Err()
}

// ChangeSessionExclusion adds or removes a directory in one transaction.
func (s *Store) ChangeSessionExclusion(path string, add bool) error {
	root, err := sessionexclude.Root(path)
	if err != nil {
		return err
	}
	key := sessionexclude.Key(root)
	return s.write(func(tx *sql.Tx) error {
		if add {
			_, err := tx.Exec(`INSERT INTO session_exclusions(path_key,path) VALUES(?,?) ON CONFLICT(path_key) DO NOTHING`, key, root)
			return err
		}
		_, err := tx.Exec(`DELETE FROM session_exclusions WHERE path_key=?`, key)
		return err
	})
}
