package config

import (
	"path/filepath"
	"testing"
)

func TestSessionExclusionsExtendExistingConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.sqlite")
	s, err := NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	enabled := true
	if err := s.Save(Config{ProxyEnabled: &enabled, Profiles: []Profile{{ID: "existing", Name: "existing profile"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`DROP TABLE session_exclusions`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = NewStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if roots, err := s.SessionExclusions(); err != nil || len(roots) != 0 {
		t.Fatalf("existing config has exclusions %v: %v", roots, err)
	}
	exclude := filepath.Join(t.TempDir(), "private")
	if err := s.ChangeSessionExclusion(exclude, true); err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(c *Config) error {
		c.Defaults.Model = "example"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load()
	if err != nil || got.ProxyEnabled == nil || !*got.ProxyEnabled || len(got.Profiles) != 1 || got.Profiles[0].ID != "existing" {
		t.Fatalf("existing config changed: %+v, %v", got, err)
	}
	if roots, err := s.SessionExclusions(); err != nil || len(roots) != 1 || !roots.Matches(filepath.Join(exclude, "child")) {
		t.Fatalf("exclusion lost after config update: %v, %v", roots, err)
	}
}
