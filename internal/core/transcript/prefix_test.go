package transcript

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestCompletePrefixUsesSnapshotAndCompleteRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollout.jsonl")
	long := bytes.Repeat([]byte{'a'}, 3*(128<<10))
	complete := append([]byte("first\n"), long...)
	complete = append(complete, '\n')
	data := append(append([]byte{}, complete...), []byte("unfinished")...)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	snapshot, err := Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(data, []byte("\nlater\n")...), 0600); err != nil {
		t.Fatal(err)
	}
	off, lines, err := CompletePrefix(path, snapshot)
	if err != nil || off != int64(len(complete)) || lines != 2 {
		t.Fatalf("offset %d, lines %d, error %v", off, lines, err)
	}
}

func BenchmarkCompletePrefix(b *testing.B) {
	path := filepath.Join(b.TempDir(), "rollout.jsonl")
	data := bytes.Repeat([]byte("{\"event\":\"fixture\"}\n"), 1<<20)
	if err := os.WriteFile(path, data, 0600); err != nil {
		b.Fatal(err)
	}
	snapshot, err := Stat(path)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(snapshot.Size)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := CompletePrefix(path, snapshot); err != nil {
			b.Fatal(err)
		}
	}
}
