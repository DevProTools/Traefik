package file

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDebouncedWatcher(t *testing.T) {
	dir := t.TempDir()
	w, err := NewDebouncedWatcher(100 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if err := w.AddDir(dir); err != nil {
		t.Fatal(err)
	}

	// Simulate rapid consecutive writes (20 writes in 500ms).
	for i := 0; i < 20; i++ {
		path := filepath.Join(dir, "config.yaml")
		if err := os.WriteFile(path, []byte("key: value\n"), 0644); err != nil {
			t.Fatal(err)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Wait for debounce to fire.
	select {
	case <-w.Events():
		// OK - debounce coalesced the events into one notification.
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for debounced event")
	}
}

func TestAtomicWrite(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "config.yaml")
	w, err := NewDebouncedWatcher(100 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.AddDir(dir); err != nil {
		t.Fatal(err)
	}

	// Simulate atomic write: temp -> rename.
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, []byte("data"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, target); err != nil {
		t.Fatal(err)
	}

	select {
	case <-w.Events():
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out after atomic write")
	}
}

func TestReadFileWithRetry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.txt")
	if err := os.WriteFile(path, []byte("hello"), 0644); err != nil {
		t.Fatal(err)
	}
	data, err := ReadFileWithRetry(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "hello" {
		t.Fatalf("got %q, want %q", string(data), "hello")
	}
}
