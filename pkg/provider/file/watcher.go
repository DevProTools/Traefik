package file

import (
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// DebouncedWatcher wraps fsnotify.Watcher with debouncing, atomic-write
// support, and error recovery so that rapid consecutive writes never
// stall or permanently break the watcher loop.
type DebouncedWatcher struct {
	watcher *fsnotify.Watcher

	// watchedDirs tracks the set of directories we are watching.
	watchedDirs map[string]bool
	mu          sync.Mutex

	// Debounce control.
	debounceWindow time.Duration
	timer          *time.Timer
	timerMu        sync.Mutex

	// lifecycle
	done   chan struct{}
	events chan string // coalesced file-change notifications
}

// NewDebouncedWatcher creates a watcher that coalesces events within
// debounceWindow and reliably recovers from errors.
func NewDebouncedWatcher(debounceWindow time.Duration) (*DebouncedWatcher, error) {
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	dw := &DebouncedWatcher{
		watcher:        w,
		watchedDirs:    make(map[string]bool),
		debounceWindow: debounceWindow,
		done:           make(chan struct{}),
		events:         make(chan string, 100),
	}
	go dw.loop()
	return dw, nil
}

// AddDir adds a directory to the watch list (recursive).
func (dw *DebouncedWatcher) AddDir(root string) error {
	dw.mu.Lock()
	defer dw.mu.Unlock()
	return filepath.Walk(root, func(path string, fi os.FileInfo, err error) error {
		if err != nil || !fi.IsDir() {
			return err
		}
		if dw.watchedDirs[path] {
			return nil
		}
		if err := dw.watcher.Add(path); err != nil {
			log.Printf("watcher: add %s: %v", path, err)
			return err
		}
		dw.watchedDirs[path] = true
		return nil
	})
}

// Events returns a read-only channel of debounced file-change paths.
func (dw *DebouncedWatcher) Events() <-chan string {
	return dw.events
}

// Close terminates the watcher.
func (dw *DebouncedWatcher) Close() {
	close(dw.done)
	dw.watcher.Close()
}

// loop is the main event-processing goroutine.
func (dw *DebouncedWatcher) loop() {
	for {
		select {
		case <-dw.done:
			return
		case event, ok := <-dw.watcher.Events:
			if !ok {
				return
			}
			dw.handleEvent(event)
		case err, ok := <-dw.watcher.Errors:
			if !ok {
				return
			}
			log.Printf("watcher error: %v; attempting recovery", err)
			dw.recoverWatcher()
		}
	}
}

// handleEvent processes a single fsnotify event and resets the debounce timer.
func (dw *DebouncedWatcher) handleEvent(event fsnotify.Event) {
	// For atomic writes (temp file -> rename), we need to re-add the final
	// file path because rename/remove events on the target cause fsnotify
	// to lose the watch on the renamed-away inode.
	if event.Op&(fsnotify.Rename|fsnotify.Remove|fsnotify.Chmod) != 0 {
		dw.reAddPaths(event.Name)
	}

	// Reset the debounce timer.
	dw.timerMu.Lock()
	if dw.timer != nil {
		dw.timer.Stop()
	}
	dw.timer = time.AfterFunc(dw.debounceWindow, func() {
		select {
		case dw.events <- event.Name:
		default:
		}
	})
	dw.timerMu.Unlock()
}

// reAddPaths re-adds the parent directory of a removed/renamed file to ensure
// the watch is not lost after atomic replacement.
func (dw *DebouncedWatcher) reAddPaths(path string) {
	dir := filepath.Dir(path)
	if err := dw.watcher.Remove(dir); err != nil {
		// It may already be removed; that is fine.
	}
	if err := dw.watcher.Add(dir); err != nil {
		log.Printf("watcher: re-add %s: %v", dir, err)
	}
}

// recoverWatcher attempts to re-create the underlying watcher when a fatal
// channel error occurs, re-adding all previously watched directories.
func (dw *DebouncedWatcher) recoverWatcher() {
	dw.mu.Lock()
	defer dw.mu.Unlock()

	old := dw.watcher
	newW, err := fsnotify.NewWatcher()
	if err != nil {
		log.Printf("watcher recovery failed: %v", err)
		return
	}
	dw.watcher = newW
	old.Close()

	// Re-add every tracked directory.
	for dir := range dw.watchedDirs {
		if err := dw.watcher.Add(dir); err != nil {
			log.Printf("watcher recovery: re-add %s: %v", dir, err)
		}
	}
	log.Println("watcher recovery complete")
}

// ReadFileWithRetry reads a file and retries on partial-write errors.
func ReadFileWithRetry(path string, maxRetries int) ([]byte, error) {
	var data []byte
	var err error
	for i := 0; i < maxRetries; i++ {
		data, err = os.ReadFile(path)
		if err == nil {
			return data, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return nil, err
}
