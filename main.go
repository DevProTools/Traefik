package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/dungkimtran3d/Traefik/pkg/provider/file"
)

func main() {
	fmt.Println("Traefik File Provider - Debounced Watcher Demo")
	fmt.Println("================================================")
	fmt.Println()

	// Create a debounced watcher with 200ms coalesce window.
	w, err := file.NewDebouncedWatcher(200 * time.Millisecond)
	if err != nil {
		log.Fatalf("Failed to create watcher: %v", err)
	}
	defer w.Close()

	// Watch a config directory (pass as arg or default to ./config).
	configDir := "./config"
	if len(os.Args) > 1 {
		configDir = os.Args[1]
	}

	if err := os.MkdirAll(configDir, 0755); err != nil {
		log.Fatalf("Failed to create config dir: %v", err)
	}
	if err := w.AddDir(configDir); err != nil {
		log.Fatalf("Failed to watch dir: %v", err)
	}

	fmt.Printf("Watching: %s\n\n", configDir)
	fmt.Println("Apply changes to files in that directory to see debounced reloads.")
	fmt.Println("Press Ctrl+C to exit.")
	fmt.Println()

	// Listen for config changes.
	go func() {
		for path := range w.Events() {
			data, err := file.ReadFileWithRetry(path, 3)
			if err != nil {
				log.Printf("Error reading %s: %v (will keep watching)", path, err)
				continue
			}
			log.Printf("Config changed: %s (%d bytes) - applying reload", filepath.Base(path), len(data))
		}
	}()

	// Graceful shutdown on signal.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	fmt.Println("\nShutting down...")
}
