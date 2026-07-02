// File Watcher - Watch for file changes with callbacks
package automation

import (
	"fmt"
	"log"
	"path/filepath"

	"github.com/fsnotify/fsnotify"
)

// FileWatcher watches a directory for file changes
type FileWatcher struct {
	watchPath string
	onChange  func(string)
	onCreate  func(string)
	onDelete  func(string)
	recursive bool
	patterns  []string
	observer  *fsnotify.Watcher
	running   bool
}

// NewFileWatcher creates a new file watcher
func NewFileWatcher(watchPath string, onChange func(string)) *FileWatcher {
	return &FileWatcher{
		watchPath: watchPath,
		onChange:  onChange,
		onCreate:  func(string) {},
		onDelete:  func(string) {},
		recursive: true,
		patterns:  []string{"*"},
	}
}

// OnCreate sets the callback for file creation
func (w *FileWatcher) OnCreate(fn func(string)) {
	w.onCreate = fn
}

// OnDelete sets the callback for file deletion
func (w *FileWatcher) OnDelete(fn func(string)) {
	w.onDelete = fn
}

// SetRecursive sets whether to watch recursively
func (w *FileWatcher) SetRecursive(recursive bool) {
	w.recursive = recursive
}

// SetPatterns sets the file patterns to watch
func (w *FileWatcher) SetPatterns(patterns []string) {
	w.patterns = patterns
}

// Start begins watching the directory
func (w *FileWatcher) Start() error {
	if w.running {
		log.Println("File watcher already running")
		return nil
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("failed to create watcher: %w", err)
	}
	w.observer = watcher

	// Add watch path
	err = w.observer.Add(w.watchPath)
	if err != nil {
		return fmt.Errorf("failed to watch path: %w", err)
	}

	w.running = true
	log.Printf("Started watching %s", w.watchPath)

	go w.watchLoop()

	return nil
}

// Stop stops watching
func (w *FileWatcher) Stop() {
	if w.observer != nil && w.running {
		w.observer.Close()
		w.running = false
		log.Printf("Stopped watching %s", w.watchPath)
	}
}

func (w *FileWatcher) watchLoop() {
	for {
		select {
		case event, ok := <-w.observer.Events:
			if !ok {
				return
			}
			w.handleEvent(event)
		case err, ok := <-w.observer.Errors:
			if !ok {
				return
			}
			log.Printf("Watcher error: %v", err)
		}
	}
}

func (w *FileWatcher) handleEvent(event fsnotify.Event) {
	path := event.Name

	// Check patterns
	if !w.matchesPatterns(path) {
		return
	}

	if event.Op&fsnotify.Write == fsnotify.Write || event.Op&fsnotify.Create == fsnotify.Create {
		w.onChange(path)
	}
	if event.Op&fsnotify.Create == fsnotify.Create {
		w.onCreate(path)
	}
	if event.Op&fsnotify.Remove == fsnotify.Remove {
		w.onDelete(path)
	}

	// If new directory created and recursive, add it
	if event.Op&fsnotify.Create == fsnotify.Create && w.recursive {
		info, err := os.Stat(path)
		if err == nil && info.IsDir() {
			w.observer.Add(path)
		}
	}
}

func (w *FileWatcher) matchesPatterns(path string) bool {
	name := filepath.Base(path)
	for _, pattern := range w.patterns {
		matched, _ := filepath.Match(pattern, name)
		if matched {
			return true
		}
	}
	return false
}