// Log Aggregator - Tail and aggregate logs
package automation

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// LogAggregator tails and aggregates logs from multiple sources
type LogAggregator struct {
	logPaths       []string
	pattern        *regexp.Regexp
	includePatterns []*regexp.Regexp
	excludePatterns []*regexp.Regexp
	levels         map[string]bool
	outputPath     string
	onEntry        func(LogEntry)
	running        bool
	filePositions  map[string]int64
}

// NewLogAggregator creates a new log aggregator
func NewLogAggregator(logPaths []string, pattern, outputPath string) *LogAggregator {
	levels := map[string]bool{
		"DEBUG": true, "INFO": true, "WARN": true,
		"WARNING": true, "ERROR": true, "CRITICAL": true,
	}

	var compiledPattern *regexp.Regexp
	if pattern != "" {
		compiledPattern = regexp.MustCompile(pattern)
	}

	return &LogAggregator{
		logPaths:        logPaths,
		pattern:         compiledPattern,
		includePatterns: []*regexp.Regexp{},
		excludePatterns: []*regexp.Regexp{},
		levels:          levels,
		outputPath:      outputPath,
		onEntry:         func(LogEntry) {},
		filePositions:   make(map[string]int64),
	}
}

// OnEntry sets the entry callback
func (a *LogAggregator) OnEntry(fn func(LogEntry)) {
	a.onEntry = fn
}

// AddIncludePattern adds an include pattern
func (a *LogAggregator) AddIncludePattern(pattern string) {
	a.includePatterns = append(a.includePatterns, regexp.MustCompile(pattern))
}

// AddExcludePattern adds an exclude pattern
func (a *LogAggregator) AddExcludePattern(pattern string) {
	a.excludePatterns = append(a.excludePatterns, regexp.MustCompile(pattern))
}

// SetLevels sets the log levels to include
func (a *LogAggregator) SetLevels(levels []string) {
	a.levels = make(map[string]bool)
	for _, l := range levels {
		a.levels[strings.ToUpper(l)] = true
	}
}

// Start begins aggregating logs
func (a *LogAggregator) Start() error {
	if a.running {
		log.Println("Log aggregator already running")
		return nil
	}

	// Create output directory
	if a.outputPath != "" {
		dir := filepath.Dir(a.outputPath)
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("failed to create output dir: %w", err)
		}
	}

	a.running = true
	log.Printf("Starting log aggregator for %d sources", len(a.logPaths))

	for _, path := range a.logPaths {
		go a.tailPath(path)
	}

	return nil
}

// Stop stops log aggregation
func (a *LogAggregator) Stop() {
	a.running = false
	log.Println("Log aggregator stopped")
}

func (a *LogAggregator) tailPath(path string) {
	// Handle glob patterns
	matches, err := filepath.Glob(path)
	if err != nil || len(matches) == 0 {
		matches = []string{path}
	}

	for _, match := range matches {
		go a.tailFile(match)
	}
}

func (a *LogAggregator) tailFile(path string) {
	for a.running {
		file, err := os.Open(path)
		if err != nil {
			log.Printf("Log file not found: %s, waiting...", path)
			time.Sleep(time.Second)
			continue
		}

		// Seek to last position
		if pos, ok := a.filePositions[path]; ok {
			file.Seek(pos, 0)
		} else {
			// Seek to end for new files
			file.Seek(0, 2)
		}

		scanner := bufio.NewScanner(file)
		for scanner.Scan() && a.running {
			line := scanner.Text()
			a.filePositions[path], _ = file.Seek(0, 1)
			a.processLine(line, path)
		}

		file.Close()
		if err := scanner.Err(); err != nil {
			log.Printf("Scanner error for %s: %v", path, err)
		}

		if a.running {
			time.Sleep(500 * time.Millisecond)
		}
	}
}

func (a *LogAggregator) processLine(line, source string) {
	if !a.matchesFilters(line) {
		return
	}

	level := extractLevel(line)

	entry := LogEntry{
		Timestamp: time.Now(),
		Level:     level,
		Message:   line,
		Source:    source,
		RawLine:   line,
	}

	a.onEntry(entry)

	// Write to output file
	if a.outputPath != "" {
		a.writeOutput(entry)
	}
}

func (a *LogAggregator) matchesFilters(line string) bool {
	level := extractLevel(line)
	if !a.levels[strings.ToUpper(level)] {
		return false
	}

	if a.pattern != nil && !a.pattern.MatchString(line) {
		return false
	}

	if len(a.includePatterns) > 0 {
		matched := false
		for _, p := range a.includePatterns {
			if p.MatchString(line) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	for _, p := range a.excludePatterns {
		if p.MatchString(line) {
			return false
		}
	}

	return true
}

func extractLevel(line string) string {
	patterns := []string{
		`\b(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\b`,
		`\[(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\]` ,
		`(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL):`,
	}

	for _, pattern := range patterns {
		re := regexp.MustCompile(pattern)
		matches := re.FindStringSubmatch(line)
		if len(matches) > 1 {
			return strings.ToUpper(matches[1])
		}
	}
	return "INFO"
}

func (a *LogAggregator) writeOutput(entry LogEntry) {
	file, err := os.OpenFile(a.outputPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("Failed to open output file: %v", err)
		return
	}
	defer file.Close()

	outputLine := fmt.Sprintf("[%s] [%s] [%s] %s\n",
		entry.Timestamp.Format(time.RFC3339),
		entry.Level,
		entry.Source,
		entry.Message,
	)

	file.WriteString(outputLine)
}