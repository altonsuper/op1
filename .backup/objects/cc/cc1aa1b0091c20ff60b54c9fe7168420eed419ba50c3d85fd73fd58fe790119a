// Automation Toolkit - Shared types and interfaces
package automation

import (
	"time"
)

// CheckType represents the type of health check
type CheckType string

const (
	CheckHTTP    CheckType = "http"
	CheckHTTPS   CheckType = "https"
	CheckTCP     CheckType = "tcp"
	CheckSSL     CheckType = "ssl"
	CheckPostgres CheckType = "postgres"
	CheckMySQL   CheckType = "mysql"
	CheckRedis   CheckType = "redis"
	CheckDNS     CheckType = "dns"
	CheckCommand CheckType = "command"
)

// CheckStatus represents the status of a health check
type CheckStatus string

const (
	StatusHealthy   CheckStatus = "healthy"
	StatusUnhealthy CheckStatus = "unhealthy"
	StatusDegraded  CheckStatus = "degraded"
	StatusUnknown   CheckStatus = "unknown"
)

// HealthCheck represents a single health check configuration
type HealthCheck struct {
	Name            string
	Type            CheckType
	Target          string
	Timeout         int
	Interval        int
	ExpectedStatus  int
	ExpectedContent string
	Headers         map[string]string
	Metadata        map[string]interface{}
	Enabled         bool

	// Type-specific config
	Port     int
	Database string
	Username string
	Password string
	Query    string
	Command  string
}

// CheckResult represents the result of a health check
type CheckResult struct {
	Name       string
	Status     CheckStatus
	Timestamp  time.Time
	DurationMs float64
	Message    string
	Details    map[string]interface{}
	Error      string
}

// LogEntry represents a single log entry
type LogEntry struct {
	Timestamp time.Time
	Level     string
	Message   string
	Source    string
	RawLine   string
}

// ChannelConfig represents configuration for a notification channel
type ChannelConfig struct {
	Name     string
	Type     string
	Config   map[string]string
	Enabled  bool
	MinLevel string
	Formatter func(Notification) string
}

// Notification represents a notification message
type Notification struct {
	Title     string
	Message   string
	Level     string
	Metadata  map[string]interface{}
	Timestamp time.Time
}

// ScrapedPage represents the result of scraping a page
type ScrapedPage struct {
	URL        string
	StatusCode int
	HTML       string
	Title      string
	Description string
	Links      []string
	Error      string
}

// SyncResult represents the result of a database sync operation
type SyncResult struct {
	Table        string
	SourceCount  int
	TargetCount  int
	Inserted     int
	Updated      int
	Deleted      int
	Errors       []string
	DurationMs   float64
}