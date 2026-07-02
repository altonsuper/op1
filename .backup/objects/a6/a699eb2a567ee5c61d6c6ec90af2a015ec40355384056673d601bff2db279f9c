// Go Automation Toolkit - Main Entry Point
package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"automation-toolkit/go/automation"
)

func main() {
	fmt.Println("🚀 Go Automation Toolkit")
	fmt.Println("========================")

	// Example 1: File Watcher
	fmt.Println("\n📁 File System Watcher")
	watcher := automation.NewFileWatcher("./watch_dir", func(path string) {
		fmt.Printf("  Changed: %s\n", path)
	})
	// watcher.Start() // Uncomment to run

	// Example 2: API Poller
	fmt.Println("\n🌐 API Poller (with backoff)")
	poller := automation.NewAPIPoller(
		"https://api.example.com/health",
		30,    // interval seconds
		3,     // max retries
		2.0,   // backoff factor
	)
	poller.OnSuccess(func(data interface{}) {
		fmt.Printf("  ✅ Success: %v\n", data)
	})
	poller.OnFailure(func(err error) {
		fmt.Printf("  ❌ Failed: %v\n", err)
	})
	// poller.Start() // Uncomment to run

	// Example 3: Task Scheduler
	fmt.Println("\n⏰ Task Scheduler (cron-like)")
	scheduler := automation.NewTaskScheduler()
	scheduler.Every(10).Seconds().Do(func() {
		fmt.Println("  ⏰ 10-second task executed!")
	})
	scheduler.DailyAt("02:00").Do(func() {
		fmt.Println("  🌙 Daily backup task!")
	})
	// scheduler.Start() // Uncomment to run

	// Example 4: Health Checker
	fmt.Println("\n🏥 Health Checker")
	checker := automation.NewHealthChecker()
	checker.AddCheck(automation.HealthCheck{
		Name:        "api",
		Type:        automation.CheckHTTP,
		Target:      "https://api.example.com/health",
		Interval:    60,
		Timeout:     10,
		ExpectedStatus: 200,
	})
	checker.AddCheck(automation.HealthCheck{
		Name:     "database",
		Type:     automation.CheckTCP,
		Target:   "db.example.com",
		Port:     5432,
		Interval: 60,
		Timeout:  10,
	})
	checker.OnChange(func(name string, oldStatus, newStatus automation.CheckStatus) {
		fmt.Printf("  🔄 %s: %s -> %s\n", name, oldStatus, newStatus)
	})
	// checker.Start() // Uncomment to run

	// Example 5: Log Aggregator
	fmt.Println("\n📋 Log Aggregator")
	aggregator := automation.NewLogAggregator(
		[]string{"/var/log/app/*.log"},
		"ERROR|WARN",
		"./aggregated.log",
	)
	aggregator.OnEntry(func(entry automation.LogEntry) {
		fmt.Printf("  [%s] %s: %s\n", entry.Level, entry.Source, entry.Message[:80])
	})
	// aggregator.Start() // Uncomment to run

	// Example 6: Web Scraper
	fmt.Println("\n🕷️  Web Scraper (rate limited)")
	scraper := automation.NewWebScraper(
		"https://example.com",
		10,  // requests per second
		5,   // max concurrent
	)
	// results := scraper.Scrape([]string{"/page1", "/page2"}) // Uncomment to run

	// Example 7: Notification Dispatcher
	fmt.Println("\n🔔 Notification Dispatcher")
	dispatcher := automation.NewNotificationDispatcher()
	dispatcher.AddChannel("slack", automation.ChannelConfig{
		Type: "slack",
		Config: map[string]string{
			"webhook_url": "https://hooks.slack.com/services/...",
		},
		MinLevel: "warning",
	})
	dispatcher.AddChannel("email", automation.ChannelConfig{
		Type: "email",
		Config: map[string]string{
			"smtp_host":    "smtp.gmail.com",
			"smtp_port":    "587",
			"username":     "alerts@example.com",
			"password":     "app_password",
			"from_addr":    "alerts@example.com",
			"to_addrs":     "oncall@example.com",
		},
		MinLevel: "error",
	})
	// dispatcher.Send("Alert!", "Service degraded", "warning") // Uncomment to send

	fmt.Println("\n✅ All examples initialized (commented out for safety)")
	fmt.Println("   Uncomment specific examples to run them")

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	fmt.Println("\n👋 Shutting down...")
}