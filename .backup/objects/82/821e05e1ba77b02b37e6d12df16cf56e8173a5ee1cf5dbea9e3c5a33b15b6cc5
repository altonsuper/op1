// Rust Automation Toolkit - Main Entry Point
use automation::{
    FileWatcher, APIPoller, TaskScheduler, HealthChecker, 
    LogAggregator, WebScraper, NotificationDispatcher,
};

#[tokio::main]
async fn main() {
    println!("🚀 Rust Automation Toolkit");
    println!("==========================");

    // Example 1: File Watcher
    println!("\n📁 File System Watcher");
    let mut watcher = FileWatcher::new("./watch_dir", |path| {
        println!("  Changed: {}", path.display());
    });
    // watcher.start().await; // Uncomment to run

    // Example 2: API Poller
    println!("\n🌐 API Poller (with backoff)");
    let mut poller = APIPoller::new(
        "https://api.example.com/health",
        30,     // interval seconds
        3,      // max retries
        2.0,    // backoff factor
    );
    poller.on_success(|data| println!("  ✅ Success: {:?}", data));
    poller.on_failure(|err| println!("  ❌ Failed: {}", err));
    // poller.start().await; // Uncomment to run

    // Example 3: Task Scheduler
    println!("\n⏰ Task Scheduler (cron-like)");
    let mut scheduler = TaskScheduler::new();
    scheduler.every(10).seconds().do_task(|| {
        println!("  ⏰ 10-second task executed!");
    });
    scheduler.daily_at("02:00").do_task(|| {
        println!("  🌙 Daily backup task!");
    });
    // scheduler.start().await; // Uncomment to run

    // Example 4: Health Checker
    println!("\n🏥 Health Checker");
    let mut checker = HealthChecker::new();
    checker.add_check(automation::HealthCheck {
        name: "api".to_string(),
        check_type: automation::CheckType::HTTP,
        target: "https://api.example.com/health".to_string(),
        interval: 60,
        timeout: 10,
        expected_status: 200,
        ..Default::default()
    });
    checker.add_check(automation::HealthCheck {
        name: "database".to_string(),
        check_type: automation::CheckType::TCP,
        target: "db.example.com".to_string(),
        port: Some(5432),
        interval: 60,
        timeout: 10,
        ..Default::default()
    });
    checker.on_change(|name, old, new| {
        println!("  🔄 {}: {:?} -> {:?}", name, old, new);
    });
    // checker.start().await; // Uncomment to run

    // Example 5: Log Aggregator
    println!("\n📋 Log Aggregator");
    let mut aggregator = LogAggregator::new(
        vec!["/var/log/app/*.log".to_string()],
        Some("ERROR|WARN".to_string()),
        Some("./aggregated.log".to_string()),
    );
    aggregator.on_entry(|entry| {
        println!("  [{}] {}: {}", entry.level, entry.source, &entry.message[..80.min(entry.message.len())]);
    });
    // aggregator.start().await; // Uncomment to run

    // Example 6: Web Scraper
    println!("\n🕷️  Web Scraper (rate limited)");
    let scraper = WebScraper::new(
        "https://example.com".to_string(),
        10,  // requests per second
        5,   // max concurrent
    );
    // let results = scraper.scrape(vec!["/page1".to_string(), "/page2".to_string()]).await; // Uncomment to run

    // Example 7: Notification Dispatcher
    println!("\n🔔 Notification Dispatcher");
    let mut dispatcher = NotificationDispatcher::new();
    dispatcher.add_channel("slack".to_string(), automation::ChannelConfig {
        channel_type: "slack".to_string(),
        config: {
            let mut map = std::collections::HashMap::new();
            map.insert("webhook_url".to_string(), "https://hooks.slack.com/services/...".to_string());
            map
        },
        min_level: "warning".to_string(),
        ..Default::default()
    });
    dispatcher.add_channel("email".to_string(), automation::ChannelConfig {
        channel_type: "email".to_string(),
        config: {
            let mut map = std::collections::HashMap::new();
            map.insert("smtp_host".to_string(), "smtp.gmail.com".to_string());
            map.insert("smtp_port".to_string(), "587".to_string());
            map.insert("username".to_string(), "alerts@example.com".to_string());
            map.insert("password".to_string(), "app_password".to_string());
            map.insert("from_addr".to_string(), "alerts@example.com".to_string());
            map.insert("to_addrs".to_string(), "oncall@example.com".to_string());
            map
        },
        min_level: "error".to_string(),
        ..Default::default()
    });
    // dispatcher.send("Alert!", "Service degraded", "warning").await; // Uncomment to send

    println!("\n✅ All examples initialized (commented out for safety)");
    println!("   Uncomment specific examples to run them");

    // Wait for Ctrl+C
    tokio::signal::ctrl_c().await.unwrap();
    println!("\n👋 Shutting down...");
}