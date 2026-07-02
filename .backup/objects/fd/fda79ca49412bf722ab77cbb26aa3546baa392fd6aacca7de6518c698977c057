#!/usr/bin/env python3
"""
Python Automation Toolkit - Main Entry Point
Demonstrates various automation patterns.
"""

import asyncio
import sys
from pathlib import Path

# Add parent directory to path for shared modules
sys.path.insert(0, str(Path(__file__).parent.parent / "shared"))

from file_watcher import FileWatcher
from api_poller import APIPoller
from log_aggregator import LogAggregator
from task_scheduler import TaskScheduler
from web_scraper import WebScraper
from db_sync import DatabaseSync
from notifier import NotificationDispatcher
from health_checker import HealthChecker


async def main():
    print("🚀 Python Automation Toolkit")
    print("=" * 40)
    
    # Example 1: File Watcher
    print("\n📁 File System Watcher")
    watcher = FileWatcher("./watch_dir", on_change=lambda p: print(f"  Changed: {p}"))
    # await watcher.start()  # Uncomment to run
    
    # Example 2: API Poller with exponential backoff
    print("\n🌐 API Poller (with backoff)")
    poller = APIPoller(
        url="https://api.example.com/health",
        interval=30,
        max_retries=3,
        backoff_factor=2.0
    )
    # await poller.start()  # Uncomment to run
    
    # Example 3: Log Aggregator
    print("\n📋 Log Aggregator")
    aggregator = LogAggregator(
        log_paths=["/var/log/app/*.log"],
        pattern=r"ERROR|WARN",
        output_path="./aggregated.log"
    )
    # await aggregator.start()  # Uncomment to run
    
    # Example 4: Task Scheduler
    print("\n⏰ Task Scheduler (cron-like)")
    scheduler = TaskScheduler()
    scheduler.every(10).seconds.do(lambda: print("  Task executed!"))
    scheduler.every().day.at("02:00").do(lambda: print("  Daily backup!"))
    # scheduler.start()  # Uncomment to run
    
    # Example 5: Web Scraper with rate limiting
    print("\n🕷️  Web Scraper (rate limited)")
    scraper = WebScraper(
        base_url="https://example.com",
        rate_limit=10,  # requests per second
        max_concurrent=5
    )
    # await scraper.scrape(["/page1", "/page2"])  # Uncomment to run
    
    # Example 6: Database Sync
    print("\n🗄️  Database Sync")
    db_sync = DatabaseSync(
        source="sqlite:///source.db",
        target="postgresql://user:pass@localhost/target",
        tables=["users", "orders"]
    )
    # await db_sync.sync()  # Uncomment to run
    
    # Example 7: Notification Dispatcher
    print("\n🔔 Notification Dispatcher")
    notifier = NotificationDispatcher()
    notifier.add_channel("slack", webhook_url="https://hooks.slack.com/...")
    notifier.add_channel("email", smtp_config={...})
    notifier.add_channel("webhook", url="https://webhook.site/...")
    # await notifier.send("Alert!", "Service degraded", level="warning")
    
    # Example 8: Health Checker
    print("\n🏥 Health Checker")
    checker = HealthChecker()
    checker.add_check("api", "https://api.example.com/health", expected_status=200)
    checker.add_check("db", "postgresql://...", check_type="tcp", port=5432)
    checker.add_check("redis", "redis://localhost:6379", check_type="redis")
    # results = await checker.check_all()
    # print(f"  Results: {results}")
    
    print("\n✅ All examples initialized (commented out for safety)")
    print("   Uncomment specific examples to run them")


if __name__ == "__main__":
    asyncio.run(main())