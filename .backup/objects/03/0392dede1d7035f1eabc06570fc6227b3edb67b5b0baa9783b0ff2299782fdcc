# Shared Configuration for Automation Toolkit

## Environment Variables

```bash
# Database connections
SOURCE_DATABASE_URL=sqlite:///source.db
TARGET_DATABASE_URL=postgresql://user:pass@localhost/target

# API endpoints
API_BASE_URL=https://api.example.com
HEALTH_CHECK_ENDPOINT=/health

# Notification channels
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/...
TELEGRAM_BOT_TOKEN=123456:ABC-DEF
TELEGRAM_CHAT_ID=-1001234567890
PAGERDUTY_INTEGRATION_KEY=xxxxxxxx

# Email settings
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=alerts@example.com
SMTP_PASSWORD=app_password
EMAIL_FROM=alerts@example.com
EMAIL_TO=oncall@example.com

# Web scraping
SCRAPER_USER_AGENT=AutomationToolkit/1.0
SCRAPER_RATE_LIMIT=10
SCRAPER_MAX_CONCURRENT=5

# Logging
LOG_LEVEL=INFO
LOG_FORMAT=json
```

## YAML Configuration Example

```yaml
# config.yaml
automation:
  file_watcher:
    watch_path: "./watch_dir"
    recursive: true
    patterns: ["*.log", "*.txt", "*.json"]
  
  api_poller:
    url: "https://api.example.com/health"
    interval_seconds: 30
    max_retries: 3
    backoff_factor: 2.0
    expected_status: 200
  
  task_scheduler:
    tasks:
      - name: "cleanup"
        cron: "0 2 * * *"
        command: "rm -rf /tmp/old_files"
      - name: "backup"
        cron: "0 3 * * 0"
        command: "pg_dump db > backup.sql"
  
  health_checker:
    checks:
      - name: "api"
        type: "http"
        target: "https://api.example.com/health"
        interval: 60
        timeout: 10
        expected_status: 200
      - name: "database"
        type: "tcp"
        target: "db.example.com"
        port: 5432
        interval: 60
        timeout: 10
      - name: "ssl_cert"
        type: "ssl"
        target: "example.com"
        port: 443
        interval: 3600
        timeout: 10
  
  log_aggregator:
    log_paths:
      - "/var/log/app/*.log"
      - "/var/log/nginx/*.log"
    pattern: "ERROR|WARN"
    output_path: "./aggregated.log"
    include_patterns: ["user_\\d+"]
    exclude_patterns: ["health_check"]
    levels: ["WARN", "ERROR", "CRITICAL"]
  
  web_scraper:
    base_url: "https://example.com"
    rate_limit: 10
    max_concurrent: 5
    timeout: 30
    respect_robots: true
  
  notification_dispatcher:
    channels:
      - name: "slack_alerts"
        type: "slack"
        config:
          webhook_url: "${SLACK_WEBHOOK_URL}"
        min_level: "warning"
      - name: "email_critical"
        type: "email"
        config:
          smtp_host: "${SMTP_HOST}"
          smtp_port: "${SMTP_PORT}"
          username: "${SMTP_USERNAME}"
          password: "${SMTP_PASSWORD}"
          from_addr: "${EMAIL_FROM}"
          to_addrs: "${EMAIL_TO}"
        min_level: "error"
      - name: "webhook_log"
        type: "webhook"
        config:
          url: "https://webhook.site/..."
          method: "POST"
        min_level: "info"
```

## Shared Types

All implementations share these core concepts:

1. **FileWatcher** - Monitor filesystem changes with callbacks
2. **APIPoller** - Poll HTTP endpoints with exponential backoff
3. **TaskScheduler** - Cron-like scheduling with fluent API
4. **HealthChecker** - Multi-type service health monitoring
5. **LogAggregator** - Tail, filter, and aggregate log files
6. **WebScraper** - Rate-limited concurrent web scraping
7. **NotificationDispatcher** - Multi-channel alerting
8. **DatabaseSync** - Cross-database data synchronization