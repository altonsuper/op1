// Node.js Automation Toolkit - Main Entry Point
const {
  FileWatcher,
  APIPoller,
  TaskScheduler,
  HealthChecker,
  LogAggregator,
  WebScraper,
  NotificationDispatcher,
} = require('./automation');

console.log('🚀 Node.js Automation Toolkit');
console.log('=============================');

// Example 1: File Watcher
console.log('\n📁 File System Watcher');
const watcher = new FileWatcher('./watch_dir', (path) => {
  console.log(`  Changed: ${path}`);
});
// watcher.start(); // Uncomment to run

// Example 2: API Poller
console.log('\n🌐 API Poller (with backoff)');
const poller = new APIPoller('https://api.example.com/health', {
  interval: 30000,    // 30 seconds
  maxRetries: 3,
  backoffFactor: 2.0,
  expectedStatus: 200,
});
poller.onSuccess((data) => console.log(`  ✅ Success: ${JSON.stringify(data)}`));
poller.onFailure((err) => console.log(`  ❌ Failed: ${err.message}`));
// poller.start(); // Uncomment to run

// Example 3: Task Scheduler
console.log('\n⏰ Task Scheduler (cron-like)');
const scheduler = new TaskScheduler();
scheduler.every(10).seconds().do(() => {
  console.log('  ⏰ 10-second task executed!');
});
scheduler.dailyAt('02:00').do(() => {
  console.log('  🌙 Daily backup task!');
});
// scheduler.start(); // Uncomment to run

// Example 4: Health Checker
console.log('\n🏥 Health Checker');
const checker = new HealthChecker();
checker.addCheck({
  name: 'api',
  type: 'http',
  target: 'https://api.example.com/health',
  interval: 60,
  timeout: 10,
  expectedStatus: 200,
});
checker.addCheck({
  name: 'database',
  type: 'tcp',
  target: 'db.example.com',
  port: 5432,
  interval: 60,
  timeout: 10,
});
checker.onChange((name, oldStatus, newStatus) => {
  console.log(`  🔄 ${name}: ${oldStatus} -> ${newStatus}`);
});
// checker.start(); // Uncomment to run

// Example 5: Log Aggregator
console.log('\n📋 Log Aggregator');
const aggregator = new LogAggregator(
  ['/var/log/app/*.log'],
  'ERROR|WARN',
  './aggregated.log'
);
aggregator.onEntry((entry) => {
  console.log(`  [${entry.level}] ${entry.source}: ${entry.message.substring(0, 80)}`);
});
// aggregator.start(); // Uncomment to run

// Example 6: Web Scraper
console.log('\n🕷️  Web Scraper (rate limited)');
const scraper = new WebScraper('https://example.com', {
  rateLimit: 10,    // requests per second
  maxConcurrent: 5,
  timeout: 30000,
});
// const results = await scraper.scrape(['/page1', '/page2']); // Uncomment to run

// Example 7: Notification Dispatcher
console.log('\n🔔 Notification Dispatcher');
const dispatcher = new NotificationDispatcher();
dispatcher.addChannel('slack', {
  type: 'slack',
  config: { webhook_url: 'https://hooks.slack.com/services/...' },
  minLevel: 'warning',
});
dispatcher.addChannel('email', {
  type: 'email',
  config: {
    smtpHost: 'smtp.gmail.com',
    smtpPort: 587,
    username: 'alerts@example.com',
    password: 'app_password',
    fromAddr: 'alerts@example.com',
    toAddrs: 'oncall@example.com',
  },
  minLevel: 'error',
});
// dispatcher.send('Alert!', 'Service degraded', 'warning'); // Uncomment to send

console.log('\n✅ All examples initialized (commented out for safety)');
console.log('   Uncomment specific examples to run them');

// Handle graceful shutdown
process.on('SIGINT', () => {
  console.log('\n👋 Shutting down...');
  process.exit(0);
});