// Automation Toolkit - Main Export
const FileWatcher = require('./file_watcher');
const APIPoller = require('./api_poller');
const TaskScheduler = require('./task_scheduler');
const HealthChecker = require('./health_checker');
const LogAggregator = require('./log_aggregator');
const WebScraper = require('./web_scraper');
const NotificationDispatcher = require('./notifier');

module.exports = {
  FileWatcher,
  APIPoller,
  TaskScheduler,
  HealthChecker,
  LogAggregator,
  WebScraper,
  NotificationDispatcher,
};