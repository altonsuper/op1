// Task Scheduler - Cron-like task scheduling
const cron = require('node-cron');

class TaskScheduler {
  constructor() {
    this.tasks = new Map();
    this.running = false;
  }

  every(interval) {
    return new IntervalBuilder(this, interval);
  }

  dailyAt(timeStr) {
    return new DailyBuilder(this, timeStr);
  }

  start() {
    if (this.running) {
      console.log('Scheduler already running');
      return;
    }
    this.running = true;
    console.log('Task scheduler started');
  }

  stop() {
    this.running = false;
    for (const [name, task] of this.tasks) {
      task.stop();
    }
    this.tasks.clear();
    console.log('Task scheduler stopped');
  }

  getTasks() {
    return Array.from(this.tasks.values());
  }

  enableTask(name) {
    const task = this.tasks.get(name);
    if (task) task.enabled = true;
  }

  disableTask(name) {
    const task = this.tasks.get(name);
    if (task) task.enabled = false;
  }

  removeTask(name) {
    const task = this.tasks.get(name);
    if (task) {
      task.stop();
      this.tasks.delete(name);
    }
  }

  _addTask(cronExpr, fn, name) {
    const task = cron.schedule(cronExpr, fn, {
      scheduled: this.running,
    });

    const taskInfo = {
      name,
      task,
      cronExpr,
      enabled: true,
      lastRun: null,
      runCount: 0,
      start: () => { task.start(); taskInfo.enabled = true; },
      stop: () => { task.stop(); taskInfo.enabled = false; },
    };

    this.tasks.set(name, taskInfo);
    console.log(`Added task: ${name} (${cronExpr})`);
    return taskInfo;
  }
}

class IntervalBuilder {
  constructor(scheduler, interval) {
    this.scheduler = scheduler;
    this.interval = interval;
  }

  seconds() {
    return new TaskBuilder(this.scheduler, this.interval * 1000);
  }

  minutes() {
    return new TaskBuilder(this.scheduler, this.interval * 60 * 1000);
  }

  hours() {
    return new TaskBuilder(this.scheduler, this.interval * 60 * 60 * 1000);
  }

  days() {
    return new TaskBuilder(this.scheduler, this.interval * 24 * 60 * 60 * 1000);
  }
}

class DailyBuilder {
  constructor(scheduler, timeStr) {
    this.scheduler = scheduler;
    this.timeStr = timeStr;
  }

  do(fn) {
    const [hour, minute] = this.timeStr.split(':').map(Number);
    const cronExpr = `${minute} ${hour} * * *`;
    return this.scheduler._addTask(cronExpr, fn, `daily_${this.timeStr}`);
  }
}

class TaskBuilder {
  constructor(scheduler, intervalMs) {
    this.scheduler = scheduler;
    this.intervalMs = intervalMs;
  }

  do(fn) {
    const cronExpr = this._intervalToCron(this.intervalMs);
    const name = `interval_${this.intervalMs}`;
    return this.scheduler._addTask(cronExpr, fn, name);
  }

  _intervalToCron(ms) {
    const seconds = Math.floor(ms / 1000);
    if (seconds < 60) {
      return `*/${seconds} * * * * *`;
    }
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) {
      return `0 */${minutes} * * * *`;
    }
    const hours = Math.floor(minutes / 60);
    if (hours < 24) {
      return `0 0 */${hours} * * *`;
    }
    const days = Math.floor(hours / 24);
    return `0 0 0 */${days} * *`;
  }
}

module.exports = TaskScheduler;