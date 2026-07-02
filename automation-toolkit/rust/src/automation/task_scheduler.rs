// Task Scheduler - Cron-like task scheduling
use crate::types::*;
use cron::Schedule;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct TaskScheduler {
    tasks: Arc<RwLock<Vec<ScheduledTask>>>,
    running: Arc<RwLock<bool>>,
}

#[derive(Clone)]
pub struct ScheduledTask {
    pub name: String,
    pub schedule: Schedule,
    pub func: Arc<dyn Fn() + Send + Sync>,
    pub enabled: bool,
}

impl TaskScheduler {
    pub fn new() -> Self {
        Self {
            tasks: Arc::new(RwLock::new(Vec::new())),
            running: Arc::new(RwLock::new(false)),
        }
    }

    pub fn every(&self, interval: u64) -> IntervalBuilder {
        IntervalBuilder { scheduler: self.clone(), interval }
    }

    pub fn daily_at(&self, time_str: &str) -> DailyBuilder {
        DailyBuilder { scheduler: self.clone(), time_str: time_str.to_string() }
    }

    pub async fn start(&self) {
        let mut running = self.running.write().await;
        if *running {
            println!("Scheduler already running");
            return;
        }
        *running = true;
        println!("Task scheduler started");

        let tasks = self.tasks.clone();
        let running = self.running.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(1));
            while *running.read().await {
                interval.tick().await;
                let now = chrono::Utc::now();
                let tasks = tasks.read().await;
                for task in tasks.iter() {
                    if task.enabled && task.schedule.upcoming(chrono::Utc).next().unwrap() <= now {
                        let func = task.func.clone();
                        tokio::spawn(async move { func(); });
                    }
                }
            }
        });
    }

    pub async fn stop(&self) {
        let mut running = self.running.write().await;
        *running = false;
        println!("Task scheduler stopped");
    }

    pub async fn get_tasks(&self) -> Vec<String> {
        let tasks = self.tasks.read().await;
        tasks.iter().map(|t| t.name.clone()).collect()
    }

    pub async fn enable_task(&self, name: &str) {
        let mut tasks = self.tasks.write().await;
        for task in tasks.iter_mut() {
            if task.name == name {
                task.enabled = true;
            }
        }
    }

    pub async fn disable_task(&self, name: &str) {
        let mut tasks = self.tasks.write().await;
        for task in tasks.iter_mut() {
            if task.name == name {
                task.enabled = false;
            }
        }
    }

    pub async fn remove_task(&self, name: &str) {
        let mut tasks = self.tasks.write().await;
        tasks.retain(|t| t.name != name);
    }

    async fn add_task(&self, cron_expr: &str, func: Arc<dyn Fn() + Send + Sync>, name: &str + 'static>, name_str: String) {
        let schedule = Schedule::from_str(cron_expr).expect("Invalid cron expression");
        let task = ScheduledTask {
            name: name_str.clone(),
            schedule,
            func,
            enabled: true,
        };
        self.tasks.write().await.push(task);
        println!("Added task: {} ({})", name_str, cron_expr);
    }
}

impl Clone for TaskScheduler {
    fn clone(&self) -> Self {
        Self {
            tasks: self.tasks.clone(),
            running: self.running.clone(),
        }
    }
}

pub struct IntervalBuilder {
    scheduler: TaskScheduler,
    interval: u64,
}

impl IntervalBuilder {
    pub fn seconds(self) -> TaskBuilder {
        TaskBuilder { scheduler: self.scheduler, interval_ms: self.interval * 1000 }
    }
    pub fn minutes(self) -> TaskBuilder {
        TaskBuilder { scheduler: self.scheduler, interval_ms: self.interval * 60 * 1000 }
    }
    pub fn hours(self) -> TaskBuilder {
        TaskBuilder { scheduler: self.scheduler, interval_ms: self.interval * 60 * 60 * 1000 }
    }
    pub fn days(self) -> TaskBuilder {
        TaskBuilder { scheduler: self.scheduler, interval_ms: self.interval * 24 * 60 * 60 * 1000 }
    }
}

pub struct DailyBuilder {
    scheduler: TaskScheduler,
    time_str: String,
}

impl DailyBuilder {
    pub fn do_task<F>(self, f: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        let [hour, minute] = self.time_str.split(':')
            .map(|s| s.parse::<u32>().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let cron_expr = format!("{} {} * * *", minute, hour);
        let name = format!("daily_{}", self.time_str);
        self.scheduler.add_task(&cron_expr, Arc::new(f), name).await;
    }
}

pub struct TaskBuilder {
    scheduler: TaskScheduler,
    interval_ms: u64,
}

impl TaskBuilder {
    pub fn do_task<F>(self, f: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        let cron_expr = self.interval_to_cron(self.interval_ms);
        let name = format!("interval_{}", self.interval_ms);
        self.scheduler.add_task(&cron_expr, Arc::new(f), name).await;
    }

    fn interval_to_cron(&self, ms: u64) -> String {
        let seconds = ms / 1000;
        if seconds < 60 {
            format!("*/{} * * * * *", seconds)
        } else if seconds < 3600 {
            format!("0 */{} * * * *", seconds / 60)
        } else if seconds < 86400 {
            format!("0 0 */{} * * *", seconds / 3600)
        } else {
            format!("0 0 0 */{} * *", seconds / 86400)
        }
    }
}