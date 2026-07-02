// Health Checker - Simplified version
use crate::types::*;
use reqwest::Client;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tokio::time::timeout;

pub struct HealthChecker {
    checks: Arc<RwLock<Vec<HealthCheck>>>,
    results: Arc<RwLock<Vec<CheckResult>>>,
    on_change: Option<Arc<dyn Fn(String, CheckStatus, CheckStatus) + Send + Sync>>,
    on_failure: Option<Arc<dyn Fn(CheckResult) + Send + Sync>>,
    on_recovery: Option<Arc<dyn Fn(CheckResult) + Send + Sync>>,
    running: Arc<RwLock<bool>>,
    client: Client,
}

impl HealthChecker {
    pub fn new() -> Self {
        Self {
            checks: Arc::new(RwLock::new(Vec::new())),
            results: Arc::new(RwLock::new(Vec::new())),
            on_change: None,
            on_failure: None,
            on_recovery: None,
            running: Arc::new(RwLock::new(false)),
            client: Client::new(),
        }
    }

    pub fn add_check(&self, check: HealthCheck) {
        let mut checks = self.checks.blocking_write();
        checks.push(check);
        println!("Added health check");
    }

    pub fn on_change<F>(&mut self, f: F)
    where
        F: Fn(String, CheckStatus, CheckStatus) + Send + Sync + 'static,
    {
        self.on_change = Some(Arc::new(f));
    }

    pub async fn start(&self) {
        let mut running = self.running.write().await;
        if *running { return; }
        *running = true;
        println!("Health checker started");
    }

    pub async fn stop(&self) {
        let mut running = self.running.write().await;
        *running = false;
        println!("Health checker stopped");
    }
}