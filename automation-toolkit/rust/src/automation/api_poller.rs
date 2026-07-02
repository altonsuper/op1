// API Poller - Poll HTTP endpoints with exponential backoff and retries
use crate::types::*;
use reqwest::Client;
use std::sync::Arc;
use tokio::sync::RwLock;

pub struct APIPoller {
    url: String,
    interval: u64,
    max_retries: u32,
    backoff_factor: f64,
    timeout: u64,
    expected_status: u16,
    headers: HashMap<String, String>,
    client: Client,
    on_success: Option<Arc<dyn Fn(serde_json::Value) + Send + Sync>>,
    on_failure: Option<Arc<dyn Fn(String) + Send + Sync>>,
    on_change: Option<Arc<dyn Fn(serde_json::Value, serde_json::Value) + Send + Sync>>,
    last_data: Arc<RwLock<Option<serde_json::Value>>>,
    running: Arc<RwLock<bool>>,
}

impl APIPoller {
    pub fn new(url: impl Into<String>, interval: u64, max_retries: u32, backoff_factor: f64) -> Self {
        Self {
            url: url.into(),
            interval,
            max_retries,
            backoff_factor,
            timeout: 30,
            expected_status: 200,
            headers: HashMap::new(),
            client: Client::new(),
            on_success: None,
            on_failure: None,
            on_change: None,
            last_data: Arc::new(RwLock::new(None)),
            running: Arc::new(RwLock::new(false)),
        }
    }

    pub fn on_success<F>(&mut self, f: F)
    where
        F: Fn(serde_json::Value) + Send + Sync + 'static,
    {
        self.on_success = Some(Arc::new(f));
    }

    pub fn on_failure<F>(&mut self, f: F)
    where
        F: Fn(String) + Send + Sync + 'static,
    {
        self.on_failure = Some(Arc::new(f));
    }

    pub fn on_change<F>(&mut self, f: F)
    where
        F: Fn(serde_json::Value, serde_json::Value) + Send + Sync + 'static,
    {
        self.on_change = Some(Arc::new(f));
    }

    pub fn set_headers(&mut self, headers: HashMap<String, String>) {
        self.headers = headers;
    }

    pub async fn start(&self) {
        let mut running = self.running.write().await;
        if *running {
            println!("Poller already running");
            return;
        }
        *running = true;
        drop(running);

        println!("Starting poller for {} (interval: {}s)", self.url, self.interval);

        let url = self.url.clone();
        let interval = self.interval;
        let max_retries = self.max_retries;
        let backoff_factor = self.backoff_factor;
        let timeout = self.timeout;
        let expected_status = self.expected_status;
        let headers = self.headers.clone();
        let client = self.client.clone();
        let on_success = self.on_success.clone();
        let on_failure = self.on_failure.clone();
        let on_change = self.on_change.clone();
        let last_data = self.last_data.clone();
        let running = self.running.clone();

        tokio::spawn(async move {
            while *running.read().await {
                Self::poll_with_retry(
                    &url, max_retries, backoff_factor, timeout, expected_status,
                    &headers, &client, &on_success, &on_failure, &on_change, &last_data,
                ).await;

                if *running.read().await {
                    tokio::time::sleep(tokio::time::Duration::from_secs(interval)).await;
                }
            }
        });
    }

    pub async fn stop(&self) {
        let mut running = self.running.write().await;
        *running = false;
        println!("Poller stopped");
    }

    async fn poll_with_retry(
        url: &str,
        max_retries: u32,
        backoff_factor: f64,
        timeout: u64,
        expected_status: u16,
        headers: &HashMap<String, String>,
        client: &Client,
        on_success: &Option<Arc<dyn Fn(serde_json::Value) + Send + Sync>>,
        on_failure: &Option<Arc<dyn Fn(String) + Send + Sync>>,
        on_change: &Option<Arc<dyn Fn(serde_json::Value, serde_json::Value) + Send + Sync>>,
        last_data: &Arc<RwLock<Option<serde_json::Value>>>,
    ) {
        for attempt in 1..=max_retries {
            let result = Self::poll_once(
                url, timeout, expected_status, headers, client,
            ).await;

            if result.success {
                if let Some(data) = result.data {
                    if let Some(cb) = on_success {
                        cb(data.clone());
                    }
                    if let Some(cb) = on_change {
                        let prev = last_data.read().await.clone();
                        if let Some(prev_data) = prev {
                            if prev_data != data {
                                cb(prev_data, data.clone());
                            }
                        }
                    }
                    *last_data.write().await = Some(data);
                }
                return;
            } else if let Some(cb) = on_failure {
                cb(result.error.unwrap_or_else(|| "Unknown error".to_string()));
            }

            if attempt < max_retries {
                let delay = (backoff_factor.powi(attempt as i32) * 1000.0) as u64;
                println!("Poll failed (attempt {}/{}): {}. Retrying in {}ms...", 
                    attempt, max_retries, result.error.unwrap_or_else(|| "Unknown".to_string()), delay);
                tokio::time::sleep(tokio::time::Duration::from_millis(delay)).await;
            }
        }
    }

    async fn poll_once(
        url: &str,
        timeout: u64,
        expected_status: u16,
        headers: &HashMap<String, String>,
        client: &Client,
    ) -> PollResult {
        let mut req = client.get(url).timeout(tokio::time::Duration::from_secs(timeout));
        for (k, v) in headers {
            req = req.header(k, v);
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                match resp.json::<serde_json::Value>().await {
                    Ok(data) => {
                        if status == expected_status {
                            PollResult { success: true, status: Some(status), data: Some(data), error: None }
                        } else {
                            PollResult { success: false, status: Some(status), data: None, error: Some(format!("HTTP {}", status)) }
                        }
                    }
                    Err(e) => PollResult { success: false, status: Some(status), data: None, error: Some(e.to_string()) },
                }
            }
            Err(e) => {
                let error_msg = if e.is_timeout() {
                    format!("Timeout after {}s", timeout)
                } else {
                    e.to_string()
                };
                PollResult { success: false, status: None, data: None, error: Some(error_msg) }
            }
        }
    }

    pub async fn poll_once_manual(&self) -> PollResult {
        let mut result = None;
        for attempt in 1..=self.max_retries {
            result = Some(Self::poll_once(
                &self.url, self.timeout, self.expected_status, &self.headers, &self.client,
            ).await);
            if result.as_ref().unwrap().success {
                break;
            }
            if attempt < self.max_retries {
                let delay = (self.backoff_factor.powi(attempt as i32) * 1000.0) as u64;
                tokio::time::sleep(tokio::time::Duration::from_millis(delay)).await;
            }
        }
        result.unwrap_or(PollResult { success: false, status: None, data: None, error: Some("Max retries exceeded".to_string()) })
    }
}

struct PollResult {
    success: bool,
    status: Option<u16>,
    data: Option<serde_json::Value>,
    error: Option<String>,
}