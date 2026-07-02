// Automation Toolkit - Shared types
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::SystemTime;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CheckType {
    HTTP,
    HTTPS,
    TCP,
    SSL,
    POSTGRES,
    MYSQL,
    REDIS,
    DNS,
    COMMAND,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CheckStatus {
    HEALTHY,
    UNHEALTHY,
    DEGRADED,
    UNKNOWN,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthCheck {
    pub name: String,
    pub check_type: CheckType,
    pub target: String,
    pub timeout: u64,
    pub interval: u64,
    pub expected_status: u16,
    pub expected_content: Option<String>,
    pub headers: HashMap<String, String>,
    pub metadata: HashMap<String, serde_json::Value>,
    pub enabled: bool,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub query: Option<String>,
    pub command: Option<String>,
}

impl Default for HealthCheck {
    fn default() -> Self {
        Self {
            name: String::new(),
            check_type: CheckType::HTTP,
            target: String::new(),
            timeout: 10,
            interval: 60,
            expected_status: 200,
            expected_content: None,
            headers: HashMap::new(),
            metadata: HashMap::new(),
            enabled: true,
            port: None,
            database: None,
            username: None,
            password: None,
            query: None,
            command: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckResult {
    pub name: String,
    pub status: CheckStatus,
    pub timestamp: SystemTime,
    pub duration_ms: f64,
    pub message: String,
    pub details: HashMap<String, serde_json::Value>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub timestamp: SystemTime,
    pub level: String,
    pub message: String,
    pub source: String,
    pub raw_line: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelConfig {
    pub channel_type: String,
    pub config: HashMap<String, String>,
    pub enabled: bool,
    pub min_level: String,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            channel_type: String::new(),
            config: HashMap::new(),
            enabled: true,
            min_level: "info".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Notification {
    pub title: String,
    pub message: String,
    pub level: String,
    pub metadata: HashMap<String, serde_json::Value>,
    pub timestamp: SystemTime,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScrapedPage {
    pub url: String,
    pub status_code: u16,
    pub html: String,
    pub title: String,
    pub description: String,
    pub links: Vec<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncResult {
    pub table: String,
    pub source_count: usize,
    pub target_count: usize,
    pub inserted: usize,
    pub updated: usize,
    pub deleted: usize,
    pub errors: Vec<String>,
    pub duration_ms: f64,
}