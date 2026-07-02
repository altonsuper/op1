// Notification Dispatcher - Multi-channel notification delivery
use crate::types::*;
use lettre::message::{Mailbox, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use reqwest::Client;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};

pub struct NotificationDispatcher {
    channels: Arc<RwLock<HashMap<String, ChannelConfig>>>,
    queue: mpsc::Sender<Notification>,
    client: Client,
}

impl NotificationDispatcher {
    pub fn new() -> Self {
        let (tx, mut rx) = mpsc::channel(100);
        let client = Client::new();
        
        let dispatcher = Self {
            channels: Arc::new(RwLock::new(HashMap::new())),
            queue: tx,
            client: client.clone(),
        };

        // Start worker
        let channels = dispatcher.channels.clone();
        let client = client.clone();
        tokio::spawn(async move {
            while let Some(notification) = rx.recv().await {
                let channels = channels.read().await;
                for (_, channel) in channels.iter() {
                    if Self::should_send(channel, &notification) {
                        Self::dispatch_to_channel(channel, &notification, &client).await;
                    }
                }
            }
        });

        dispatcher
    }

    pub fn add_channel(&self, name: String, config: ChannelConfig) {
        let mut channels = self.channels.blocking_write();
        let mut config = config;
        config.channel_type = config.channel_type.clone();
        config.enabled = true;
        if config.min_level.is_empty() {
            config.min_level = "info".to_string();
        }
        channels.insert(name.clone(), config);
        println!("Added notification channel: {}", name);
    }

    pub fn remove_channel(&self, name: &str) {
        let mut channels = self.channels.blocking_write();
        channels.remove(name);
        println!("Removed notification channel: {}", name);
    }

    pub async fn send(&self, title: String, message: String, level: String) {
        let notification = Notification {
            title,
            message,
            level: level.to_lowercase(),
            metadata: HashMap::new(),
            timestamp: std::time::SystemTime::now(),
        };
        let _ = self.queue.send(notification).await;
    }

    pub async fn send_to(&self, title: String, message: String, level: String, channels: Vec<String>) {
        let notification = Notification {
            title,
            message,
            level: level.to_lowercase(),
            metadata: HashMap::new(),
            timestamp: std::time::SystemTime::now(),
        };
        
        let channel_map = self.channels.read().await;
        for channel_name in channels {
            if let Some(channel) = channel_map.get(&channel_name) {
                if Self::should_send(channel, &notification) {
                    Self::dispatch_to_channel(channel, &notification, &self.client).await;
                }
            }
        }
    }

    fn should_send(channel: &ChannelConfig, notification: &Notification) -> bool {
        if !channel.enabled { return false; }
        Self::level_priority(&notification.level) >= Self::level_priority(&channel.min_level)
    }

    fn level_priority(level: &str) -> i32 {
        match level.to_lowercase().as_str() {
            "debug" => 0,
            "info" => 1,
            "warning" => 2,
            "error" => 3,
            "critical" => 4,
            _ => 1,
        }
    }

    async fn dispatch_to_channel(channel: &ChannelConfig, notification: &Notification, client: &Client) {
        let result = match channel.channel_type.as_str() {
            "slack" => Self::send_slack(channel, notification, client).await,
            "email" => Self::send_email(channel, notification).await,
            "webhook" => Self::send_webhook(channel, notification, client).await,
            "telegram" => Self::send_telegram(channel, notification, client).await,
            "discord" => Self::send_discord(channel, notification, client).await,
            "pagerduty" => Self::send_pagerduty(channel, notification, client).await,
            _ => Err(format!("Unknown channel type: {}", channel.channel_type)),
        };

        match result {
            Ok(_) => println!("Sent notification to {}", channel.channel_type),
            Err(e) => eprintln!("Failed to send to {}: {}", channel.channel_type, e),
        }
    }

    fn format_slack(notification: &Notification) -> serde_json::Value {
        let colors = {
            let mut m = HashMap::new();
            m.insert("info", "#36a64f");
            m.insert("warning", "#ff9800");
            m.insert("error", "#f44336");
            m.insert("critical", "#b71c1c");
            m
        };
        serde_json::json!({
            "attachaches": [{
                "color": colors.get(notification.level.as_str()).unwrap_or(&"#36a64f"),
                "title": notification.title,
                "text": notification.message,
                "ts": notification.timestamp.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),
                "footer": format!("Level: {}", notification.level),
            }]
        })
    }

    fn format_webhook(notification: &Notification) -> serde_json::Value {
        serde_json::json!({
            "title": notification.title,
            "message": notification.message,
            "level": notification.level,
            "timestamp": notification.timestamp.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),
            "metadata": notification.metadata,
        })
    }

    fn format_telegram(notification: &Notification) -> String {
        format!("*{}*\n{}\n\n_Level: {}_", notification.title, notification.message, notification.level)
    }

    fn format_discord(notification: &Notification) -> serde_json::Value {
        let colors = {
            let mut m = HashMap::new();
            m.insert("info", 3447003);
            m.insert("warning", 16776960);
            m.insert("error", 15158332);
            m.insert("critical", 10038562);
            m
        };
        serde_json::json!({
            "embeds": [{
                "title": notification.title,
                "description": notification.message,
                "color": colors.get(notification.level.as_str()).unwrap_or(&3447003),
                "timestamp": notification.timestamp.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),
                "footer": { "text": format!("Level: {}", notification.level) },
            }]
        })
    }

    fn format_pagerduty(notification: &Notification, integration_key: &str) -> serde_json::Value {
        let severity = {
            let mut m = HashMap::new();
            m.insert("info", "info");
            m.insert("warning", "warning");
            m.insert("error", "error");
            m.insert("critical", "critical");
            m
        };
        serde_json::json!({
            "routing_key": integration_key,
            "event_action": "trigger",
            "payload": {
                "summary": notification.title,
                "source": "AutomationToolkit",
                "severity": severity.get(notification.level.as_str()).unwrap_or(&"error"),
                "custom_details": notification.metadata,
            }
        })
    }

    async fn send_slack(channel: &ChannelConfig, notification: &Notification, client: &Client) -> Result<(), String> {
        let webhook_url = channel.config.get("webhook_url")
            .ok_or("Slack webhook_url not configured")?;
        let payload = Self::format_slack(notification);
        client.post(webhook_url).json(&payload).send().await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn send_email(channel: &ChannelConfig, notification: &Notification) -> Result<(), String> {
        let config = &channel.config;
        let smtp_host = config.get("smtp_host").ok_or("smtp_host missing")?;
        let smtp_port = config.get("smtp_port").unwrap_or(&"587".to_string()).parse().unwrap_or(587);
        let username = config.get("username").ok_or("username missing")?;
        let password = config.get("password").ok_or("password missing")?;
        let from_addr = config.get("from_addr").ok_or("from_addr missing")?;
        let to_addrs = config.get("to_addrs").ok_or("to_addrs missing")?;

        let creds = Credentials::new(username.clone(), password.clone());
        let mailer = AsyncSmtpTransport::<Tokio1Executor>::relay(smtp_host)
            .map_err(|e| e.to_string())?
            .port(smtp_port)
            .credentials(creds)
            .build();

        let to_list: Vec<Mailbox> = to_addrs.split(',')
            .map(|s| s.trim().parse().unwrap())
            .collect();

        let email = Message::builder()
            .from(from_addr.parse().map_err(|e| e.to_string())?)
            .to(to_list)
            .subject(format!("[{}] {}", notification.level.to_uppercase(), notification.title))
            .multipart(MultiPart::alternative_plain_text(notification.message.clone()))
            .map_err(|e| e.to_string())?;

        mailer.send(email).await.map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn send_webhook(channel: &ChannelConfig, notification: &Notification, client: &Client) -> Result<(), String> {
        let url = channel.config.get("url").ok_or("Webhook URL not configured")?;
        let method = channel.config.get("method").unwrap_or(&"POST".to_string());
        let payload = Self::format_webhook(notification);
        
        let mut req = match method.as_str() {
            "GET" => client.get(url),
            "POST" => client.post(url),
            "PUT" => client.put(url),
            _ => client.post(url),
        };
        
        req = req.json(&payload);
        req.send().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn send_telegram(channel: &ChannelConfig, notification: &Notification, client: &Client) -> Result<(), String> {
        let bot_token = channel.config.get("bot_token").ok_or("bot_token missing")?;
        let chat_id = channel.config.get("chat_id").ok_or("chat_id missing")?;
        
        let url = format!("https://api.telegram.org/bot{}/sendMessage", bot_token);
        let payload = serde_json::json!({
            "chat_id": chat_id,
            "text": Self::format_telegram(notification),
            "parse_mode": "Markdown",
        });
        
        client.post(&url).json(&payload).send().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn send_discord(channel: &ChannelConfig, notification: &Notification, client: &Client) -> Result<(), String> {
        let webhook_url = channel.config.get("webhook_url").ok_or("Discord webhook_url missing")?;
        let payload = Self::format_discord(notification);
        client.post(webhook_url).json(&payload).send().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn send_pagerduty(channel: &ChannelConfig, notification: &Notification, client: &Client) -> Result<(), String> {
        let integration_key = channel.config.get("integration_key").ok_or("integration_key missing")?;
        let payload = Self::format_pagerduty(notification, integration_key);
        client.post("https://events.pagerduty.com/v2/enqueue")
            .json(&payload)
            .send().await
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}