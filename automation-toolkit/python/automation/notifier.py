"""
Notification Dispatcher - Multi-channel notification delivery.
"""

import asyncio
import logging
import smtplib
from typing import Dict, List, Optional, Callable, Any
from dataclasses import dataclass
from datetime import datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import aiohttp
import json

logger = logging.getLogger(__name__)


@dataclass
class Notification:
    """A notification message."""
    title: str
    message: str
    level: str = "info"  # info, warning, error, critical
    metadata: Dict[str, Any] = None
    timestamp: datetime = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now()
        if self.metadata is None:
            self.metadata = {}


@dataclass
class ChannelConfig:
    """Configuration for a notification channel."""
    name: str
    type: str  # slack, email, webhook, telegram, discord, pagerduty, etc.
    config: Dict[str, Any]
    enabled: bool = True
    min_level: str = "info"
    formatter: Optional[Callable[[Notification], str]] = None


class NotificationDispatcher:
    """Dispatch notifications to multiple channels."""
    
    LEVELS = {"debug": 0, "info": 1, "warning": 2, "error": 3, "critical": 4}
    
    def __init__(self):
        self.channels: Dict[str, ChannelConfig] = {}
        self._session: Optional[aiohttp.ClientSession] = None
        self._queue: asyncio.Queue = asyncio.Queue()
        self._running = False
        self._worker_task: Optional[asyncio.Task] = None
    
    def add_channel(self, name: str, type: str, config: Dict[str, Any],
                   enabled: bool = True, min_level: str = "info",
                   formatter: Optional[Callable[[Notification], str]] = None):
        """Add a notification channel."""
        self.channels[name] = ChannelConfig(
            name=name,
            type=type,
            config=config,
            enabled=enabled,
            min_level=min_level,
            formatter=formatter,
        )
        logger.info(f"Added notification channel: {name} ({type})")
    
    def remove_channel(self, name: str):
        """Remove a notification channel."""
        if name in self.channels:
            del self.channels[name]
            logger.info(f"Removed notification channel: {name}")
    
    def _should_send(self, channel: ChannelConfig, notification: Notification) -> bool:
        """Check if notification should be sent to channel."""
        if not channel.enabled:
            return False
        return self.LEVELS.get(notification.level, 1) >= self.LEVELS.get(channel.min_level, 1)
    
    def _format_message(self, channel: ChannelConfig, notification: Notification) -> str:
        """Format notification for a specific channel."""
        if channel.formatter:
            return channel.formatter(notification)
        
        # Default formatters by channel type
        if channel.type == "slack":
            color = {"info": "#36a64f", "warning": "#ff9800", "error": "#f44336", "critical": "#b71c1c"}
            return json.dumps({
                "attachments": [{
                    "color": color.get(notification.level, "#36a64f"),
                    "title": notification.title,
                    "text": notification.message,
                    "ts": int(notification.timestamp.timestamp()),
                    "footer": f"Level: {notification.level}",
                }]
            })
        
        elif channel.type == "email":
            return f"Subject: [{notification.level.upper()}] {notification.title}\n\n{notification.message}"
        
        elif channel.type == "webhook":
            return json.dumps({
                "title": notification.title,
                "message": notification.message,
                "level": notification.level,
                "timestamp": notification.timestamp.isoformat(),
                "metadata": notification.metadata,
            })
        
        elif channel.type == "telegram":
            return f"*{notification.title}*\n{notification.message}\n\n_Level: {notification.level}_"
        
        elif channel.type == "discord":
            color = {"info": 3447003, "warning": 16776960, "error": 15158332, "critical": 10038562}
            return json.dumps({
                "embeds": [{
                    "title": notification.title,
                    "description": notification.message,
                    "color": color.get(notification.level, 3447003),
                    "timestamp": notification.timestamp.isoformat(),
                    "footer": {"text": f"Level: {notification.level}"},
                }]
            })
        
        return f"[{notification.level.upper()}] {notification.title}: {notification.message}"
    
    async def _send_slack(self, channel: ChannelConfig, notification: Notification):
        """Send to Slack webhook."""
        webhook_url = channel.config.get("webhook_url")
        if not webhook_url:
            raise ValueError("Slack webhook_url not configured")
        
        payload = json.loads(self._format_message(channel, notification))
        async with self._session.post(webhook_url, json=payload) as resp:
            if resp.status != 200:
                raise Exception(f"Slack webhook failed: {resp.status}")
    
    async def _send_email(self, channel: ChannelConfig, notification: Notification):
        """Send via SMTP email."""
        config = channel.config
        smtp_host = config.get("smtp_host")
        smtp_port = config.get("smtp_port", 587)
        username = config.get("username")
        password = config.get("password")
        from_addr = config.get("from_addr")
        to_addrs = config.get("to_addrs", [])
        
        if not all([smtp_host, username, password, from_addr, to_addrs]):
            raise ValueError("Email config incomplete")
        
        msg = MIMEMultipart()
        msg["From"] = from_addr
        msg["To"] = ", ".join(to_addrs)
        msg["Subject"] = f"[{notification.level.upper()}] {notification.title}"
        msg.attach(MIMEText(notification.message, "plain"))
        
        # Use asyncio thread pool for blocking SMTP
        def send():
            with smtplib.SMTP(smtp_host, smtp_port) as server:
                server.starttls()
                server.login(username, password)
                server.send_message(msg)
        
        await asyncio.get_event_loop().run_in_executor(None, send)
    
    async def _send_webhook(self, channel: ChannelConfig, notification: Notification):
        """Send to generic webhook."""
        url = channel.config.get("url")
        headers = channel.config.get("headers", {})
        method = channel.config.get("method", "POST")
        
        if not url:
            raise ValueError("Webhook URL not configured")
        
        payload = json.loads(self._format_message(channel, notification))
        async with self._session.request(method, url, json=payload, headers=headers) as resp:
            if resp.status >= 400:
                raise Exception(f"Webhook failed: {resp.status}")
    
    async def _send_telegram(self, channel: ChannelConfig, notification: Notification):
        """Send to Telegram bot."""
        bot_token = channel.config.get("bot_token")
        chat_id = channel.config.get("chat_id")
        
        if not bot_token or not chat_id:
            raise ValueError("Telegram bot_token and chat_id required")
        
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": self._format_message(channel, notification),
            "parse_mode": "Markdown",
        }
        
        async with self._session.post(url, json=payload) as resp:
            if resp.status != 200:
                raise Exception(f"Telegram API failed: {resp.status}")
    
    async def _send_discord(self, channel: ChannelConfig, notification: Notification):
        """Send to Discord webhook."""
        webhook_url = channel.config.get("webhook_url")
        if not webhook_url:
            raise ValueError("Discord webhook_url not configured")
        
        payload = json.loads(self._format_message(channel, notification))
        async with self._session.post(webhook_url, json=payload) as resp:
            if resp.status != 200:
                raise Exception(f"Discord webhook failed: {resp.status}")
    
    async def _send_pagerduty(self, channel: ChannelConfig, notification: Notification):
        """Send to PagerDuty Events API."""
        integration_key = channel.config.get("integration_key")
        if not integration_key:
            raise ValueError("PagerDuty integration_key required")
        
        url = "https://events.pagerduty.com/v2/enqueue"
        severity_map = {"info": "info", "warning": "warning", "error": "error", "critical": "critical"}
        
        payload = {
            "routing_key": integration_key,
            "event_action": "trigger",
            "payload": {
                "summary": notification.title,
                "source": "AutomationToolkit",
                "severity": severity_map.get(notification.level, "error"),
                "custom_details": notification.metadata,
            }
        }
        
        async with self._session.post(url, json=payload) as resp:
            if resp.status != 202:
                raise Exception(f"PagerDuty failed: {resp.status}")
    
    async def _dispatch_to_channel(self, channel: ChannelConfig, notification: Notification):
        """Dispatch a notification to a single channel."""
        senders = {
            "slack": self._send_slack,
            "email": self._send_email,
            "webhook": self._send_webhook,
            "telegram": self._send_telegram,
            "discord": self._send_discord,
            "pagerduty": self._send_pagerduty,
        }
        
        sender = senders.get(channel.type)
        if not sender:
            raise ValueError(f"Unknown channel type: {channel.type}")
        
        await sender(channel, notification)
    
    async def send(self, notification: Notification, channels: Optional[List[str]] = None):
        """Send notification to specified channels (or all)."""
        if channels is None:
            target_channels = list(self.channels.values())
        else:
            target_channels = [self.channels[c] for c in channels if c in self.channels]
        
        # Send to all eligible channels concurrently
        tasks = []
        for channel in target_channels:
            if self._should_send(channel, notification):
                tasks.append(self._dispatch_to_channel(channel, notification))
        
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for channel, result in zip(target_channels, results):
                if isinstance(result, Exception):
                    logger.error(f"Failed to send to {channel.name}: {result}")
                else:
                    logger.debug(f"Sent to {channel.name}")
    
    async def send_async(self, title: str, message: str, level: str = "info",
                        metadata: Optional[Dict] = None,
                        channels: Optional[List[str]] = None):
        """Convenience method to send notification."""
        notification = Notification(
            title=title,
            message=message,
            level=level,
            metadata=metadata or {},
        )
        await self.send(notification, channels)
    
    async def start_worker(self):
        """Start background worker for queued notifications."""
        if self._running:
            return
        
        self._running = True
        self._worker_task = asyncio.create_task(self._worker())
        logger.info("Notification worker started")
    
    async def stop_worker(self):
        """Stop background worker."""
        self._running = False
        if self._worker_task:
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
        logger.info("Notification worker stopped")
    
    async def _worker(self):
        """Background worker processing notification queue."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        
        while self._running:
            try:
                notification, channels = await asyncio.wait_for(
                    self._queue.get(), timeout=1.0
                )
                await self.send(notification, channels)
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Worker error: {e}")
    
    def queue(self, notification: Notification, channels: Optional[List[str]] = None):
        """Queue notification for background delivery."""
        self._queue.put_nowait((notification, channels))
    
    async def close(self):
        """Clean up resources."""
        await self.stop_worker()
        if self._session and not self._session.closed:
            await self._session.close()


# Example usage
async def demo():
    dispatcher = NotificationDispatcher()
    
    # Add channels
    dispatcher.add_channel(
        "slack_alerts",
        "slack",
        {"webhook_url": "https://hooks.slack.com/services/..."},
        min_level="warning",
    )
    
    dispatcher.add_channel(
        "email_critical",
        "email",
        {
            "smtp_host": "smtp.gmail.com",
            "smtp_port": 587,
            "username": "alerts@example.com",
            "password": "app_password",
            "from_addr": "alerts@example.com",
            "to_addrs": ["oncall@example.com"],
        },
        min_level="error",
    )
    
    dispatcher.add_channel(
        "webhook_log",
        "webhook",
        {
            "url": "https://webhook.site/...",
            "headers": {"Authorization": "Bearer token"},
        },
        min_level="info",
    )
    
    dispatcher.add_channel(
        "telegram_bot",
        "telegram",
        {"bot_token": "123456:ABC-DEF", "chat_id": "-1001234567890"},
        min_level="warning",
    )
    
    # Send notifications
    await dispatcher.send_async(
        title="Service Health Check",
        message="API latency increased to 2.5s (threshold: 1s)",
        level="warning",
        metadata={"service": "api", "latency_ms": 2500},
    )
    
    await dispatcher.send_async(
        title="Database Connection Failed",
        message="Unable to connect to primary database after 3 retries",
        level="critical",
        metadata={"host": "db-primary", "retries": 3},
    )
    
    await dispatcher.close()


if __name__ == "__main__":
    asyncio.run(demo())