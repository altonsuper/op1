// Notification Dispatcher - Multi-channel notification delivery
const http = require('http');
const https = require('https');
const nodemailer = require('nodemailer');

class NotificationDispatcher {
  constructor() {
    this.channels = new Map();
    this.queue = [];
    this.running = false;
    this.client = {
      get: (url) => this._request('GET', url),
      post: (url, data, headers) => this._request('POST', url, data, headers),
    };
  }

  addChannel(name, config) {
    config.name = name;
    config.enabled = config.enabled !== false;
    config.minLevel = config.minLevel || 'info';
    this.channels.set(name, config);
    console.log(`Added notification channel: ${name} (${config.type})`);
  }

  removeChannel(name) {
    this.channels.delete(name);
    console.log(`Removed notification channel: ${name}`);
  }

  send(title, message, level, channels) {
    const notification = {
      title,
      message,
      level: level.toLowerCase(),
      metadata: {},
      timestamp: new Date(),
    };

    const targetChannels = channels?.length 
      ? channels.map(c => this.channels.get(c)).filter(Boolean)
      : Array.from(this.channels.values());

    for (const channel of targetChannels) {
      if (this._shouldSend(channel, notification)) {
        this._dispatchToChannel(channel, notification);
      }
    }
  }

  sendAsync(notification) {
    this.queue.push(notification);
  }

  startWorker() {
    if (this.running) return;
    this.running = true;
    this._worker();
    console.log('Notification worker started');
  }

  stopWorker() {
    this.running = false;
    console.log('Notification worker stopped');
  }

  async _worker() {
    while (this.running) {
      if (this.queue.length > 0) {
        const notification = this.queue.shift();
        this.send(notification.title, notification.message, notification.level);
      }
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
  }

  _shouldSend(channel, notification) {
    if (!channel.enabled) return false;
    return this._levelPriority(notification.level) >= this._levelPriority(channel.minLevel);
  }

  _levelPriority(level) {
    const levels = { debug: 0, info: 1, warning: 2, error: 3, critical: 4 };
    return levels[level.toLowerCase()] ?? 1;
  }

  async _dispatchToChannel(channel, notification) {
    try {
      switch (channel.type) {
        case 'slack':
          await this._sendSlack(channel, notification);
          break;
        case 'email':
          await this._sendEmail(channel, notification);
          break;
        case 'webhook':
          await this._sendWebhook(channel, notification);
          break;
        case 'telegram':
          await this._sendTelegram(channel, notification);
          break;
        case 'discord':
          await this._sendDiscord(channel, notification);
          break;
        case 'pagerduty':
          await this._sendPagerDuty(channel, notification);
          break;
        default:
          throw new Error(`Unknown channel type: ${channel.type}`);
      }
      console.log(`Sent notification to ${channel.name}`);
    } catch (error) {
      console.error(`Failed to send to ${channel.name}:`, error.message);
    }
  }

  _formatSlack(notification) {
    const colors = {
      info: '#36a64f', warning: '#ff9800', error: '#f44336', critical: '#b71c1c',
    };
    return JSON.stringify({
      attachments: [{
        color: colors[notification.level] || colors.info,
        title: notification.title,
        text: notification.message,
        ts: Math.floor(notification.timestamp.getTime() / 1000),
        footer: `Level: ${notification.level}`,
      }],
    });
  }

  _formatEmail(notification) {
    return `Subject: [${notification.level.toUpperCase()}] ${notification.title}\n\n${notification.message}`;
  }

  _formatWebhook(notification) {
    return JSON.stringify({
      title: notification.title,
      message: notification.message,
      level: notification.level,
      timestamp: notification.timestamp.toISOString(),
      metadata: notification.metadata,
    });
  }

  _formatTelegram(notification) {
    return `*${notification.title}*\n${notification.message}\n\n_Level: ${notification.level}_`;
  }

  _formatDiscord(notification) {
    const colors = { info: 3447003, warning: 16776960, error: 15158332, critical: 10038562 };
    return JSON.stringify({
      embeds: [{
        title: notification.title,
        description: notification.message,
        color: colors[notification.level] || colors.info,
        timestamp: notification.timestamp.toISOString(),
        footer: { text: `Level: ${notification.level}` },
      }],
    });
  }

  _formatPagerDuty(notification) {
    const severity = { info: 'info', warning: 'warning', error: 'error', critical: 'critical' };
    return JSON.stringify({
      routing_key: channel.config.integration_key,
      event_action: 'trigger',
      payload: {
        summary: notification.title,
        source: 'AutomationToolkit',
        severity: severity[notification.level] || 'error',
        custom_details: notification.metadata,
      },
    });
  }

  async _sendSlack(channel, notification) {
    const webhookUrl = channel.config.webhook_url;
    if (!webhookUrl) throw new Error('Slack webhook_url not configured');
    await this.client.post(webhookUrl, JSON.parse(this._formatSlack(notification)));
  }

  async _sendEmail(channel, notification) {
    const config = channel.config;
    const required = ['smtpHost', 'username', 'password', 'fromAddr', 'toAddrs'];
    for (const field of required) {
      if (!config[field]) throw new Error(`Email config missing: ${field}`);
    }

    const transporter = nodemailer.createTransport({
      host: config.smtpHost,
      port: config.smtpPort || 587,
      secure: config.smtpPort === 465,
      auth: { user: config.username, pass: config.password },
    });

    const toAddrs = config.toAddrs.split(',').map(s => s.trim());
    
    await transporter.sendMail({
      from: config.fromAddr,
      to: toAddrs.join(', '),
      subject: `[${notification.level.toUpperCase()}] ${notification.title}`,
      text: notification.message,
    });
  }

  async _sendWebhook(channel, notification) {
    const url = channel.config.url;
    if (!url) throw new Error('Webhook URL not configured');
    
    const method = channel.config.method || 'POST';
    const headers = { 'Content-Type': 'application/json', ...channel.config.headers };
    
    await this.client.post(url, JSON.parse(this._formatWebhook(notification)), headers);
  }

  async _sendTelegram(channel, notification) {
    const { bot_token, chat_id } = channel.config;
    if (!bot_token || !chat_id) throw new Error('Telegram bot_token and chat_id required');
    
    const url = `https://api.telegram.org/bot${bot_token}/sendMessage`;
    await this.client.post(url, {
      chat_id,
      text: this._formatTelegram(notification),
      parse_mode: 'Markdown',
    });
  }

  async _sendDiscord(channel, notification) {
    const webhookUrl = channel.config.webhook_url;
    if (!webhookUrl) throw new Error('Discord webhook_url not configured');
    await this.client.post(webhookUrl, JSON.parse(this._formatDiscord(notification)));
  }

  async _sendPagerDuty(channel, notification) {
    const integrationKey = channel.config.integration_key;
    if (!integrationKey) throw new Error('PagerDuty integration_key required');
    
    await this.client.post('https://events.pagerduty.com/v2/enqueue', 
      JSON.parse(this._formatPagerDuty(notification)));
  }

  _request(method, url, data = null, headers = {}) {
    return new Promise((resolve, reject) => {
      const parsed = new URL(url);
      const isHttps = parsed.protocol === 'https:';
      const client = isHttps ? https : http;
      
      const options = {
        hostname: parsed.hostname,
        port: parsed.port || (isHttps ? 443 : 80),
        path: parsed.pathname + parsed.search,
        method,
        headers: {
          'Content-Type': 'application/json',
          ...headers,
        },
      };

      const req = client.request(options, (res) => {
        let body = '';
        res.on('data', chunk => body += chunk);
        res.on('end', () => {
          if (res.statusCode >= 400) {
            reject(new Error(`HTTP ${res.statusCode}`));
          } else {
            resolve({ status: res.statusCode, data: body });
          }
        });
      });

      req.on('error', reject);
      req.setTimeout(10000, () => req.destroy(new Error('Timeout')));

      if (data) {
        const payload = typeof data === 'string' ? data : JSON.stringify(data);
        req.write(payload);
      }
      req.end();
    });
  }
}

module.exports = NotificationDispatcher;