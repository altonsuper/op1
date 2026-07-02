// Notification Dispatcher - Multi-channel notification delivery
package automation

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/smtp"
	"strings"
	"sync"
	"time"
)

// NotificationDispatcher dispatches notifications to multiple channels
type NotificationDispatcher struct {
	channels map[string]*ChannelConfig
	queue    chan *Notification
	running  bool
	client   *http.Client
	mu       sync.RWMutex
}

// NewNotificationDispatcher creates a new notification dispatcher
func NewNotificationDispatcher() *NotificationDispatcher {
	return &NotificationDispatcher{
		channels: make(map[string]*ChannelConfig),
		queue:    make(chan *Notification, 100),
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// AddChannel adds a notification channel
func (d *NotificationDispatcher) AddChannel(name string, config ChannelConfig) {
	d.mu.Lock()
	defer d.mu.Unlock()
	config.Name = name
	config.Enabled = true
	if config.MinLevel == "" {
		config.MinLevel = "info"
	}
	d.channels[name] = &config
	log.Printf("Added notification channel: %s (%s)", name, config.Type)
}

// RemoveChannel removes a notification channel
func (d *NotificationDispatcher) RemoveChannel(name string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.channels, name)
	log.Printf("Removed notification channel: %s", name)
}

// Send sends a notification to specified channels (or all)
func (d *NotificationDispatcher) Send(title, message, level string, channels ...string) {
	notification := &Notification{
		Title:     title,
		Message:   message,
		Level:     strings.ToLower(level),
		Metadata:  make(map[string]interface{}),
		Timestamp: time.Now(),
	}

	d.mu.RLock()
	defer d.mu.RUnlock()

	var targetChannels []*ChannelConfig
	if len(channels) == 0 {
		for _, c := range d.channels {
			targetChannels = append(targetChannels, c)
		}
	} else {
		for _, name := range channels {
			if c, ok := d.channels[name]; ok {
				targetChannels = append(targetChannels, c)
			}
		}
	}

	for _, channel := range targetChannels {
		if d.shouldSend(channel, notification) {
			go d.dispatchToChannel(channel, notification)
		}
	}
}

// SendAsync sends a notification asynchronously via queue
func (d *NotificationDispatcher) SendAsync(notification *Notification) {
	select {
	case d.queue <- notification:
	default:
		log.Println("Notification queue full, dropping notification")
	}
}

// StartWorker starts the background worker
func (d *NotificationDispatcher) StartWorker() {
	if d.running {
		return
	}
	d.running = true
	go d.worker()
	log.Println("Notification worker started")
}

// StopWorker stops the background worker
func (d *NotificationDispatcher) StopWorker() {
	d.running = false
	log.Println("Notification worker stopped")
}

func (d *NotificationDispatcher) worker() {
	for d.running {
		select {
		case notification := <-d.queue:
			d.Send(notification.Title, notification.Message, notification.Level)
		case <-time.After(time.Second):
			// Periodic check
		}
	}
}

func (d *NotificationDispatcher) shouldSend(channel *ChannelConfig, notification *Notification) bool {
	if !channel.Enabled {
		return false
	}
	return levelPriority(notification.Level) >= levelPriority(channel.MinLevel)
}

func levelPriority(level string) int {
	switch strings.ToLower(level) {
	case "debug":
		return 0
	case "info":
		return 1
	case "warning":
		return 2
	case "error":
		return 3
	case "critical":
		return 4
	default:
		return 1
	}
}

func (d *NotificationDispatcher) dispatchToChannel(channel *ChannelConfig, notification *Notification) {
	var err error

	switch channel.Type {
	case "slack":
		err = d.sendSlack(channel, notification)
	case "email":
		err = d.sendEmail(channel, notification)
	case "webhook":
		err = d.sendWebhook(channel, notification)
	case "telegram":
		err = d.sendTelegram(channel, notification)
	case "discord":
		err = d.sendDiscord(channel, notification)
	case "pagerduty":
		err = d.sendPagerDuty(channel, notification)
	default:
		err = fmt.Errorf("unknown channel type: %s", channel.Type)
	}

	if err != nil {
		log.Printf("Failed to send to %s: %v", channel.Name, err)
	} else {
		log.Printf("Sent notification to %s", channel.Name)
	}
}

func (d *NotificationDispatcher) sendSlack(channel *ChannelConfig, notification *Notification) error {
	webhookURL := channel.Config["webhook_url"]
	if webhookURL == "" {
		return fmt.Errorf("slack webhook_url not configured")
	}

	color := map[string]string{
		"info": "#36a64f", "warning": "#ff9800",
		"error": "#f44336", "critical": "#b71c1c",
	}[notification.Level]

	payload := map[string]interface{}{
		"attachments": []map[string]interface{}{
			{
				"color":  color[notification.Level],
				"title":  notification.Title,
				"text":   notification.Message,
				"ts":     notification.Timestamp.Unix(),
				"footer": "Level: " + notification.Level,
			},
		},
	}

	return d.postJSON(webhookURL, payload)
}

func (d *NotificationDispatcher) sendEmail(channel *ChannelConfig, notification *Notification) error {
	config := channel.Config
	smtpHost := config["smtp_host"]
	smtpPort := config["smtp_port"]
	username := config["username"]
	password := config["password"]
	fromAddr := config["from_addr"]
	toAddrs := strings.Split(config["to_addrs"], ",")

	if smtpHost == "" || username == "" || password == "" || fromAddr == "" || len(toAddrs) == 0 {
		return fmt.Errorf("email config incomplete")
	}

	if smtpPort == "" {
		smtpPort = "587"
	}

	msg := fmt.Sprintf("Subject: [%s] %s\n\n%s",
		strings.ToUpper(notification.Level), notification.Title, notification.Message)

	auth := smtp.PlainAuth("", username, password, smtpHost)
	return smtp.SendMail(smtpHost+":"+smtpPort, auth, fromAddr, toAddrs, []byte(msg))
}

func (d *NotificationDispatcher) sendWebhook(channel *ChannelConfig, notification *Notification) error {
	url := channel.Config["url"]
	if url == "" {
		return fmt.Errorf("webhook URL not configured")
	}

	method := channel.Config["method"]
	if method == "" {
		method = "POST"
	}

	headers := make(map[string]string)
	for k, v := range channel.Config {
		if strings.HasPrefix(k, "header_") {
			headers[strings.TrimPrefix(k, "header_")] = v
		}
	}

	payload := map[string]interface{}{
		"title":     notification.Title,
		"message":   notification.Message,
		"level":     notification.Level,
		"timestamp": notification.Timestamp.Format(time.RFC3339),
		"metadata":  notification.Metadata,
	}

	return d.request(method, url, payload, headers)
}

func (d *NotificationDispatcher) sendTelegram(channel *ChannelConfig, notification *Notification) error {
	botToken := channel.Config["bot_token"]
	chatID := channel.Config["chat_id"]

	if botToken == "" || chatID == "" {
		return fmt.Errorf("telegram bot_token and chat_id required")
	}

	url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", botToken)
	payload := map[string]interface{}{
		"chat_id":    chatID,
		"text":       fmt.Sprintf("*%s*\n%s\n\n_Level: %s_", notification.Title, notification.Message, notification.Level),
		"parse_mode": "Markdown",
	}

	return d.postJSON(url, payload)
}

func (d *NotificationDispatcher) sendDiscord(channel *ChannelConfig, notification *Notification) error {
	webhookURL := channel.Config["webhook_url"]
	if webhookURL == "" {
		return fmt.Errorf("discord webhook_url not configured")
	}

	color := map[string]int{
		"info": 3447003, "warning": 16776960,
		"error": 15158332, "critical": 10038562,
	}[notification.Level]

	payload := map[string]interface{}{
		"embeds": []map[string]interface{}{
			{
				"title":       notification.Title,
				"description": notification.Message,
				"color":       color,
				"timestamp":   notification.Timestamp.Format(time.RFC3339),
				"footer": map[string]string{
					"text": "Level: " + notification.Level,
				},
			},
		},
	}

	return d.postJSON(webhookURL, payload)
}

func (d *NotificationDispatcher) sendPagerDuty(channel *ChannelConfig, notification *Notification) error {
	integrationKey := channel.Config["integration_key"]
	if integrationKey == "" {
		return fmt.Errorf("pagerduty integration_key required")
	}

	url := "https://events.pagerduty.com/v2/enqueue"
	severity := map[string]string{
		"info": "info", "warning": "warning",
		"error": "error", "critical": "critical",
	}[notification.Level]

	payload := map[string]interface{}{
		"routing_key": integrationKey,
		"event_action": "trigger",
		"payload": map[string]interface{}{
			"summary":       notification.Title,
			"source":        "AutomationToolkit",
			"severity":      severity,
			"custom_details": notification.Metadata,
		},
	}

	return d.postJSON(url, payload)
}

func (d *NotificationDispatcher) postJSON(url string, payload interface{}) error {
	return d.request("POST", url, payload, nil)
}

func (d *NotificationDispatcher) request(method, url string, payload interface{}, headers map[string]string) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequest(method, url, bytes.NewBuffer(body))
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("request failed with status: %d", resp.StatusCode)
	}

	return nil
}