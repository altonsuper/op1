// API Poller - Poll HTTP endpoints with exponential backoff and retries
package automation

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"
)

// APIPoller polls an HTTP endpoint with exponential backoff
type APIPoller struct {
	url             string
	interval        time.Duration
	maxRetries      int
	backoffFactor   float64
	timeout         time.Duration
	expectedStatus  int
	headers         map[string]string
	onSuccess       func(interface{})
	onFailure       func(error)
	onChange        func(interface{}, interface{})
	client          *http.Client
	lastData        interface{}
	running         bool
	stopCh          chan struct{}
}

// NewAPIPoller creates a new API poller
func NewAPIPoller(url string, interval, maxRetries int, backoffFactor float64) *APIPoller {
	return &APIPoller{
		url:            url,
		interval:       time.Duration(interval) * time.Second,
		maxRetries:     maxRetries,
		backoffFactor:  backoffFactor,
		timeout:        30 * time.Second,
		expectedStatus: 200,
		headers:        make(map[string]string),
		onSuccess:      func(interface{}) {},
		onFailure:      func(error) {},
		onChange:       func(interface{}, interface{}) {},
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
		stopCh: make(chan struct{}),
	}
}

// OnSuccess sets the success callback
func (p *APIPoller) OnSuccess(fn func(interface{})) {
	p.onSuccess = fn
}

// OnFailure sets the failure callback
func (p *APIPoller) OnFailure(fn func(error)) {
	p.onFailure = fn
}

// OnChange sets the change detection callback
func (p *APIPoller) OnChange(fn func(interface{}, interface{})) {
	p.onChange = fn
}

// SetHeaders sets custom headers
func (p *APIPoller) SetHeaders(headers map[string]string) {
	p.headers = headers
}

// SetTimeout sets the request timeout
func (p *APIPoller) SetTimeout(timeout time.Duration) {
	p.timeout = timeout
	p.client.Timeout = timeout
}

// Start begins polling
func (p *APIPoller) Start() {
	if p.running {
		log.Println("Poller already running")
		return
	}

	p.running = true
	log.Printf("Starting poller for %s (interval: %v)", p.url, p.interval)

	go p.pollLoop()
}

// Stop stops polling
func (p *APIPoller) Stop() {
	p.running = false
	close(p.stopCh)
	log.Println("Poller stopped")
}

func (p *APIPoller) pollLoop() {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.pollWithRetry()
		}
	}
}

func (p *APIPoller) pollWithRetry() {
	for attempt := 1; attempt <= p.maxRetries; attempt++ {
		result := p.pollOnce(attempt)
		if result.Success {
			return
		}

		if attempt < p.maxRetries {
			delay := time.Duration(float64(time.Second) * p.backoffFactor * float64(attempt))
			log.Printf("Poll failed (attempt %d/%d): %v. Retrying in %v...",
				attempt, p.maxRetries, result.Error, delay)
			time.Sleep(delay)
		}
	}
}

type pollResult struct {
	Success bool
	Status  int
	Data    interface{}
	Error   error
}

func (p *APIPoller) pollOnce(attempt int) pollResult {
	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", p.url, nil)
	if err != nil {
		return pollResult{Error: err}
	}

	for k, v := range p.headers {
		req.Header.Set(k, v)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return pollResult{Error: err}
	}
	defer resp.Body.Close()

	var data interface{}
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return pollResult{Status: resp.StatusCode, Error: err}
	}

	success := resp.StatusCode == p.expectedStatus

	result := pollResult{
		Success: success,
		Status:  resp.StatusCode,
		Data:    data,
	}

	if success {
		p.onSuccess(data)
		if p.onChange != nil && p.lastData != nil {
			p.onChange(p.lastData, data)
		}
		p.lastData = data
	} else {
		result.Error = &pollError{Status: resp.StatusCode}
		p.onFailure(result.Error)
	}

	return result
}

type pollError struct {
	Status int
}

func (e *pollError) Error() string {
	return "HTTP " + string(rune(e.Status))
}

// PollOnce performs a single poll with retries
func (p *APIPoller) PollOnce() (interface{}, error) {
	for attempt := 1; attempt <= p.maxRetries; attempt++ {
		result := p.pollOnce(attempt)
		if result.Success {
			return result.Data, nil
		}
		if attempt < p.maxRetries {
			delay := time.Duration(float64(time.Second) * p.backoffFactor * float64(attempt))
			time.Sleep(delay)
		}
	}
	return nil, &pollError{Status: 0}
}