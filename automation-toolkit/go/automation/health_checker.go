// Health Checker - Service health monitoring
package automation

import (
	"context"
	"crypto/tls"
	"log"
	"net"
	"net/http"
	"time"
)

// HealthChecker monitors service health
type HealthChecker struct {
	checks    map[string]*HealthCheck
	results   map[string]*CheckResult
	onChange  func(string, CheckStatus, CheckStatus)
	onFailure func(*CheckResult)
	onRecovery func(*CheckResult)
	running   bool
	client    *http.Client
}

// NewHealthChecker creates a new health checker
func NewHealthChecker() *HealthChecker {
	return &HealthChecker{
		checks:  make(map[string]*HealthCheck),
		results: make(map[string]*CheckResult),
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// AddCheck adds a health check
func (h *HealthChecker) AddCheck(check HealthCheck) {
	check.Enabled = true
	h.checks[check.Name] = &check
	log.Printf("Added health check: %s (%s)", check.Name, check.Type)
}

// RemoveCheck removes a health check
func (h *HealthChecker) RemoveCheck(name string) {
	delete(h.checks, name)
	delete(h.results, name)
}

// OnChange sets the status change callback
func (h *HealthChecker) OnChange(fn func(string, CheckStatus, CheckStatus)) {
	h.onChange = fn
}

// OnFailure sets the failure callback
func (h *HealthChecker) OnFailure(fn func(*CheckResult)) {
	h.onFailure = fn
}

// OnRecovery sets the recovery callback
func (h *HealthChecker) OnRecovery(fn func(*CheckResult)) {
	h.onRecovery = fn
}

// Start starts all health checks
func (h *HealthChecker) Start() {
	if h.running {
		log.Println("Health checker already running")
		return
	}
	h.running = true
	log.Println("Health checker started")

	for name, check := range h.checks {
		go h.runCheckLoop(name, check)
	}
}

// Stop stops all health checks
func (h *HealthChecker) Stop() {
	h.running = false
	log.Println("Health checker stopped")
}

func (h *HealthChecker) runCheckLoop(name string, check *HealthCheck) {
	ticker := time.NewTicker(time.Duration(check.Interval) * time.Second)
	defer ticker.Stop()

	// Run immediately
	h.executeCheck(name, check)

	for {
		select {
		case <-ticker.C:
			if !h.running || !check.Enabled {
				return
			}
			h.executeCheck(name, check)
		}
	}
}

func (h *HealthChecker) executeCheck(name string, check *HealthCheck) {
	var result *CheckResult

	switch check.Type {
	case CheckHTTP, CheckHTTPS:
		result = h.checkHTTP(check)
	case CheckTCP:
		result = h.checkTCP(check)
	case CheckSSL:
		result = h.checkSSL(check)
	case CheckDNS:
		result = h.checkDNS(check)
	default:
		result = &CheckResult{
			Name:   name,
			Status: StatusUnknown,
			Message: "Unknown check type",
		}
	}

	// Handle status change
	previous := h.results[name]
	if previous != nil && previous.Status != result.Status {
		if h.onChange != nil {
			h.onChange(name, previous.Status, result.Status)
		}
		if result.Status == StatusHealthy && previous.Status != StatusHealthy {
			if h.onRecovery != nil {
				h.onRecovery(result)
			}
		} else if result.Status != StatusHealthy && previous.Status == StatusHealthy {
			if h.onFailure != nil {
				h.onFailure(result)
			}
		}
	}

	h.results[name] = result
}

func (h *HealthChecker) checkHTTP(check *HealthCheck) *CheckResult {
	start := time.Now()
	url := check.Target
	if check.Type == CheckHTTPS && !isHTTPS(url) {
		url = "https://" + url
	} else if check.Type == CheckHTTP && !isHTTP(url) {
		url = "http://" + url
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(check.Timeout)*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusUnhealthy,
			Timestamp:  time.Now(),
			DurationMs: float64(time.Since(start).Milliseconds()),
			Message:    "Request creation failed: " + err.Error(),
			Error:      err.Error(),
		}
	}

	for k, v := range check.Headers {
		req.Header.Set(k, v)
	}

	resp, err := h.client.Do(req)
	duration := float64(time.Since(start).Milliseconds())

	if err != nil {
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusUnhealthy,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    "Request failed: " + err.Error(),
			Error:      err.Error(),
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode == check.ExpectedStatus {
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusHealthy,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    "HTTP " + http.StatusText(resp.StatusCode),
			Details: map[string]interface{}{
				"status": resp.StatusCode,
			},
		}
	}

	return &CheckResult{
		Name:       check.Name,
		Status:     StatusUnhealthy,
		Timestamp:  time.Now(),
		DurationMs: duration,
		Message:    "HTTP " + http.StatusText(resp.StatusCode) + " (expected " + http.StatusText(check.ExpectedStatus) + ")",
		Details: map[string]interface{}{
			"status": resp.StatusCode,
		},
		Error: "Unexpected status",
	}
}

func (h *HealthChecker) checkTCP(check *HealthCheck) *CheckResult {
	start := time.Now()
	host := check.Target
	port := check.Port
	if port == 0 {
		port = 80
	}

	address := fmt.Sprintf("%s:%d", host, port)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(check.Timeout)*time.Second)
	defer cancel()

	dialer := &net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	duration := float64(time.Since(start).Milliseconds())

	if err != nil {
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusUnhealthy,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    "TCP connection failed: " + err.Error(),
			Error:      err.Error(),
		}
	}
	conn.Close()

	return &CheckResult{
		Name:       check.Name,
		Status:     StatusHealthy,
		Timestamp:  time.Now(),
		DurationMs: duration,
		Message:    "TCP connection successful",
		Details: map[string]interface{}{
			"host": host,
			"port": port,
		},
	}
}

func (h *HealthChecker) checkSSL(check *HealthCheck) *CheckResult {
	start := time.Now()
	host := check.Target
	port := check.Port
	if port == 0 {
		port = 443
	}

	address := fmt.Sprintf("%s:%d", host, port)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(check.Timeout)*time.Second)
	defer cancel()

	dialer := &net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		duration := float64(time.Since(start).Milliseconds())
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusUnhealthy,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    "TCP connection failed: " + err.Error(),
			Error:      err.Error(),
		}
	}

	tlsConn := tls.Client(conn, &tls.Config{
		ServerName: host,
	})
	defer tlsConn.Close()

	err = tlsConn.HandshakeContext(ctx)
	duration := float64(time.Since(start).Milliseconds())

	if err != nil {
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusUnhealthy,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    "SSL handshake failed: " + err.Error(),
			Error:      err.Error(),
		}
	}

	// Check certificate expiry
	certs := tlsConn.ConnectionState().PeerCertificates
	if len(certs) > 0 {
		cert := certs[0]
		daysUntilExpiry := int(time.Until(cert.NotAfter).Hours() / 24)

		var status CheckStatus
		var message string
		if daysUntilExpiry < 0 {
			status = StatusUnhealthy
			message = fmt.Sprintf("SSL certificate expired %d days ago", -daysUntilExpiry)
		} else if daysUntilExpiry < 30 {
			status = StatusDegraded
			message = fmt.Sprintf("SSL certificate expires in %d days", daysUntilExpiry)
		} else {
			status = StatusHealthy
			message = fmt.Sprintf("SSL certificate valid for %d days", daysUntilExpiry)
		}

		return &CheckResult{
			Name:       check.Name,
			Status:     status,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    message,
			Details: map[string]interface{}{
				"host":              host,
				"port":              port,
				"issuer":            cert.Issuer.String(),
				"subject":           cert.Subject.String(),
				"not_after":         cert.NotAfter,
				"days_until_expiry": daysUntilExpiry,
			},
		}
	}

	return &CheckResult{
		Name:       check.Name,
		Status:     StatusHealthy,
		Timestamp:  time.Now(),
		DurationMs: duration,
		Message:    "SSL handshake successful",
	}
}

func (h *HealthChecker) checkDNS(check *HealthCheck) *CheckResult {
	start := time.Now()
	host := check.Target

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(check.Timeout)*time.Second)
	defer cancel()

	ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
	duration := float64(time.Since(start).Milliseconds())

	if err != nil {
		return &CheckResult{
			Name:       check.Name,
			Status:     StatusUnhealthy,
			Timestamp:  time.Now(),
			DurationMs: duration,
			Message:    "DNS resolution failed: " + err.Error(),
			Error:      err.Error(),
		}
	}

	ipStrs := make([]string, len(ips))
	for i, ip := range ips {
		ipStrs[i] = ip.String()
	}

	return &CheckResult{
		Name:       check.Name,
		Status:     StatusHealthy,
		Timestamp:  time.Now(),
		DurationMs: duration,
		Message:    "DNS resolved " + host + " to " + ipStrs[0],
		Details: map[string]interface{}{
			"host": host,
			"ips":  ipStrs,
		},
	}
}

// GetResults returns all check results
func (h *HealthChecker) GetResults() map[string]*CheckResult {
	return h.results
}

// GetResult returns a single check result
func (h *HealthChecker) GetResult(name string) *CheckResult {
	return h.results[name]
}

func isHTTPS(url string) bool {
	return len(url) >= 8 && url[:8] == "https://"
}

func isHTTP(url string) bool {
	return len(url) >= 7 && url[:7] == "http://"
}