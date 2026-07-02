// Web Scraper - Async web scraping with rate limiting
package automation

import (
	"context"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

// WebScraper scrapes web pages with rate limiting and concurrency control
type WebScraper struct {
	baseURL      string
	rateLimit    float64 // requests per second
	maxConcurrent int
	timeout      time.Duration
	headers      map[string]string
	client       *http.Client
	semaphore    chan struct{}
	lastRequests []time.Time
	mu           sync.Mutex
}

// NewWebScraper creates a new web scraper
func NewWebScraper(baseURL string, rateLimit float64, maxConcurrent int) *WebScraper {
	return &WebScraper{
		baseURL:       strings.TrimSuffix(baseURL, "/"),
		rateLimit:     rateLimit,
		maxConcurrent: maxConcurrent,
		timeout:       30 * time.Second,
		headers:       make(map[string]string),
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
		semaphore:    make(chan struct{}, maxConcurrent),
		lastRequests: make([]time.Time, 0),
	}
}

// SetHeaders sets custom headers
func (s *WebScraper) SetHeaders(headers map[string]string) {
	s.headers = headers
}

// SetTimeout sets the request timeout
func (s *WebScraper) SetTimeout(timeout time.Duration) {
	s.timeout = timeout
	s.client.Timeout = timeout
}

// Scrape scrapes multiple URLs
func (s *WebScraper) Scrape(urls []string) []ScrapedPage {
	var wg sync.WaitGroup
	results := make([]ScrapedPage, len(urls))

	for i, u := range urls {
		wg.Add(1)
		go func(idx int, targetURL string) {
			defer wg.Done()
			results[idx] = s.scrapeOne(targetURL)
		}(i, u)
	}

	wg.Wait()
	return results
}

// ScrapeOne scrapes a single URL
func (s *WebScraper) ScrapeOne(targetURL string) ScrapedPage {
	return s.scrapeOne(targetURL)
}

func (s *WebScraper) scrapeOne(targetURL string) ScrapedPage {
	// Rate limiting
	s.waitForRateLimit()

	// Concurrency control
	s.semaphore <- struct{}{}
	defer func() { <-s.semaphore }()

	fullURL := targetURL
	if !strings.HasPrefix(targetURL, "http") {
		fullURL = s.baseURL + targetURL
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", fullURL, nil)
	if err != nil {
		return ScrapedPage{
			URL:   fullURL,
			Error: "Request creation failed: " + err.Error(),
		}
	}

	for k, v := range s.headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("User-Agent", "AutomationToolkit/1.0")

	resp, err := s.client.Do(req)
	if err != nil {
		return ScrapedPage{
			URL:   fullURL,
			Error: err.Error(),
		}
	}
	defer resp.Body.Close()

	// Parse HTML
	doc, err := html.Parse(resp.Body)
	if err != nil {
		return ScrapedPage{
			URL:        fullURL,
			StatusCode: resp.StatusCode,
			Error:      "HTML parsing failed: " + err.Error(),
		}
	}

	// Extract metadata
	title := extractTitle(doc)
	description := extractDescription(doc)
	links := extractLinks(doc, fullURL)

	return ScrapedPage{
		URL:         fullURL,
		StatusCode:  resp.StatusCode,
		Title:       title,
		Description: description,
		Links:       links,
	}
}

func (s *WebScraper) waitForRateLimit() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	// Remove requests older than 1 second
	cutoff := now.Add(-time.Second)
	filtered := make([]time.Time, 0)
	for _, t := range s.lastRequests {
		if t.After(cutoff) {
			filtered = append(filtered, t)
		}
	}
	s.lastRequests = filtered

	if float64(len(s.lastRequests)) >= s.rateLimit {
		// Wait until we can make another request
		oldest := s.lastRequests[0]
		waitTime := time.Second - now.Sub(oldest)
		if waitTime > 0 {
			time.Sleep(waitTime)
		}
		// Recalculate after wait
		now = time.Now()
		s.lastRequests = nil
	}

	s.lastRequests = append(s.lastRequests, now)
}

func extractTitle(n *html.Node) string {
	if n.Type == html.ElementNode && n.Data == "title" {
		if n.FirstChild != nil {
			return n.FirstChild.Data
		}
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if title := extractTitle(c); title != "" {
			return title
		}
	}
	return ""
}

func extractDescription(n *html.Node) string {
	if n.Type == html.ElementNode && n.Data == "meta" {
		var name, content string
		for _, attr := range n.Attr {
			if attr.Key == "name" && attr.Val == "description" {
				name = "description"
			}
			if attr.Key == "content" {
				content = attr.Val
			}
		}
		if name == "description" && content != "" {
			return content
		}
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		if desc := extractDescription(c); desc != "" {
			return desc
		}
	}
	return ""
}

func extractLinks(n *html.Node, baseURL string) []string {
	var links []string
	if n.Type == html.ElementNode && n.Data == "a" {
		for _, attr := range n.Attr {
			if attr.Key == "href" {
				href := attr.Val
				// Resolve relative URLs
				if u, err := url.Parse(href); err == nil {
					if base, err := url.Parse(baseURL); err == nil {
						href = base.ResolveReference(u).String()
					}
				}
				links = append(links, href)
			}
		}
	}
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		links = append(links, extractLinks(c, baseURL)...)
	}
	return links
}