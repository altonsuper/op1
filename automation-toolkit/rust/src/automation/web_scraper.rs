// Web Scraper - Async web scraping with rate limiting and concurrency control
use crate::types::*;
use reqwest::Client;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, RwLock};
use url::Url;

pub struct WebScraper {
    base_url: String,
    rate_limit: f64,
    max_concurrent: usize,
    timeout: u64,
    headers: HashMap<String, String>,
    client: Client,
    semaphore: Arc<Semaphore>,
    request_times: Arc<RwLock<Vec<Instant>>>,
    robots_cache: Arc<RwLock<std::collections::HashMap<String, bool>>>,
}

impl WebScraper {
    pub fn new(base_url: String, rate_limit: f64, max_concurrent: usize) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            rate_limit,
            max_concurrent,
            timeout: 30,
            headers: HashMap::new(),
            client: Client::new(),
            semaphore: Arc::new(Semaphore::new(max_concurrent)),
            request_times: Arc::new(RwLock::new(Vec::new())),
            robots_cache: Arc::new(RwLock::new(std::collections::HashMap::new())),
        }
    }

    pub fn set_headers(&mut self, headers: HashMap<String, String>) {
        self.headers = headers;
    }

    pub async fn scrape(&self, urls: Vec<String>) -> Vec<ScrapedPage> {
        let mut handles = Vec::new();
        for url in urls {
            let scraper = self.clone();
            handles.push(tokio::spawn(async move {
                scraper.scrape_one(url).await
            }));
        }

        let mut results = Vec::new();
        for handle in handles {
            results.push(handle.await.unwrap_or_else(|e| ScrapedPage {
                url: "".to_string(),
                status_code: 0,
                html: "".to_string(),
                title: "".to_string(),
                description: "".to_string(),
                links: Vec::new(),
                error: Some(e.to_string()),
            }));
        }
        results
    }

    pub async fn scrape_one(&self, target_url: String) -> ScrapedPage {
        self.wait_for_rate_limit().await;
        let _permit = self.semaphore.acquire().await.unwrap();

        let full_url = if target_url.starts_with("http") {
            target_url
        } else {
            format!("{}{}", self.base_url, target_url)
        };

        // Check robots.txt (simplified)
        if !self.check_robots(&full_url).await {
            return ScrapedPage {
                url: full_url,
                status_code: 403,
                html: "".to_string(),
                title: "".to_string(),
                description: "".to_string(),
                links: Vec::new(),
                error: Some("Blocked by robots.txt".to_string()),
            };
        }

        let mut req = self.client.get(&full_url).timeout(Duration::from_secs(self.timeout));
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        req = req.header("User-Agent", "AutomationToolkit/1.0");

        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let html = resp.text().await.unwrap_or_default();
                
                // Parse with regex (simplified)
                let title = Self::extract_title(&html);
                let description = Self::extract_description(&html);
                let links = Self::extract_links(&html, &full_url);

                ScrapedPage {
                    url: full_url,
                    status_code: status,
                    html,
                    title,
                    description,
                    links,
                    error: None,
                }
            }
            Err(e) => {
                let error_msg = if e.is_timeout() {
                    format!("Timeout after {}s", self.timeout)
                } else {
                    e.to_string()
                };
                ScrapedPage {
                    url: full_url,
                    status_code: 0,
                    html: "".to_string(),
                    title: "".to_string(),
                    description: "".to_string(),
                    links: Vec::new(),
                    error: Some(error_msg),
                }
            }
        }
    }

    async fn wait_for_rate_limit(&self) {
        let now = Instant::now();
        let mut times = self.request_times.write().await;
        times.retain(|t| now.duration_since(*t) < Duration::from_secs(1));
        
        if times.len() as f64 >= self.rate_limit {
            let oldest = times[0];
            let wait_time = Duration::from_secs(1) - now.duration_since(oldest);
            if wait_time > Duration::ZERO {
                tokio::time::sleep(wait_time).await;
            }
            times.clear();
        }
        times.push(now);
    }

    async fn check_robots(&self, url: &str) -> bool {
        let parsed = Url::parse(url).ok();
        let base = parsed.as_ref().map(|u| format!("{}://{}", u.scheme(), u.host_str().unwrap_or(""))).unwrap_or_default();
        
        if let Some(&allowed) = self.robots_cache.read().await.get(&base) {
            return allowed;
        }

        // Simplified robots check
        let robots_url = format!("{}/robots.txt", base);
        let allowed = self.client.get(&robots_url).send().await
            .map(|r| !r.text().await.unwrap_or_default().contains("Disallow: /"))
            .unwrap_or(true);
        
        self.robots_cache.write().await.insert(base, allowed);
        allowed
    }

    fn extract_title(html: &str) -> String {
        if let Some(start) = html.find("<title>") {
            if let Some(end) = html[start+7..].find("</title>") {
                return html[start+7..start+7+end].to_string();
            }
        }
        String::new()
    }

    fn extract_description(html: &str) -> String {
        if let Some(start) = html.find("name=\"description\"") {
            if let Some(content_start) = html[start..].find("content=\"") {
                let content_start = start + content_start + 9;
                if let Some(end) = html[content_start..].find("\"") {
                    return html[content_start..content_start+end].to_string();
                }
            }
        }
        String::new()
    }

    fn extract_links(html: &str, base_url: &str) -> Vec<String> {
        let mut links = Vec::new();
        let base = Url::parse(base_url).ok();
        
        let mut pos = 0;
        while let Some(start) = html[pos..].find("<a ") {
            pos += start;
            if let Some(href_start) = html[pos..].find("href=\"") {
                let href_start = pos + href_start + 6;
                if let Some(end) = html[href_start..].find("\"") {
                    let href = &html[href_start..href_start+end];
                    if let Some(base) = &base {
                        if let Ok(url) = base.join(href) {
                            links.push(url.to_string());
                        } else {
                            links.push(href.to_string());
                        }
                    } else {
                        links.push(href.to_string());
                    }
                }
            }
            pos += 2;
        }
        links
    }
}

impl Clone for WebScraper {
    fn clone(&self) -> Self {
        Self {
            base_url: self.base_url.clone(),
            rate_limit: self.rate_limit,
            max_concurrent: self.max_concurrent,
            timeout: self.timeout,
            headers: self.headers.clone(),
            client: self.client.clone(),
            semaphore: self.semaphore.clone(),
            request_times: self.request_times.clone(),
            robots_cache: self.robots_cache.clone(),
        }
    }
}