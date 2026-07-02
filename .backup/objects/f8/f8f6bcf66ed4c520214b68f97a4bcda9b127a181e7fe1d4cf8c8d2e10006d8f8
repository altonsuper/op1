// Web Scraper - Async web scraping with rate limiting and concurrency control
const axios = require('axios');
const cheerio = require('cheerio');
const { URL } = require('url');

class WebScraper {
  constructor(baseURL, options = {}) {
    this.baseURL = baseURL.replace(/\/$/, '');
    this.rateLimit = options.rateLimit || 10; // requests per second
    this.maxConcurrent = options.maxConcurrent || 5;
    this.timeout = options.timeout || 30000;
    this.headers = options.headers || {};
    this.respectRobots = options.respectRobots !== false;
    
    this.client = axios.create({
      timeout: this.timeout,
      headers: {
        'User-Agent': 'AutomationToolkit/1.0',
        ...this.headers,
      },
    });
    
    this.semaphore = new Semaphore(this.maxConcurrent);
    this.requestTimes = [];
    this.robotsCache = new Map();
  }

  setHeaders(headers) {
    this.headers = headers;
    this.client.defaults.headers = { ...this.client.defaults.headers, ...headers };
  }

  async scrape(urls) {
    const promises = urls.map(url => this._scrapeOne(url));
    return Promise.all(promises);
  }

  async scrapeOne(url) {
    return this._scrapeOne(url);
  }

  async _scrapeOne(targetURL) {
    // Rate limiting
    await this._waitForRateLimit();
    
    // Concurrency control
    await this.semaphore.acquire();
    
    try {
      const fullURL = targetURL.startsWith('http') ? targetURL : new URL(targetURL, this.baseURL).href;
      
      // Check robots.txt
      if (this.respectRobots && !(await this._checkRobots(fullURL))) {
        return {
          url: fullURL,
          statusCode: 403,
          html: '',
          title: '',
          description: '',
          links: [],
          error: 'Blocked by robots.txt',
        };
      }
      
      const response = await this.client.get(fullURL);
      const html = response.data;
      const $ = cheerio.load(html);
      
      // Extract metadata
      const title = $('title').text() || '';
      const description = $('meta[name="description"]').attr('content') || '';
      
      const links = [];
      $('a[href]').each((i, el) => {
        const href = $(el).attr('href');
        if (href) {
          try {
            links.push(new URL(href, fullURL).href);
          } catch (e) {
            links.push(href);
          }
        }
      });
      
      return {
        url: fullURL,
        statusCode: response.status,
        html,
        title,
        description,
        links,
        error: null,
      };
    } catch (error) {
      const errorMsg = error.response 
        ? `HTTP ${error.response.status}` 
        : error.code === 'ECONNABORTED' 
          ? `Timeout after ${this.timeout}ms` 
          : error.message;
      
      return {
        url: targetURL,
        statusCode: error.response?.status || 0,
        html: '',
        title: '',
        description: '',
        links: [],
        error: errorMsg,
      };
    } finally {
      this.semaphore.release();
    }
  }

  async _waitForRateLimit() {
    const now = Date.now();
    // Remove requests older than 1 second
    this.requestTimes = this.requestTimes.filter(t => now - t < 1000);
    
    if (this.requestTimes.length >= this.rateLimit) {
      const oldest = this.requestTimes[0];
      const waitTime = 1000 - (now - oldest);
      if (waitTime > 0) {
        await new Promise(resolve => setTimeout(resolve, waitTime));
      }
      // Recalculate after wait
      this.requestTimes = [];
    }
    
    this.requestTimes.push(Date.now());
  }

  async _checkRobots(url) {
    const parsed = new URL(url);
    const base = `${parsed.protocol}//${parsed.host}`;
    
    if (this.robotsCache.has(base)) {
      return this.robotsCache.get(base);
    }
    
    try {
      const response = await this.client.get(`${base}/robots.txt`);
      const allowed = !response.data.includes('Disallow: /');
      this.robotsCache.set(base, allowed);
      return allowed;
    } catch (e) {
      this.robotsCache.set(base, true);
      return true;
    }
  }
}

// Simple semaphore implementation
class Semaphore {
  constructor(permits) {
    this.permits = permits;
    this.waiting = [];
  }

  acquire() {
    return new Promise((resolve) => {
      if (this.permits > 0) {
        this.permits--;
        resolve();
      } else {
        this.waiting.push(resolve);
      }
    });
  }

  release() {
    this.permits++;
    if (this.waiting.length > 0) {
      this.permits--;
      const resolve = this.waiting.shift();
      resolve();
    }
  }
}

module.exports = WebScraper;