// API Poller - Poll HTTP endpoints with exponential backoff and retries
const axios = require('axios');

class APIPoller {
  constructor(url, options = {}) {
    this.url = url;
    this.interval = options.interval || 60000; // milliseconds
    this.maxRetries = options.maxRetries || 3;
    this.backoffFactor = options.backoffFactor || 2.0;
    this.timeout = options.timeout || 30000;
    this.expectedStatus = options.expectedStatus || 200;
    this.headers = options.headers || {};
    this.onSuccess = options.onSuccess || (() => {});
    this.onFailure = options.onFailure || (() => {});
    this.onChange = options.onChange || (() => {});
    
    this.client = axios.create({
      timeout: this.timeout,
      headers: this.headers,
    });
    
    this.running = false;
    this.timer = null;
    this.lastData = null;
  }

  onSuccess(fn) {
    this.onSuccess = fn;
  }

  onFailure(fn) {
    this.onFailure = fn;
  }

  onChange(fn) {
    this.onChange = fn;
  }

  setHeaders(headers) {
    this.headers = headers;
    this.client.defaults.headers = headers;
  }

  start() {
    if (this.running) {
      console.log('Poller already running');
      return;
    }

    this.running = true;
    console.log(`Starting poller for ${this.url} (interval: ${this.interval}ms)`);
    
    this.pollLoop();
  }

  stop() {
    this.running = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    console.log('Poller stopped');
  }

  async pollLoop() {
    while (this.running) {
      await this.pollWithRetry();
      if (this.running) {
        this.timer = new Promise(resolve => setTimeout(resolve, this.interval));
        await this.timer;
      }
    }
  }

  async pollWithRetry() {
    for (let attempt = 1; attempt <= this.maxRetries; attempt++) {
      const result = await this.pollOnce(attempt);
      if (result.success) {
        return result;
      }

      if (attempt < this.maxRetries) {
        const delay = Math.pow(this.backoffFactor, attempt) * 1000;
        console.log(`Poll failed (attempt ${attempt}/${this.maxRetries}): ${result.error}. Retrying in ${delay}ms...`);
        await new Promise(resolve => setTimeout(resolve, delay));
      }
    }
  }

  async pollOnce(attempt) {
    try {
      const response = await this.client.get(this.url);
      const success = response.status === this.expectedStatus;

      const result = {
        success,
        status: response.status,
        data: success ? response.data : null,
        error: success ? null : `HTTP ${response.status}`,
      };

      if (success) {
        this.onSuccess(response.data);
        if (this.onChange && this.lastData !== null && JSON.stringify(this.lastData) !== JSON.stringify(response.data)) {
          this.onChange(this.lastData, response.data);
        }
        this.lastData = response.data;
      } else {
        this.onFailure(new Error(result.error));
      }

      return result;
    } catch (error) {
      const errorMsg = error.response 
        ? `HTTP ${error.response.status}` 
        : error.code === 'ECONNABORTED' 
          ? `Timeout after ${this.timeout}ms` 
          : error.message;

      return {
        success: false,
        status: error.response?.status,
        data: null,
        error: errorMsg,
      };
    }
  }

  async pollOnceManual() {
    return this.pollWithRetry();
  }
}

module.exports = APIPoller;