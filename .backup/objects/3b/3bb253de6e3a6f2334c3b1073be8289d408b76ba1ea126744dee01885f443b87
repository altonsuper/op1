// Health Checker - Service health monitoring with multiple check types
const http = require('http');
const https = require('https');
const net = require('net');
const tls = require('tls');
const dns = require('dns').promises;

const CHECK_TYPES = {
  HTTP: 'http',
  HTTPS: 'https',
  TCP: 'tcp',
  SSL: 'ssl',
  DNS: 'dns',
};

const CHECK_STATUS = {
  HEALTHY: 'healthy',
  UNHEALTHY: 'unhealthy',
  DEGRADED: 'degraded',
  UNKNOWN: 'unknown',
};

class HealthChecker {
  constructor() {
    this.checks = new Map();
    this.results = new Map();
    this.onChange = null;
    this.onFailure = null;
    this.onRecovery = null;
    this.running = false;
    this.timers = new Map();
  }

  addCheck(check) {
    check.enabled = true;
    this.checks.set(check.name, check);
    console.log(`Added health check: ${check.name} (${check.type})`);
  }

  removeCheck(name) {
    this.checks.delete(name);
    this.results.delete(name);
    if (this.timers.has(name)) {
      clearInterval(this.timers.get(name));
      this.timers.delete(name);
    }
  }

  onChange(fn) {
    this.onChange = fn;
  }

  onFailure(fn) {
    this.onFailure = fn;
  }

  onRecovery(fn) {
    this.onRecovery = fn;
  }

  start() {
    if (this.running) {
      console.log('Health checker already running');
      return;
    }
    this.running = true;
    console.log('Health checker started');

    for (const [name, check] of this.checks) {
      this._startCheckLoop(name, check);
    }
  }

  stop() {
    this.running = false;
    for (const [name, timer] of this.timers) {
      clearInterval(timer);
    }
    this.timers.clear();
    console.log('Health checker stopped');
  }

  _startCheckLoop(name, check) {
    // Run immediately
    this._executeCheck(name, check);

    // Then schedule interval
    const timer = setInterval(() => {
      if (this.running && check.enabled) {
        this._executeCheck(name, check);
      }
    }, check.interval * 1000);

    this.timers.set(name, timer);
  }

  async _executeCheck(name, check) {
    let result;

    switch (check.type) {
      case CHECK_TYPES.HTTP:
      case CHECK_TYPES.HTTPS:
        result = await this._checkHTTP(check);
        break;
      case CHECK_TYPES.TCP:
        result = await this._checkTCP(check);
        break;
      case CHECK_TYPES.SSL:
        result = await this._checkSSL(check);
        break;
      case CHECK_TYPES.DNS:
        result = await this._checkDNS(check);
        break;
      default:
        result = {
          name,
          status: CHECK_STATUS.UNKNOWN,
          timestamp: new Date(),
          durationMs: 0,
          message: `Unknown check type: ${check.type}`,
        };
    }

    // Handle status change
    const previous = this.results.get(name);
    if (previous && previous.status !== result.status) {
      if (this.onChange) {
        this.onChange(name, previous.status, result.status);
      }
      if (result.status === CHECK_STATUS.HEALTHY && previous.status !== CHECK_STATUS.HEALTHY) {
        if (this.onRecovery) this.onRecovery(result);
      } else if (result.status !== CHECK_STATUS.HEALTHY && previous.status === CHECK_STATUS.HEALTHY) {
        if (this.onFailure) this.onFailure(result);
      }
    }

    this.results.set(name, result);
  }

  _checkHTTP(check) {
    return new Promise((resolve) => {
      const start = Date.now();
      const isHttps = check.type === CHECK_TYPES.HTTPS;
      const client = isHttps ? https : http;
      
      const url = new URL(check.target);
      const options = {
        hostname: url.hostname,
        port: url.port || (isHttps ? 443 : 80),
        path: url.pathname + url.search,
        method: 'GET',
        timeout: check.timeout * 1000,
        headers: check.headers || {},
      };

      const req = client.request(options, (res) => {
        let data = '';
        res.on('data', chunk => data += chunk);
        res.on('end', () => {
          const duration = Date.now() - start;
          
          if (res.statusCode === check.expectedStatus) {
            let degraded = false;
            if (check.expectedContent && !data.includes(check.expectedContent)) {
              degraded = true;
            }
            
            resolve({
              name: check.name,
              status: degraded ? CHECK_STATUS.DEGRADED : CHECK_STATUS.HEALTHY,
              timestamp: new Date(),
              durationMs: duration,
              message: degraded 
                ? `Status OK but expected content not found` 
                : `HTTP ${res.statusCode} OK`,
              details: { status: res.statusCode, contentLength: data.length },
            });
          } else {
            resolve({
              name: check.name,
              status: CHECK_STATUS.UNHEALTHY,
              timestamp: new Date(),
              durationMs: duration,
              message: `HTTP ${res.statusCode} (expected ${check.expectedStatus})`,
              details: { status: res.statusCode },
              error: `Unexpected status: ${res.statusCode}`,
            });
          }
        });
      });

      req.on('error', (err) => {
        const duration = Date.now() - start;
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `Request failed: ${err.message}`,
          error: err.message,
        });
      });

      req.on('timeout', () => {
        req.destroy();
        const duration = Date.now() - start;
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `Request timeout after ${check.timeout}s`,
          error: `Timeout after ${check.timeout}s`,
        });
      });

      req.end();
    });
  }

  _checkTCP(check) {
    return new Promise((resolve) => {
      const start = Date.now();
      const host = check.target;
      const port = check.port || 80;

      const socket = net.createConnection({ host, port, timeout: check.timeout * 1000 }, () => {
        const duration = Date.now() - start;
        socket.destroy();
        resolve({
          name: check.name,
          status: CHECK_STATUS.HEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `TCP connection to ${host}:${port} successful`,
          details: { host, port },
        });
      });

      socket.on('error', (err) => {
        const duration = Date.now() - start;
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `TCP connection failed: ${err.message}`,
          error: err.message,
        });
      });

      socket.on('timeout', () => {
        const duration = Date.now() - start;
        socket.destroy();
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `TCP connection timeout after ${check.timeout}s`,
          error: `Timeout after ${check.timeout}s`,
        });
      });
    });
  }

  _checkSSL(check) {
    return new Promise((resolve) => {
      const start = Date.now();
      const host = check.target;
      const port = check.port || 443;

      const socket = net.createConnection({ host, port, timeout: check.timeout * 1000 }, () => {
        const tlsSocket = tls.connect({
          socket,
          servername: host,
          rejectUnauthorized: true,
        }, () => {
          const duration = Date.now() - start;
          const cert = tlsSocket.getPeerCertificate();
          tlsSocket.destroy();

          if (!cert || Object.keys(cert).length === 0) {
            resolve({
              name: check.name,
              status: CHECK_STATUS.UNHEALTHY,
              timestamp: new Date(),
              durationMs: duration,
              message: 'No certificate presented',
              error: 'No certificate',
            });
            return;
          }

          const notAfter = new Date(cert.valid_to);
          const daysUntilExpiry = Math.floor((notAfter - Date.now()) / (1000 * 60 * 60 * 24));

          let status, message;
          if (daysUntilExpiry < 0) {
            status = CHECK_STATUS.UNHEALTHY;
            message = `SSL certificate expired ${-daysUntilExpiry} days ago`;
          } else if (daysUntilExpiry < 30) {
            status = CHECK_STATUS.DEGRADED;
            message = `SSL certificate expires in ${daysUntilExpiry} days`;
          } else {
            status = CHECK_STATUS.HEALTHY;
            message = `SSL certificate valid for ${daysUntilExpiry} days`;
          }

          resolve({
            name: check.name,
            status,
            timestamp: new Date(),
            durationMs: duration,
            message,
            details: {
              host,
              port,
              issuer: cert.issuer,
              subject: cert.subject,
              validTo: cert.valid_to,
              daysUntilExpiry,
            },
          });
        });

        tlsSocket.on('error', (err) => {
          const duration = Date.now() - start;
          tlsSocket.destroy();
          resolve({
            name: check.name,
            status: CHECK_STATUS.UNHEALTHY,
            timestamp: new Date(),
            durationMs: duration,
            message: `SSL handshake failed: ${err.message}`,
            error: err.message,
          });
        });
      });

      socket.on('error', (err) => {
        const duration = Date.now() - start;
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `TCP connection failed: ${err.message}`,
          error: err.message,
        });
      });

      socket.on('timeout', () => {
        const duration = Date.now() - start;
        socket.destroy();
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `TCP connection timeout after ${check.timeout}s`,
          error: `Timeout after ${check.timeout}s`,
        });
      });
    });
  }

  _checkDNS(check) {
    return new Promise(async (resolve) => {
      const start = Date.now();
      try {
        const addresses = await dns.resolve4(check.target);
        const duration = Date.now() - start;
        resolve({
          name: check.name,
          status: CHECK_STATUS.HEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `DNS resolved ${check.target} to ${addresses[0]}`,
          details: { host: check.target, ips: addresses },
        });
      } catch (err) {
        const duration = Date.now() - start;
        resolve({
          name: check.name,
          status: CHECK_STATUS.UNHEALTHY,
          timestamp: new Date(),
          durationMs: duration,
          message: `DNS resolution failed: ${err.message}`,
          error: err.message,
        });
      }
    });
  }

  getResults() {
    return Object.fromEntries(this.results);
  }

  getResult(name) {
    return this.results.get(name);
  }
}

module.exports = HealthChecker;