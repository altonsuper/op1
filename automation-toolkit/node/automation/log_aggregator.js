// Log Aggregator - Tail and aggregate logs from multiple sources
const fs = require('fs');
const path = require('path');
const chokidar = require('chokidar');
const readline = require('readline');

class LogAggregator {
  constructor(logPaths, pattern, outputPath) {
    this.logPaths = logPaths;
    this.pattern = pattern ? new RegExp(pattern) : null;
    this.includePatterns = [];
    this.excludePatterns = [];
    this.levels = new Set(['DEBUG', 'INFO', 'WARN', 'WARNING', 'ERROR', 'CRITICAL', 'FATAL']);
    this.outputPath = outputPath;
    this.onEntry = () => {};
    this.running = false;
    this.watchers = new Map();
    this.filePositions = new Map();
  }

  onEntry(fn) {
    this.onEntry = fn;
  }

  addIncludePattern(pattern) {
    this.includePatterns.push(new RegExp(pattern));
  }

  addExcludePattern(pattern) {
    this.excludePatterns.push(new RegExp(pattern));
  }

  setLevels(levels) {
    this.levels = new Set(levels.map(l => l.toUpperCase()));
  }

  start() {
    if (this.running) {
      console.log('Log aggregator already running');
      return Promise.resolve();
    }

    // Create output directory
    if (this.outputPath) {
      const dir = path.dirname(this.outputPath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }
    }

    this.running = true;
    console.log(`Starting log aggregator for ${this.logPaths.length} sources`);

    for (const logPath of this.logPaths) {
      this._tailPath(logPath);
    }

    return Promise.resolve();
  }

  stop() {
    this.running = false;
    for (const [path, watcher] of this.watchers) {
      watcher.close();
    }
    this.watchers.clear();
    console.log('Log aggregator stopped');
  }

  _tailPath(logPath) {
    // Handle glob patterns
    const glob = require('glob');
    glob(logPath, {}, (err, matches) => {
      if (err || matches.length === 0) {
        this._tailFile(logPath);
      } else {
        for (const match of matches) {
          this._tailFile(match);
        }
      }
    });
  }

  _tailFile(filePath) {
    if (!this.running) return;

    // Open file and seek to last position
    let position = this.filePositions.get(filePath) || 0;
    
    const readStream = fs.createReadStream(filePath, { start: position });
    const rl = readline.createInterface({ input: readStream });

    rl.on('line', (line) => {
      if (!this.running) return;
      position += line.length + 1; // +1 for newline
      this.filePositions.set(filePath, position);
      this._processLine(line, filePath);
    });

    rl.on('close', () => {
      if (this.running) {
        // Wait and re-tail
        setTimeout(() => this._tailFile(filePath), 500);
      }
    });

    rl.on('error', (err) => {
      console.error(`Error reading ${filePath}:`, err);
      if (this.running) {
        setTimeout(() => this._tailFile(filePath), 5000);
      }
    });
  }

  _processLine(line, source) {
    if (!this._matchesFilters(line)) return;

    const level = this._extractLevel(line);
    const entry = {
      timestamp: new Date(),
      level,
      message: line,
      source,
      rawLine: line,
    };

    this.onEntry(entry);

    // Write to output file
    if (this.outputPath) {
      this._writeOutput(entry);
    }
  }

  _matchesFilters(line) {
    const level = this._extractLevel(line);
    if (!this.levels.has(level.toUpperCase())) return false;

    if (this.pattern && !this.pattern.test(line)) return false;

    if (this.includePatterns.length > 0) {
      const matched = this.includePatterns.some(p => p.test(line));
      if (!matched) return false;
    }

    if (this.excludePatterns.some(p => p.test(line))) return false;

    return true;
  }

  _extractLevel(line) {
    const patterns = [
      /\b(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\b/i,
      /\[(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\]/i,
      /(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL):/i,
    ];

    for (const pattern of patterns) {
      const match = line.match(pattern);
      if (match) return match[1].toUpperCase();
    }
    return 'INFO';
  }

  _writeOutput(entry) {
    const outputLine = `[${entry.timestamp.toISOString()}] [${entry.level}] [${entry.source}] ${entry.message}\n`;
    fs.appendFileSync(this.outputPath, outputLine);
  }
}

module.exports = LogAggregator;