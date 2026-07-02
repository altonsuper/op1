// File Watcher - Watch for file changes with callbacks
const chokidar = require('chokidar');
const path = require('path');

class FileWatcher {
  constructor(watchPath, onChange) {
    this.watchPath = watchPath;
    this.onChange = onChange;
    this.onCreate = () => {};
    this.onDelete = () => {};
    this.recursive = true;
    this.patterns = ['**/*'];
    this.watcher = null;
    this.running = false;
  }

  onCreate(fn) {
    this.onCreate = fn;
  }

  onDelete(fn) {
    this.onDelete = fn;
  }

  setRecursive(recursive) {
    this.recursive = recursive;
  }

  setPatterns(patterns) {
    this.patterns = patterns;
  }

  start() {
    if (this.running) {
      console.log('File watcher already running');
      return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
      this.watcher = chokidar.watch(this.patterns, {
        cwd: this.watchPath,
        ignoreInitial: true,
        persistent: true,
        depth: this.recursive ? undefined : 0,
      });

      this.watcher
        .on('ready', () => {
          this.running = true;
          console.log(`Started watching ${this.watchPath}`);
          resolve();
        })
        .on('change', (filePath) => {
          const fullPath = path.join(this.watchPath, filePath);
          this.onChange(fullPath);
        })
        .on('add', (filePath) => {
          const fullPath = path.join(this.watchPath, filePath);
          this.onCreate(fullPath);
        })
        .on('unlink', (filePath) => {
          const fullPath = path.join(this.watchPath, filePath);
          this.onDelete(fullPath);
        })
        .on('error', (err) => {
          console.error('Watcher error:', err);
          reject(err);
        });
    });
  }

  stop() {
    if (this.watcher && this.running) {
      this.watcher.close();
      this.running = false;
      console.log(`Stopped watching ${this.watchPath}`);
    }
  }
}

module.exports = FileWatcher;