// Log Aggregator - Tail and aggregate logs from multiple sources
use crate::types::*;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader};

pub struct LogAggregator {
    log_paths: Vec<String>,
    pattern: Option<regex::Regex>,
    include_patterns: Vec<regex::Regex>,
    exclude_patterns: Vec<regex::Regex>,
    levels: HashSet<String>,
    output_path: Option<PathBuf>,
    on_entry: Option<Arc<dyn Fn(LogEntry) + Send + Sync>>,
    running: Arc<RwLock<bool>>,
    file_positions: Arc<RwLock<std::collections::HashMap<String, u64>>>,
}

impl LogAggregator {
    pub fn new(log_paths: Vec<String>, pattern: Option<String>, output_path: Option<String>) -> Self {
        let levels = ["DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL", "FATAL"]
            .iter().map(|s| s.to_string()).collect();

        let pattern = pattern.and_then(|p| regex::Regex::new(&p).ok());

        Self {
            log_paths,
            pattern,
            include_patterns: Vec::new(),
            exclude_patterns: Vec::new(),
            levels,
            output_path: output_path.map(PathBuf::from),
            on_entry: None,
            running: Arc::new(RwLock::new(false)),
            file_positions: Arc::new(RwLock::new(std::collections::HashMap::new())),
        }
    }

    pub fn on_entry<F>(&mut self, f: F)
    where
        F: Fn(LogEntry) + Send + Sync + 'static,
    {
        self.on_entry = Some(Arc::new(f));
    }

    pub fn add_include_pattern(&mut self, pattern: String) {
        if let Ok(re) = regex::Regex::new(&pattern) {
            self.include_patterns.push(re);
        }
    }

    pub fn add_exclude_pattern(&mut self, pattern: String) {
        if let Ok(re) = regex::Regex::new(&pattern) {
            self.exclude_patterns.push(re);
        }
    }

    pub fn set_levels(&mut self, levels: Vec<String>) {
        self.levels = levels.into_iter().map(|l| l.to_uppercase()).collect();
    }

    pub async fn start(&self) {
        let mut running = self.running.write().await;
        if *running { return; }
        *running = true;
        println!("Log aggregator started");

        for path in &self.log_paths {
            let path = path.clone();
            let aggregator = self.clone();
            tokio::spawn(async move {
                aggregator.tail_file(path).await;
            });
        }
    }

    pub async fn stop(&self) {
        let mut running = self.running.write().await;
        *running = false;
        println!("Log aggregator stopped");
    }

    async fn tail_file(&self, path: String) {
        loop {
            if !*self.running.read().await { break; }

            let file = match File::open(&path).await {
                Ok(f) => f,
                Err(_) => {
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                    continue;
                }
            };

            let position = {
                let positions = self.file_positions.read().await;
                positions.get(&path).copied().unwrap_or(0)
            };

            let mut reader = BufReader::new(file);
            if position > 0 {
                let _ = reader.seek(std::io::SeekFrom::Start(position)).await;
            }

            let mut line = String::new();
            while *self.running.read().await {
                line.clear();
                let bytes_read = match reader.read_line(&mut line).await {
                    Ok(n) if n > 0 => n,
                    Ok(_) => {
                        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                        continue;
                    }
                    Err(_) => break,
                };

                {
                    let mut positions = self.file_positions.write().await;
                    *positions.entry(path.clone()).or_insert(0) += bytes_read as u64;
                }

                self.process_line(line.trim_end(), &path);
            }
        }
    }

    fn process_line(&self, line: &str, source: &str) {
        if !self.matches_filters(line) { return; }

        let level = self.extract_level(line);
        let entry = LogEntry {
            timestamp: std::time::SystemTime::now(),
            level,
            message: line.to_string(),
            source: source.to_string(),
            raw_line: line.to_string(),
        };

        if let Some(cb) = &self.on_entry {
            cb(entry.clone());
        }

        if let Some(output_path) = &self.output_path {
            self.write_output(output_path, &entry);
        }
    }

    fn matches_filters(&self, line: &str) -> bool {
        let level = self.extract_level(line);
        if !self.levels.contains(&level.to_uppercase()) { return false; }

        if let Some(pattern) = &self.pattern {
            if !pattern.is_match(line) { return false; }
        }

        if !self.include_patterns.is_empty() {
            if !self.include_patterns.iter().any(|p| p.is_match(line)) { return false; }
        }

        if self.exclude_patterns.iter().any(|p| p.is_match(line)) { return false; }

        true
    }

    fn extract_level(&self, line: &str) -> String {
        let patterns = [
            regex::Regex::new(r"\b(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\b").unwrap(),
            regex::Regex::new(r"\[(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\]").unwrap(),
            regex::Regex::new(r"(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL):").unwrap(),
        ];

        for pattern in &patterns {
            if let Some(captures) = pattern.captures(line) {
                if let Some(m) = captures.get(1) {
                    return m.as_str().to_uppercase();
                }
            }
        }
        "INFO".to_string()
    }

    fn write_output(&self, output_path: &PathBuf, entry: &LogEntry) {
        let output_line = format!(
            "[{}] [{}] [{}] {}\n",
            entry.timestamp.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs(),
            entry.level,
            entry.source,
            entry.message
        );
        
        // In a real implementation, you'd use async file writing
        // For now, just print
        println!("{}", output_line.trim());
    }
}

impl Clone for LogAggregator {
    fn clone(&self) -> Self {
        Self {
            log_paths: self.log_paths.clone(),
            pattern: self.pattern.clone(),
            include_patterns: self.include_patterns.clone(),
            exclude_patterns: self.exclude_patterns.clone(),
            levels: self.levels.clone(),
            output_path: self.output_path.clone(),
            on_entry: self.on_entry.clone(),
            running: self.running.clone(),
            file_positions: self.file_positions.clone(),
        }
    }
}