// File Watcher - Watch for file changes with callbacks
use crate::types::*;
use notify::{Config, Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use tokio::sync::broadcast;

pub struct FileWatcher {
    watch_path: PathBuf,
    on_change: Box<dyn Fn(PathBuf) + Send + Sync>,
    on_create: Box<dyn Fn(PathBuf) + Send + Sync>,
    on_delete: Box<dyn Fn(PathBuf) + Send + Sync>,
    recursive: bool,
    watcher: Option<RecommendedWatcher>,
    running: bool,
}

impl FileWatcher {
    pub fn new<F>(watch_path: impl Into<PathBuf>, on_change: F) -> Self
    where
        F: Fn(PathBuf) + Send + Sync + 'static,
    {
        Self {
            watch_path: watch_path.into(),
            on_change: Box::new(on_change),
            on_create: Box::new(|_| {}),
            on_delete: Box::new(|_| {}),
            recursive: true,
            watcher: None,
            running: false,
        }
    }

    pub fn on_create<F>(mut self, f: F) -> Self
    where
        F: Fn(PathBuf) + Send + Sync + 'static,
    {
        self.on_create = Box::new(f);
        self
    }

    pub fn on_delete<F>(mut self, f: F) -> Self
    where
        F: Fn(PathBuf) + Send + Sync + 'static,
    {
        self.on_delete = Box::new(f);
        self
    }

    pub fn set_recursive(mut self, recursive: bool) -> Self {
        self.recursive = recursive;
        self
    }

    pub async fn start(&mut self) -> anyhow::Result<()> {
        if self.running {
            println!("File watcher already running");
            return Ok(());
        }

        let (tx, rx) = mpsc::channel();
        let watch_path = self.watch_path.clone();
        let on_change = self.on_change.clone();
        let on_create = self.on_create.clone();
        let on_delete = self.on_delete.clone();

        let mut watcher = RecommendedWatcher::new(
            move |res: Result<Event, notify::Error>| {
                if let Ok(event) = res {
                    tx.send(event).ok();
                }
            },
            Config::default(),
        )?;

        watcher.watch(&watch_path, RecursiveMode::Recursive)?;

        self.watcher = Some(watcher);
        self.running = true;
        println!("Started watching {}", self.watch_path.display());

        tokio::spawn(async move {
            while let Ok(event) = rx.recv() {
                Self::handle_event(event, &on_change, &on_create, &on_delete);
            }
        });

        Ok(())
    }

    pub fn stop(&mut self) {
        if self.watcher.take().is_some() {
            self.running = false;
            println!("Stopped watching {}", self.watch_path.display());
        }
    }

    fn handle_event(
        event: Event,
        on_change: &Box<dyn Fn(PathBuf) + Send + Sync>,
        on_create: &Box<dyn Fn(PathBuf) + Send + Sync>,
        on_delete: &Box<dyn Fn(PathBuf) + Send + Sync>,
    ) {
        for path in event.paths {
            match event.kind {
                EventKind::Modify(_) => on_change(path),
                EventKind::Create(_) => {
                    on_change(path.clone());
                    on_create(path);
                }
                EventKind::Remove(_) => on_delete(path),
                _ => {}
            }
        }
    }
}