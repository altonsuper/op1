"""
File System Watcher - Watch for file changes with callbacks.
"""

import asyncio
from pathlib import Path
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from typing import Callable, Optional
import logging

logger = logging.getLogger(__name__)


class FileWatcher:
    """Watch a directory for file changes and execute callbacks."""
    
    def __init__(
        self,
        watch_path: str,
        on_change: Callable[[Path], None],
        on_create: Optional[Callable[[Path], None]] = None,
        on_delete: Optional[Callable[[Path], None]] = None,
        recursive: bool = True,
        patterns: Optional[list] = None,
        ignore_patterns: Optional[list] = None,
    ):
        self.watch_path = Path(watch_path).resolve()
        self.on_change = on_change
        self.on_create = on_create or (lambda p: None)
        self.on_delete = on_delete or (lambda p: None)
        self.recursive = recursive
        self.patterns = patterns or ["*"]
        self.ignore_patterns = ignore_patterns or []
        
        self._observer: Optional[Observer] = None
        self._running = False
    
    class _EventHandler(FileSystemEventHandler):
        def __init__(self, watcher: 'FileWatcher'):
            self.watcher = watcher
            super().__init__()
        
        def on_modified(self, event):
            if not event.is_directory:
                path = Path(event.src_path)
                if self._matches_patterns(path):
                    self.watcher.on_change(path)
        
        def on_created(self, event):
            if not event.is_directory:
                path = Path(event.src_path)
                if self._matches_patterns(path):
                    self.watcher.on_create(path)
        
        def on_deleted(self, event):
            if not event.is_directory:
                path = Path(event.src_path)
                if self._matches_patterns(path):
                    self.watcher.on_delete(path)
        
        def _matches_patterns(self, path: Path) -> bool:
            name = path.name
            for pattern in self.watcher.ignore_patterns:
                if path.match(pattern):
                    return False
            for pattern in self.watcher.patterns:
                if path.match(pattern):
                    return True
            return False
    
    async def start(self):
        """Start watching the directory."""
        if self._running:
            logger.warning("File watcher already running")
            return
        
        self.watch_path.mkdir(parents=True, exist_ok=True)
        
        self._observer = Observer()
        handler = self._EventHandler(self)
        self._observer.schedule(handler, str(self.watch_path), recursive=self.recursive)
        self._observer.start()
        self._running = True
        logger.info(f"Started watching {self.watch_path}")
        
        try:
            while self._running:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            await self.stop()
    
    async def stop(self):
        """Stop watching."""
        if self._observer and self._running:
            self._observer.stop()
            self._observer.join()
            self._running = False
            logger.info(f"Stopped watching {self.watch_path}")


# Example usage
async def demo():
    watcher = FileWatcher(
        watch_path="./watch_dir",
        on_change=lambda p: print(f"Modified: {p}"),
        on_create=lambda p: print(f"Created: {p}"),
        on_delete=lambda p: print(f"Deleted: {p}"),
    )
    
    # Run for 30 seconds
    try:
        await asyncio.wait_for(watcher.start(), timeout=30)
    except asyncio.TimeoutError:
        await watcher.stop()


if __name__ == "__main__":
    asyncio.run(demo())