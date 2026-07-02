"""
Log Aggregator - Tail and aggregate logs from multiple sources with filtering.
"""

import asyncio
import re
from pathlib import Path
from typing import Callable, Optional, List, Set
from dataclasses import dataclass
from datetime import datetime
import aiofiles
import logging

logger = logging.getLogger(__name__)


@dataclass
class LogEntry:
    """A single log entry."""
    timestamp: datetime
    level: str
    message: str
    source: str
    raw_line: str


class LogAggregator:
    """Tail multiple log files, filter by pattern, and aggregate output."""
    
    def __init__(
        self,
        log_paths: List[str],
        pattern: Optional[str] = None,
        output_path: Optional[str] = None,
        include_patterns: Optional[List[str]] = None,
        exclude_patterns: Optional[List[str]] = None,
        levels: Optional[Set[str]] = None,
        on_entry: Optional[Callable[[LogEntry], None]] = None,
        max_buffer_size: int = 1000,
    ):
        self.log_paths = [Path(p) for p in log_paths]
        self.pattern = re.compile(pattern) if pattern else None
        self.output_path = Path(output_path) if output_path else None
        self.include_patterns = [re.compile(p) for p in (include_patterns or [])]
        self.exclude_patterns = [re.compile(p) for p in (exclude_patterns or [])]
        self.levels = levels or {"DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL"}
        self.on_entry = on_entry or (lambda entry: None)
        self.max_buffer_size = max_buffer_size
        
        self._running = False
        self._tasks: List[asyncio.Task] = []
        self._buffer: List[LogEntry] = []
        self._file_positions: dict = {}
    
    def _matches_filters(self, line: str, level: str) -> bool:
        """Check if log line matches all filters."""
        if level.upper() not in self.levels:
            return False
        
        if self.pattern and not self.pattern.search(line):
            return False
        
        if self.include_patterns and not any(p.search(line) for p in self.include_patterns):
            return False
        
        if self.exclude_patterns and any(p.search(line) for p in self.exclude_patterns):
            return False
        
        return True
    
    def _extract_level(self, line: str) -> str:
        """Extract log level from line (common patterns)."""
        level_patterns = [
            r'\b(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\b',
            r'\[(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL)\]',
            r'(DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL):',
        ]
        
        for pattern in level_patterns:
            match = re.search(pattern, line, re.IGNORECASE)
            if match:
                return match.group(1).upper()
        
        return "INFO"
    
    async def _tail_file(self, path: Path):
        """Tail a single log file."""
        # Open file and seek to end
        try:
            async with aiofiles.open(path, 'r') as f:
                await f.seek(0, 2)  # Seek to end
                self._file_positions[str(path)] = await f.tell()
                
                while self._running:
                    line = await f.readline()
                    if line:
                        self._file_positions[str(path)] = await f.tell()
                        await self._process_line(line.rstrip('\n'), str(path))
                    else:
                        await asyncio.sleep(0.5)
        except FileNotFoundError:
            logger.warning(f"Log file not found: {path}")
            # Wait for file to appear
            while self._running and not path.exists():
                await asyncio.sleep(1)
            if self._running:
                await self._tail_file(path)
        except Exception as e:
            logger.error(f"Error tailing {path}: {e}")
            await asyncio.sleep(5)
            if self._running:
                await self._tail_file(path)
    
    async def _process_line(self, line: str, source: str):
        """Process a single log line."""
        if not line.strip():
            return
        
        level = self._extract_level(line)
        
        if not self._matches_filters(line, level):
            return
        
        entry = LogEntry(
            timestamp=datetime.now(),
            level=level,
            message=line,
            source=source,
            raw_line=line,
        )
        
        # Add to buffer
        self._buffer.append(entry)
        if len(self._buffer) > self.max_buffer_size:
            self._buffer.pop(0)
        
        # Callback
        self.on_entry(entry)
        
        # Write to output file
        if self.output_path:
            await self._write_output(entry)
    
    async def _write_output(self, entry: LogEntry):
        """Write entry to output file."""
        try:
            output_line = f"[{entry.timestamp.isoformat()}] [{entry.level}] [{entry.source}] {entry.message}\n"
            async with aiofiles.open(self.output_path, 'a') as f:
                await f.write(output_line)
        except Exception as e:
            logger.error(f"Failed to write output: {e}")
    
    async def start(self):
        """Start aggregating logs from all sources."""
        if self._running:
            logger.warning("Log aggregator already running")
            return
        
        self._running = True
        
        # Create output directory
        if self.output_path:
            self.output_path.parent.mkdir(parents=True, exist_ok=True)
        
        logger.info(f"Starting log aggregator for {len(self.log_paths)} sources")
        
        # Start tailing each file
        for path in self.log_paths:
            task = asyncio.create_task(self._tail_file(path))
            self._tasks.append(task)
        
        # Wait for all tasks
        await asyncio.gather(*self._tasks, return_exceptions=True)
    
    async def stop(self):
        """Stop log aggregation."""
        self._running = False
        
        for task in self._tasks:
            task.cancel()
        
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        
        logger.info("Log aggregator stopped")
    
    def get_recent(self, count: int = 100) -> List[LogEntry]:
        """Get recent log entries from buffer."""
        return self._buffer[-count:]
    
    def get_by_level(self, level: str) -> List[LogEntry]:
        """Get entries filtered by level."""
        return [e for e in self._buffer if e.level == level.upper()]


# Example usage
async def demo():
    aggregator = LogAggregator(
        log_paths=[
            "./logs/app.log",
            "./logs/error.log",
        ],
        pattern=r"ERROR|WARN",
        output_path="./aggregated.log",
        include_patterns=[r"user_\d+"],
        exclude_patterns=[r"health_check"],
        levels={"WARN", "WARNING", "ERROR", "CRITICAL"},
        on_entry=lambda e: print(f"[{e.level}] {e.source}: {e.message[:80]}"),
    )
    
    try:
        await aggregator.start()
    except KeyboardInterrupt:
        await aggregator.stop()


if __name__ == "__main__":
    asyncio.run(demo())