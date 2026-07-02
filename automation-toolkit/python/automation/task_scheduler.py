"""
Task Scheduler - Cron-like task scheduling with async support.
"""

import asyncio
from typing import Callable, Optional, List, Dict, Any
from dataclasses import dataclass, field
from datetime import datetime, time as dt_time
import logging

logger = logging.getLogger(__name__)


@dataclass
class ScheduledTask:
    """A scheduled task."""
    func: Callable
    interval_seconds: Optional[float] = None
    cron_expression: Optional[str] = None
    run_at: Optional[dt_time] = None
    run_once: bool = False
    args: tuple = field(default_factory=tuple)
    kwargs: dict = field(default_factory=dict)
    name: str = ""
    enabled: bool = True
    last_run: Optional[datetime] = None
    next_run: Optional[datetime] = None
    run_count: int = 0


class TaskScheduler:
    """Cron-like task scheduler with async support."""
    
    def __init__(self, timezone: Optional[str] = None):
        self.tasks: List[ScheduledTask] = []
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._timezone = timezone
    
    def every(self, interval: float):
        """Create a builder for interval-based scheduling."""
        return _IntervalBuilder(self, interval)
    
    def daily_at(self, time_str: str):
        """Schedule a task daily at specific time (HH:MM)."""
        return _DailyBuilder(self, time_str)
    
    def weekly_on(self, day: str, time_str: str):
        """Schedule a task weekly on specific day at time."""
        return _WeeklyBuilder(self, day, time_str)
    
    def monthly_on(self, day: int, time_str: str):
        """Schedule a task monthly on specific day at time."""
        return _MonthlyBuilder(self, day, time_str)
    
    def once(self, delay: float):
        """Schedule a task to run once after delay seconds."""
        return _OnceBuilder(self, delay)
    
    def _add_task(self, task: ScheduledTask):
        """Add a task to the scheduler."""
        self.tasks.append(task)
        self._calculate_next_run(task)
        logger.debug(f"Added task: {task.name or 'anonymous'}")
    
    def _calculate_next_run(self, task: ScheduledTask):
        """Calculate next run time for a task."""
        now = datetime.now()
        
        if task.run_once and task.last_run:
            task.next_run = None
            return
        
        if task.interval_seconds:
            if task.last_run:
                task.next_run = task.last_run.replace(
                    microsecond=0
                )
                while task.next_run <= now:
                    task.next_run = task.next_run.replace(
                        second=task.next_run.second + int(task.interval_seconds)
                    )
            else:
                task.next_run = now
        
        elif task.cron_expression:
            task.next_run = self._next_cron(task.cron_expression, now)
        
        elif task.run_at:
            task.next_run = datetime.combine(now.date(), task.run_at)
            if task.next_run <= now:
                from datetime import timedelta
                task.next_run += timedelta(days=1)
    
    def _next_cron(self, cron: str, after: datetime) -> datetime:
        """Calculate next cron match (simplified)."""
        # This is a simplified implementation
        # For production, use python-croniter or similar
        parts = cron.split()
        if len(parts) != 5:
            return after
        
        minute, hour, day, month, weekday = parts
        # Simplified: just return next minute match
        next_run = after.replace(second=0, microsecond=0)
        if minute != "*":
            next_run = next_run.replace(minute=int(minute))
        if hour != "*":
            next_run = next_run.replace(hour=int(hour))
        
        if next_run <= after:
            from datetime import timedelta
            next_run += timedelta(minutes=1)
        
        return next_run
    
    async def _run_task(self, task: ScheduledTask):
        """Execute a single task."""
        if not task.enabled:
            return
        
        try:
            if asyncio.iscoroutinefunction(task.func):
                await task.func(*task.args, **task.kwargs)
            else:
                task.func(*task.args, **task.kwargs)
            
            task.last_run = datetime.now()
            task.run_count += 1
            self._calculate_next_run(task)
            logger.debug(f"Task '{task.name or 'anonymous'}' completed (run #{task.run_count})")
        except Exception as e:
            logger.error(f"Task '{task.name or 'anonymous'}' failed: {e}")
    
    async def _scheduler_loop(self):
        """Main scheduler loop."""
        logger.info("Task scheduler started")
        
        while self._running:
            now = datetime.now()
            
            # Find tasks ready to run
            ready_tasks = [
                t for t in self.tasks
                if t.enabled and t.next_run and t.next_run <= now
            ]
            
            # Run ready tasks
            for task in ready_tasks:
                await self._run_task(task)
            
            # Sleep until next task or 1 second
            next_runs = [t.next_run for t in self.tasks if t.enabled and t.next_run]
            if next_runs:
                sleep_seconds = min(
                    (nr - now).total_seconds() for nr in next_runs
                )
                sleep_seconds = max(0.1, min(sleep_seconds, 60))
            else:
                sleep_seconds = 1
            
            await asyncio.sleep(sleep_seconds)
    
    def start(self):
        """Start the scheduler."""
        if self._running:
            logger.warning("Scheduler already running")
            return
        
        self._running = True
        self._task = asyncio.create_task(self._scheduler_loop())
    
    async def stop(self):
        """Stop the scheduler."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Task scheduler stopped")
    
    def get_tasks(self) -> List[Dict[str, Any]]:
        """Get list of all tasks with status."""
        return [
            {
                "name": t.name or "anonymous",
                "enabled": t.enabled,
                "interval": t.interval_seconds,
                "cron": t.cron_expression,
                "run_at": t.run_at.strftime("%H:%M") if t.run_at else None,
                "run_once": t.run_once,
                "last_run": t.last_run.isoformat() if t.last_run else None,
                "next_run": t.next_run.isoformat() if t.next_run else None,
                "run_count": t.run_count,
            }
            for t in self.tasks
        ]
    
    def enable_task(self, name: str):
        """Enable a task by name."""
        for t in self.tasks:
            if t.name == name:
                t.enabled = True
                self._calculate_next_run(t)
                break
    
    def disable_task(self, name: str):
        """Disable a task by name."""
        for t in self.tasks:
            if t.name == name:
                t.enabled = False
                t.next_run = None
                break
    
    def remove_task(self, name: str):
        """Remove a task by name."""
        self.tasks = [t for t in self.tasks if t.name != name]


# Builder classes for fluent API
class _IntervalBuilder:
    def __init__(self, scheduler: TaskScheduler, interval: float):
        self.scheduler = scheduler
        self.interval = interval
    
    def seconds(self):
        return _TaskBuilder(self.scheduler, interval_seconds=self.interval)
    
    def minutes(self):
        return _TaskBuilder(self.scheduler, interval_seconds=self.interval * 60)
    
    def hours(self):
        return _TaskBuilder(self.scheduler, interval_seconds=self.interval * 3600)
    
    def days(self):
        return _TaskBuilder(self.scheduler, interval_seconds=self.interval * 86400)


class _DailyBuilder:
    def __init__(self, scheduler: TaskScheduler, time_str: str):
        self.scheduler = scheduler
        self.time_str = time_str
    
    def do(self, func: Callable, *args, **kwargs):
        hour, minute = map(int, self.time_str.split(":"))
        task = ScheduledTask(
            func=func,
            run_at=dt_time(hour, minute),
            args=args,
            kwargs=kwargs,
        )
        self.scheduler._add_task(task)
        return task


class _WeeklyBuilder:
    def __init__(self, scheduler: TaskScheduler, day: str, time_str: str):
        self.scheduler = scheduler
        self.day = day
        self.time_str = time_str
    
    def do(self, func: Callable, *args, **kwargs):
        # Simplified: convert to cron
        day_map = {"mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6, "sun": 0}
        hour, minute = map(int, self.time_str.split(":"))
        cron = f"{minute} {hour} * * {day_map.get(self.day.lower(), '*')}"
        task = ScheduledTask(
            func=func,
            cron_expression=cron,
            args=args,
            kwargs=kwargs,
        )
        self.scheduler._add_task(task)
        return task


class _MonthlyBuilder:
    def __init__(self, scheduler: TaskScheduler, day: int, time_str: str):
        self.scheduler = scheduler
        self.day = day
        self.time_str = time_str
    
    def do(self, func: Callable, *args, **kwargs):
        hour, minute = map(int, self.time_str.split(":"))
        cron = f"{minute} {hour} {self.day} * *"
        task = ScheduledTask(
            func=func,
            cron_expression=cron,
            args=args,
            kwargs=kwargs,
        )
        self.scheduler._add_task(task)
        return task


class _OnceBuilder:
    def __init__(self, scheduler: TaskScheduler, delay: float):
        self.scheduler = scheduler
        self.delay = delay
    
    def do(self, func: Callable, *args, **kwargs):
        async def wrapper():
            await asyncio.sleep(self.delay)
            if asyncio.iscoroutinefunction(func):
                await func(*args, **kwargs)
            else:
                func(*args, **kwargs)
        
        task = ScheduledTask(
            func=wrapper,
            run_once=True,
            args=args,
            kwargs=kwargs,
        )
        self.scheduler._add_task(task)
        return task


class _TaskBuilder:
    def __init__(self, scheduler: TaskScheduler, interval_seconds: float):
        self.scheduler = scheduler
        self.interval_seconds = interval_seconds
    
    def do(self, func: Callable, *args, **kwargs):
        task = ScheduledTask(
            func=func,
            interval_seconds=self.interval_seconds,
            args=args,
            kwargs=kwargs,
        )
        self.scheduler._add_task(task)
        return task


# Example usage
async def demo():
    scheduler = TaskScheduler()
    
    # Every 10 seconds
    scheduler.every(10).seconds.do(lambda: print("⏰ 10-second task"))
    
    # Every minute
    scheduler.every(1).minutes.do(lambda: print("⏰ 1-minute task"))
    
    # Daily at 2:30 AM
    scheduler.daily_at("02:30").do(lambda: print("🌙 Daily backup"))
    
    # Weekly on Monday at 9:00
    scheduler.weekly_on("mon", "09:00").do(lambda: print("📅 Weekly report"))
    
    # Once after 5 seconds
    scheduler.once(5).do(lambda: print("🎯 One-time task"))
    
    scheduler.start()
    
    try:
        await asyncio.sleep(30)
    finally:
        await scheduler.stop()
    
    print("\nTasks:")
    for t in scheduler.get_tasks():
        print(f"  {t}")


if __name__ == "__main__":
    asyncio.run(demo())