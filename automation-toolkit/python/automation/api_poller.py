"""
API Poller - Poll HTTP endpoints with exponential backoff and retries.
"""

import asyncio
import aiohttp
from typing import Callable, Optional, Any, Dict
from dataclasses import dataclass
from datetime import datetime
import logging

logger = logging.getLogger(__name__)


@dataclass
class PollResult:
    """Result of a poll attempt."""
    success: bool
    status_code: Optional[int]
    data: Any
    error: Optional[str]
    timestamp: datetime
    attempt: int


class APIPoller:
    """Poll an HTTP endpoint with exponential backoff and configurable retries."""
    
    def __init__(
        self,
        url: str,
        interval: int = 60,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        timeout: int = 30,
        expected_status: int = 200,
        headers: Optional[Dict[str, str]] = None,
        on_success: Optional[Callable[[Any], None]] = None,
        on_failure: Optional[Callable[[PollResult], None]] = None,
        on_change: Optional[Callable[[Any, Any], None]] = None,
    ):
        self.url = url
        self.interval = interval
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.timeout = timeout
        self.expected_status = expected_status
        self.headers = headers or {}
        self.on_success = on_success or (lambda data: None)
        self.on_failure = on_failure or (lambda result: None)
        self.on_change = on_change
        
        self._session: Optional[aiohttp.ClientSession] = None
        self._running = False
        self._last_data: Any = None
        self._task: Optional[asyncio.Task] = None
    
    async def _create_session(self):
        """Create aiohttp session."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout),
                headers=self.headers,
            )
    
    async def _poll_once(self, attempt: int = 1) -> PollResult:
        """Perform a single poll attempt with retries."""
        await self._create_session()
        
        try:
            async with self._session.get(self.url) as response:
                data = await response.json()
                success = response.status == self.expected_status
                
                result = PollResult(
                    success=success,
                    status_code=response.status,
                    data=data if success else None,
                    error=None if success else f"HTTP {response.status}",
                    timestamp=datetime.now(),
                    attempt=attempt,
                )
                
                if success:
                    self.on_success(data)
                    if self.on_change and self._last_data != data:
                        self.on_change(self._last_data, data)
                    self._last_data = data
                else:
                    self.on_failure(result)
                
                return result
                
        except asyncio.TimeoutError:
            error = f"Timeout after {self.timeout}s"
            return PollResult(False, None, None, error, datetime.now(), attempt)
        except aiohttp.ClientError as e:
            error = f"Client error: {str(e)}"
            return PollResult(False, None, None, error, datetime.now(), attempt)
        except Exception as e:
            error = f"Unexpected error: {str(e)}"
            return PollResult(False, None, None, error, datetime.now(), attempt)
    
    async def _poll_with_retry(self) -> PollResult:
        """Poll with exponential backoff retries."""
        for attempt in range(1, self.max_retries + 1):
            result = await self._poll_once(attempt)
            if result.success:
                return result
            
            if attempt < self.max_retries:
                delay = self.backoff_factor ** attempt
                logger.warning(f"Poll failed (attempt {attempt}/{self.max_retries}): {result.error}. Retrying in {delay}s...")
                await asyncio.sleep(delay)
        
        return result
    
    async def start(self):
        """Start polling loop."""
        if self._running:
            logger.warning("Poller already running")
            return
        
        self._running = True
        logger.info(f"Starting poller for {self.url} (interval: {self.interval}s)")
        
        while self._running:
            await self._poll_with_retry()
            
            if self._running:
                await asyncio.sleep(self.interval)
    
    async def stop(self):
        """Stop polling loop."""
        self._running = False
        if self._session and not self._session.closed:
            await self._session.close()
        logger.info("Poller stopped")
    
    async def poll_once(self) -> PollResult:
        """Single poll with retries (for manual invocation)."""
        return await self._poll_with_retry()


# Example usage
async def demo():
    poller = APIPoller(
        url="https://httpbin.org/status/200",
        interval=10,
        max_retries=3,
        backoff_factor=2.0,
        on_success=lambda data: print(f"✅ Success: {data}"),
        on_failure=lambda result: print(f"❌ Failed: {result.error}"),
        on_change=lambda old, new: print(f"🔄 Data changed: {old} -> {new}"),
    )
    
    try:
        await poller.start()
    except KeyboardInterrupt:
        await poller.stop()


if __name__ == "__main__":
    asyncio.run(demo())