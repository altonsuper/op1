"""
Web Scraper - Async web scraping with rate limiting and concurrency control.
"""

import asyncio
import aiohttp
from typing import List, Dict, Optional, Callable, Any
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse
import logging
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


@dataclass
class ScrapedPage:
    """Result of scraping a page."""
    url: str
    status_code: int
    html: str
    soup: BeautifulSoup
    metadata: Dict[str, Any]
    error: Optional[str] = None


class WebScraper:
    """Async web scraper with rate limiting and concurrency control."""
    
    def __init__(
        self,
        base_url: str,
        rate_limit: float = 10.0,  # requests per second
        max_concurrent: int = 5,
        timeout: int = 30,
        headers: Optional[Dict[str, str]] = None,
        respect_robots: bool = True,
        user_agent: str = "AutomationToolkit/1.0",
    ):
        self.base_url = base_url.rstrip("/")
        self.rate_limit = rate_limit
        self.max_concurrent = max_concurrent
        self.timeout = timeout
        self.headers = headers or {}
        self.respect_robots = respect_robots
        self.user_agent = user_agent
        
        self._session: Optional[aiohttp.ClientSession] = None
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._rate_limiter: Optional[asyncio.Task] = None
        self._request_times: List[float] = []
        self._robots_rules: Dict[str, bool] = {}
    
    async def _create_session(self):
        """Create aiohttp session with proper headers."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout),
                headers={
                    "User-Agent": self.user_agent,
                    **self.headers,
                },
            )
            self._semaphore = asyncio.Semaphore(self.max_concurrent)
    
    async def _check_rate_limit(self):
        """Enforce rate limiting."""
        now = asyncio.get_event_loop().time()
        # Remove requests older than 1 second
        self._request_times = [t for t in self._request_times if now - t < 1.0]
        
        if len(self._request_times) >= self.rate_limit:
            # Wait until we can make another request
            oldest = self._request_times[0]
            wait_time = 1.0 - (now - oldest)
            if wait_time > 0:
                await asyncio.sleep(wait_time)
        
        self._request_times.append(asyncio.get_event_loop().time())
    
    async def _check_robots(self, url: str) -> bool:
        """Check robots.txt for permission (simplified)."""
        if not self.respect_robots:
            return True
        
        parsed = urlparse(url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        
        if base in self._robots_rules:
            return self._robots_rules[base]
        
        # Fetch robots.txt
        try:
            await self._create_session()
            async with self._session.get(f"{base}/robots.txt") as resp:
                if resp.status == 200:
                    content = await resp.text()
                    # Simplified parsing - in production use robotparser
                    allowed = "Disallow: /" not in content
                    self._robots_rules[base] = allowed
                    return allowed
        except Exception:
            pass
        
        self._robots_rules[base] = True
        return True
    
    async def scrape(self, urls: List[str]) -> List[ScrapedPage]:
        """Scrape multiple URLs concurrently."""
        await self._create_session()
        
        async def scrape_one(url: str) -> ScrapedPage:
            async with self._semaphore:
                await self._check_rate_limit()
                
                full_url = urljoin(self.base_url, url) if not url.startswith("http") else url
                
                if not await self._check_robots(full_url):
                    return ScrapedPage(
                        url=full_url,
                        status_code=403,
                        html="",
                        soup=BeautifulSoup("", "html.parser"),
                        metadata={},
                        error="Blocked by robots.txt",
                    )
                
                try:
                    async with self._session.get(full_url) as resp:
                        html = await resp.text()
                        soup = BeautifulSoup(html, "html.parser")
                        
                        # Extract metadata
                        metadata = {
                            "title": soup.title.string if soup.title else "",
                            "description": "",
                            "links": [],
                        }
                        
                        # Meta description
                        meta_desc = soup.find("meta", attrs={"name": "description"})
                        if meta_desc:
                            metadata["description"] = meta_desc.get("content", "")
                        
                        # Links
                        for link in soup.find_all("a", href=True):
                            metadata["links"].append(urljoin(full_url, link["href"]))
                        
                        return ScrapedPage(
                            url=full_url,
                            status_code=resp.status,
                            html=html,
                            soup=soup,
                            metadata=metadata,
                        )
                        
                except asyncio.TimeoutError:
                    return ScrapedPage(
                        url=full_url,
                        status_code=0,
                        html="",
                        soup=BeautifulSoup("", "html.parser"),
                        metadata={},
                        error=f"Timeout after {self.timeout}s",
                    )
                except Exception as e:
                    return ScrapedPage(
                        url=full_url,
                        status_code=0,
                        html="",
                        soup=BeautifulSoup("", "html.parser"),
                        metadata={},
                        error=str(e),
                    )
        
        tasks = [scrape_one(url) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Handle exceptions
        processed = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                processed.append(ScrapedPage(
                    url=urls[i],
                    status_code=0,
                    html="",
                    soup=BeautifulSoup("", "html.parser"),
                    metadata={},
                    error=str(result),
                ))
            else:
                processed.append(result)
        
        return processed
    
    async def scrape_single(self, url: str) -> ScrapedPage:
        """Scrape a single URL."""
        return (await self.scrape([url]))[0]
    
    async def close(self):
        """Close the session."""
        if self._session and not self._session.closed:
            await self._session.close()
    
    async def __aenter__(self):
        await self._create_session()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()


# Example usage
async def demo():
    async with WebScraper(
        base_url="https://httpbin.org",
        rate_limit=5,
        max_concurrent=3,
    ) as scraper:
        results = await scraper.scrape(["/html", "/links/10", "/robots.txt"])
        
        for page in results:
            if page.error:
                print(f"❌ {page.url}: {page.error}")
            else:
                print(f"✅ {page.url}: {page.status_code} - {page.metadata['title'][:50]}")


if __name__ == "__main__":
    asyncio.run(demo())