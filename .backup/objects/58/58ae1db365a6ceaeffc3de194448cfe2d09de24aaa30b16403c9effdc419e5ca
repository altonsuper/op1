"""
Health Checker - Service health monitoring with multiple check types.
"""

import asyncio
import logging
import socket
import ssl
from typing import Dict, List, Optional, Callable, Any
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
import aiohttp
import asyncpg
import aioredis
import aiomysql

logger = logging.getLogger(__name__)


class CheckType(Enum):
    HTTP = "http"
    HTTPS = "https"
    TCP = "tcp"
    SSL = "ssl"
    POSTGRES = "postgres"
    MYSQL = "mysql"
    REDIS = "redis"
    DNS = "dns"
    COMMAND = "command"


class CheckStatus(Enum):
    HEALTHY = "healthy"
    UNHEALTHY = "unhealthy"
    DEGRADED = "degraded"
    UNKNOWN = "unknown"


@dataclass
class HealthCheck:
    """A single health check configuration."""
    name: str
    check_type: CheckType
    target: str  # URL, host:port, DSN, etc.
    timeout: int = 10
    interval: int = 60
    expected_status: int = 200
    expected_content: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)
    enabled: bool = True
    
    # Type-specific config
    port: Optional[int] = None
    database: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    query: Optional[str] = None
    command: Optional[str] = None


@dataclass
class CheckResult:
    """Result of a health check."""
    name: str
    status: CheckStatus
    timestamp: datetime
    duration_ms: float
    message: str
    details: Dict[str, Any] = field(default_factory=dict)
    error: Optional[str] = None


class HealthChecker:
    """Service health monitoring with multiple check types."""
    
    def __init__(
        self,
        on_change: Optional[Callable[[str, CheckStatus, CheckStatus], None]] = None,
        on_failure: Optional[Callable[[CheckResult], None]] = None,
        on_recovery: Optional[Callable[[CheckResult], None]] = None,
    ):
        self.checks: Dict[str, HealthCheck] = {}
        self.results: Dict[str, CheckResult] = {}
        self._running = False
        self._tasks: Dict[str, asyncio.Task] = {}
        self.on_change = on_change
        self.on_failure = on_failure
        self.on_recovery = on_recovery
        self._session: Optional[aiohttp.ClientSession] = None
    
    def add_check(self, check: HealthCheck):
        """Add a health check."""
        self.checks[check.name] = check
        logger.info(f"Added health check: {check.name} ({check.check_type.value})")
    
    def remove_check(self, name: str):
        """Remove a health check."""
        if name in self.checks:
            del self.checks[name]
            if name in self._tasks:
                self._tasks[name].cancel()
                del self._tasks[name]
            logger.info(f"Removed health check: {name}")
    
    def enable_check(self, name: str):
        """Enable a health check."""
        if name in self.checks:
            self.checks[name].enabled = True
    
    def disable_check(self, name: str):
        """Disable a health check."""
        if name in self.checks:
            self.checks[name].enabled = False
            if name in self._tasks:
                self._tasks[name].cancel()
                del self._tasks[name]
    
    async def _create_session(self):
        """Create aiohttp session."""
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
    
    async def _check_http(self, check: HealthCheck) -> CheckResult:
        """HTTP/HTTPS health check."""
        start = datetime.now()
        await self._create_session()
        
        try:
            async with self._session.get(
                check.target,
                timeout=aiohttp.ClientTimeout(total=check.timeout),
                headers=check.headers,
                ssl=check.check_type == CheckType.HTTPS,
            ) as resp:
                duration = (datetime.now() - start).total_seconds() * 1000
                content = await resp.text()
                
                if resp.status == check.expected_status:
                    if check.expected_content and check.expected_content not in content:
                        return CheckResult(
                            name=check.name,
                            status=CheckStatus.DEGRADED,
                            timestamp=datetime.now(),
                            duration_ms=duration,
                            message=f"Status OK but expected content not found",
                            details={"status": resp.status, "content_length": len(content)},
                        )
                    return CheckResult(
                        name=check.name,
                        status=CheckStatus.HEALTHY,
                        timestamp=datetime.now(),
                        duration_ms=duration,
                        message=f"HTTP {resp.status} OK",
                        details={"status": resp.status, "content_length": len(content)},
                    )
                else:
                    return CheckResult(
                        name=check.name,
                        status=CheckStatus.UNHEALTHY,
                        timestamp=datetime.now(),
                        duration_ms=duration,
                        message=f"HTTP {resp.status} (expected {check.expected_status})",
                        details={"status": resp.status},
                        error=f"Unexpected status: {resp.status}",
                    )
        except asyncio.TimeoutError:
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=check.timeout * 1000,
                message="Request timeout",
                error=f"Timeout after {check.timeout}s",
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"Request failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_tcp(self, check: HealthCheck) -> CheckResult:
        """TCP port check."""
        start = datetime.now()
        host = check.target
        port = check.port or 80
        
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=check.timeout,
            )
            writer.close()
            await writer.wait_closed()
            
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.HEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"TCP connection to {host}:{port} successful",
                details={"host": host, "port": port},
            )
        except asyncio.TimeoutError:
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=check.timeout * 1000,
                message=f"TCP connection timeout to {host}:{port}",
                error=f"Timeout after {check.timeout}s",
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"TCP connection failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_ssl(self, check: HealthCheck) -> CheckResult:
        """SSL certificate check."""
        start = datetime.now()
        host = check.target
        port = check.port or 443
        
        try:
            context = ssl.create_default_context()
            context.check_hostname = True
            context.verify_mode = ssl.CERT_REQUIRED
            
            sock = socket.create_connection((host, port), timeout=check.timeout)
            ssl_sock = context.wrap_socket(sock, server_hostname=host)
            cert = ssl_sock.getpeercert()
            ssl_sock.close()
            
            # Check expiry
            import datetime as dt
            not_after = dt.datetime.strptime(cert["notAfter"], "%b %d %H:%M:%S %Y %Z")
            days_until_expiry = (not_after - dt.datetime.utcnow()).days
            
            duration = (datetime.now() - start).total_seconds() * 1000
            
            if days_until_expiry < 0:
                status = CheckStatus.UNHEALTHY
                message = f"SSL certificate expired {abs(days_until_expiry)} days ago"
            elif days_until_expiry < 30:
                status = CheckStatus.DEGRADED
                message = f"SSL certificate expires in {days_until_expiry} days"
            else:
                status = CheckStatus.HEALTHY
                message = f"SSL certificate valid for {days_until_expiry} days"
            
            return CheckResult(
                name=check.name,
                status=status,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=message,
                details={
                    "host": host,
                    "port": port,
                    "issuer": dict(x[0] for x in cert.get("issuer", [])),
                    "subject": dict(x[0] for x in cert.get("subject", [])),
                    "not_after": cert["notAfter"],
                    "days_until_expiry": days_until_expiry,
                },
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"SSL check failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_postgres(self, check: HealthCheck) -> CheckResult:
        """PostgreSQL connection check."""
        start = datetime.now()
        
        try:
            dsn = check.target
            if not dsn.startswith("postgresql"):
                dsn = f"postgresql://{check.username}:{check.password}@{check.target}"
                if check.port:
                    dsn += f":{check.port}"
                if check.database:
                    dsn += f"/{check.database}"
            
            conn = await asyncio.wait_for(
                asyncpg.connect(dsn),
                timeout=check.timeout,
            )
            
            query = check.query or "SELECT 1"
            await conn.fetch(query)
            await conn.close()
            
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.HEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message="PostgreSQL connection successful",
                details={"query": query},
            )
        except asyncio.TimeoutError:
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=check.timeout * 1000,
                message="PostgreSQL connection timeout",
                error=f"Timeout after {check.timeout}s",
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"PostgreSQL check failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_mysql(self, check: HealthCheck) -> CheckResult:
        """MySQL connection check."""
        start = datetime.now()
        
        try:
            conn = await asyncio.wait_for(
                aiomysql.connect(
                    host=check.target,
                    port=check.port or 3306,
                    user=check.username,
                    password=check.password,
                    db=check.database,
                ),
                timeout=check.timeout,
            )
            
            async with conn.cursor() as cur:
                await cur.execute(check.query or "SELECT 1")
            
            conn.close()
            
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.HEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message="MySQL connection successful",
            )
        except asyncio.TimeoutError:
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=check.timeout * 1000,
                message="MySQL connection timeout",
                error=f"Timeout after {check.timeout}s",
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"MySQL check failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_redis(self, check: HealthCheck) -> CheckResult:
        """Redis connection check."""
        start = datetime.now()
        
        try:
            url = check.target
            if not url.startswith("redis"):
                url = f"redis://{check.target}"
                if check.port:
                    url += f":{check.port}"
            
            redis = await asyncio.wait_for(
                aioredis.from_url(url),
                timeout=check.timeout,
            )
            
            await redis.ping()
            await redis.close()
            
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.HEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message="Redis connection successful",
            )
        except asyncio.TimeoutError:
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=check.timeout * 1000,
                message="Redis connection timeout",
                error=f"Timeout after {check.timeout}s",
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"Redis check failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_dns(self, check: HealthCheck) -> CheckResult:
        """DNS resolution check."""
        start = datetime.now()
        
        try:
            host = check.target
            ip = await asyncio.get_event_loop().getaddrinfo(host, None)
            
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.HEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"DNS resolved {host} to {ip[0][4][0]}",
                details={"host": host, "ips": [x[4][0] for x in ip]},
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"DNS resolution failed: {str(e)}",
                error=str(e),
            )
    
    async def _check_command(self, check: HealthCheck) -> CheckResult:
        """External command check."""
        start = datetime.now()
        
        try:
            proc = await asyncio.create_subprocess_shell(
                check.command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(),
                timeout=check.timeout,
            )
            
            duration = (datetime.now() - start).total_seconds() * 1000
            
            if proc.returncode == 0:
                return CheckResult(
                    name=check.name,
                    status=CheckStatus.HEALTHY,
                    timestamp=datetime.now(),
                    duration_ms=duration,
                    message=f"Command exited with code 0",
                    details={"stdout": stdout.decode()[:500]},
                )
            else:
                return CheckResult(
                    name=check.name,
                    status=CheckStatus.UNHEALTHY,
                    timestamp=datetime.now(),
                    duration_ms=duration,
                    message=f"Command exited with code {proc.returncode}",
                    details={
                        "stdout": stdout.decode()[:500],
                        "stderr": stderr.decode()[:500],
                    },
                    error=f"Exit code: {proc.returncode}",
                )
        except asyncio.TimeoutError:
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=check.timeout * 1000,
                message="Command timeout",
                error=f"Timeout after {check.timeout}s",
            )
        except Exception as e:
            duration = (datetime.now() - start).total_seconds() * 1000
            return CheckResult(
                name=check.name,
                status=CheckStatus.UNHEALTHY,
                timestamp=datetime.now(),
                duration_ms=duration,
                message=f"Command failed: {str(e)}",
                error=str