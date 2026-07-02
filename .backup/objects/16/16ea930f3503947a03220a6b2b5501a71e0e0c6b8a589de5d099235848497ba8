"""
Database Sync - Sync data between different database sources.
"""

import asyncio
import logging
from typing import List, Dict, Optional, Any, Callable
from dataclasses import dataclass
from datetime import datetime
from contextlib import asynccontextmanager

logger = logging.getLogger(__name__)


@dataclass
class SyncResult:
    """Result of a sync operation."""
    table: str
    source_count: int
    target_count: int
    inserted: int
    updated: int
    deleted: int
    errors: List[str]
    duration_ms: float


class DatabaseSync:
    """Sync data between different database sources."""
    
    def __init__(
        self,
        source_dsn: str,
        target_dsn: str,
        tables: List[str],
        primary_keys: Optional[Dict[str, List[str]]] = None,
        batch_size: int = 1000,
        on_progress: Optional[Callable[[str = None,
    ):
        self.source_dsn = source_dsn
        self.target_dsn = target_dsn
        self.tables = tables
        self.primary_keys = primary_keys or {}
        self.batch_size = batch_size
        self.on_progress = on_progress or (lambda msg: None)
        
        self._source_pool = None
        self._target_pool = None
    
    async def _get_source_pool(self):
        """Get source database connection pool."""
        if self._source_pool is None:
            # Support sqlite, postgresql, mysql
            if self.source_dsn.startswith("sqlite"):
                import aiosqlite
                self._source_pool = aiosqlite.connect(self.source_dsn.replace("sqlite:///", ""))
            elif self.source_dsn.startswith("postgresql"):
                import asyncpg
                self._source_pool = await asyncpg.create_pool(self.source_dsn)
            elif self.source_dsn.startswith("mysql"):
                import aiomysql
                self._source_pool = await aiomysql.create_pool(self.source_dsn)
        return self._source_pool
    
    async def _get_target_pool(self):
        """Get target database connection pool."""
        if self._target_pool is None:
            if self.target_dsn.startswith("sqlite"):
                import aiosqlite
                self._target_pool = aiosqlite.connect(self.target_dsn.replace("sqlite:///", ""))
            elif self.target_dsn.startswith("postgresql"):
                import asyncpg
                self._target_pool = await asyncpg.create_pool(self.target_dsn)
            elif self.target_dsn.startswith("mysql"):
                import aiomysql
                self._target_pool = await aiomysql.create_pool(self.target_dsn)
        return self._target_pool
    
    async def _get_table_columns(self, pool, table: str) -> List[str]:
        """Get column names for a table."""
        if self.source_dsn.startswith("sqlite"):
            async with pool.execute(f"PRAGMA table_info({table})") as cursor:
                rows = await cursor.fetchall()
                return [row[1] for row in rows]
        elif self.source_dsn.startswith("postgresql"):
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT column_name FROM information_schema.columns WHERE table_name = $1",
                    table
                )
                return [row["column_name"] for row in rows]
        elif self.source_dsn.startswith("mysql"):
            async with pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(f"SHOW COLUMNS FROM {table}")
                    rows = await cur.fetchall()
                    return [row[0] for row in rows]
        return []
    
    async def _get_row_count(self, pool, table: str) -> int:
        """Get row count for a table."""
        if self.source_dsn.startswith("sqlite"):
            async with pool.execute(f"SELECT COUNT(*) FROM {table}") as cursor:
                row = await cursor.fetchone()
                return row[0] if row else 0
        elif self.source_dsn.startswith("postgresql"):
            async with pool.acquire() as conn:
                row = await conn.fetchrow(f"SELECT COUNT(*) FROM {table}")
                return row[0] if row else 0
        elif self.source_dsn.startswith("mysql"):
            async with pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(f"SELECT COUNT(*) FROM {table}")
                    row = await cur.fetchone()
                    return row[0] if row else 0
        return 0
    
    async def _fetch_batch(self, pool, table: str, columns: List[str], 
                          offset: int, limit: int) -> List[Dict]:
        """Fetch a batch of rows."""
        cols = ", ".join(columns)
        
        if self.source_dsn.startswith("sqlite"):
            async with pool.execute(
                f"SELECT {cols} FROM {table} LIMIT ? OFFSET ?", (limit, offset)
            ) as cursor:
                rows = await cursor.fetchall()
                return [dict(zip(columns, row)) for row in rows]
        elif self.source_dsn.startswith("postgresql"):
            async with pool.acquire() as conn:
                rows = await conn.fetch(
                    f"SELECT {cols} FROM {table} LIMIT $1 OFFSET $2", limit, offset
                )
                return [dict(row) for row in rows]
        elif self.source_dsn.startswith("mysql"):
            async with pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(f"SELECT {cols} FROM {table} LIMIT %s OFFSET %s", (limit, offset))
                    rows = await cur.fetchall()
                    return [dict(zip(columns, row)) for row in rows]
        return []
    
    async def _upsert_batch(self, pool, table: str, columns: List[str], 
                           rows: List[Dict], pk_columns: List[str]) -> tuple:
        """Upsert a batch of rows (insert or update)."""
        if not rows:
            return 0, 0
        
        inserted = 0
        updated = 0
        
        # Build upsert query based on database type
        cols = ", ".join(columns)
        placeholders = ", ".join([f"${i+1}" for i in range(len(columns))])
        
        if self.target_dsn.startswith("sqlite"):
            # SQLite: INSERT OR REPLACE
            pk_cols = ", ".join(pk_columns)
            for row in rows:
                values = [row[c] for c in columns]
                async with pool.execute(
                    f"INSERT OR REPLACE INTO {table} ({cols}) VALUES ({placeholders})",
                    values
                ) as cursor:
                    if cursor.rowcount > 0:
                        inserted += 1
                    else:
                        updated += 1
        
        elif self.target_dsn.startswith("postgresql"):
            # PostgreSQL: INSERT ... ON CONFLICT
            pk_cols = ", ".join(pk_columns)
            update_cols = ", ".join([f"{c} = EXCLUDED.{c}" for c in columns if c not in pk_columns])
            
            async with pool.acquire() as conn:
                for row in rows:
                    values = [row[c] for c in columns]
                    result = await conn.execute(
                        f"INSERT INTO {table} ({cols}) VALUES ({placeholders}) "
                        f"ON CONFLICT ({pk_cols}) DO UPDATE SET {update_cols}",
                        *values
                    )
                    if "INSERT" in result:
                        inserted += 1
                    else:
                        updated += 1
        
        elif self.target_dsn.startswith("mysql"):
            # MySQL: INSERT ... ON DUPLICATE KEY UPDATE
            pk_cols = ", ".join(pk_columns)
            update_cols = ", ".join([f"{c} = VALUES({c})" for c in columns if c not in pk_columns])
            
            async with pool.acquire() as conn:
                async with conn.cursor() as cur:
                    for row in rows:
                        values = [row[c] for c in columns]
                        await cur.execute(
                            f"INSERT INTO {table} ({cols}) VALUES ({placeholders}) "
                            f"ON DUPLICATE KEY UPDATE {update_cols}",
                            values
                        )
                        if cur.rowcount == 1:
                            inserted += 1
                        elif cur.rowcount == 2:
                            updated += 1
        
        return inserted, updated
    
    async def sync_table(self, table: str) -> SyncResult:
        """Sync a single table."""
        start_time = datetime.now()
        errors = []
        inserted = 0
        updated = 0
        
        try:
            source_pool = await self._get_source_pool()
            target_pool = await self._get_target_pool()
            
            # Get columns
            columns = await self._get_table_columns(source_pool, table)
            if not columns:
                errors.append(f"No columns found for table {table}")
                return SyncResult(table, 0, 0, 0, 0, 0, errors, 0)
            
            # Get primary keys
            pk_columns = self.primary_keys.get(table, ["id"])
            pk_columns = [c for c in pk_columns if c in columns]
            
            # Get counts
            source_count = await self._get_row_count(source_pool, table)
            target_count_before = await self._get_row_count(target_pool, table)
            
            self.on_progress(f"Syncing {table}: {source_count} rows from source")
            
            # Sync in batches
            offset = 0
            while True:
                batch = await self._fetch_batch(source_pool, table, columns, offset, self.batch_size)
                if not batch:
                    break
                
                batch_inserted, batch_updated = await self._upsert_batch(
                    target_pool, table, columns, batch, pk_columns
                )
                inserted += batch_inserted
                updated += batch_updated
                
                offset += self.batch_size
                self.on_progress(f"  Processed {offset}/{source_count} rows...")
            
            target_count_after = await self._get_row_count(target_pool, table)
            
            duration = (datetime.now() - start_time).total_seconds() * 1000
            
            return SyncResult(
                table=table,
                source_count=source_count,
                target_count=target_count_after,
                inserted=inserted,
                updated=updated,
                deleted=0,  # Would need additional logic for deletes
                errors=errors,
                duration_ms=duration,
            )
            
        except Exception as e:
            errors.append(str(e))
            duration = (datetime.now() - start_time).total_seconds() * 1000
            return SyncResult(table, 0, 0, 0, 0, 0, errors, duration)
    
    async def sync(self) -> List[SyncResult]:
        """Sync all tables."""
        self.on_progress(f"Starting sync for {len(self.tables)} tables...")
        results = []
        
        for table in self.tables:
            result = await self.sync_table(table)
            results.append(result)
            self.on_progress(
                f"  {table}: {result.inserted} inserted, {result.updated} updated, "
                f"{len(result.errors)} errors ({result.duration_ms:.0f}ms)"
            )
        
        self.on_progress("Sync complete!")
        return results
    
    async def close(self):
        """Close connection pools."""
        if self._source_pool:
            if hasattr(self._source_pool, 'close'):
                await self._source_pool.close()
            elif hasattr(self._source_pool, 'terminate'):
                self._source_pool.terminate()
        if self._target_pool:
            if hasattr(self._target_pool, 'close'):
                await self._target_pool.close()
            elif hasattr(self._target_pool, 'terminate'):
                self._target_pool.terminate()


# Example usage
async def demo():
    # SQLite to SQLite sync example
    sync = DatabaseSync(
        source_dsn="sqlite:///source.db",
        target_dsn="sqlite:///target.db",
        tables=["users", "orders", "products"],
        primary_keys={
            "users": ["id"],
            "orders": ["id"],
            "products": ["sku"],
        },
        batch_size=500,
        on_progress=lambda msg: print(msg),
    )
    
    try:
        results = await sync.sync()
        for r in results:
            print(f"\nTable: {r.table}")
            print(f"  Source: {r.source_count}, Target: {r.target_count}")
            print(f"  Inserted: {r.inserted}, Updated: {r.updated}")
            print(f"  Duration: {r.duration_ms:.0f}ms")
            if r.errors:
                print(f"  Errors: {r.errors}")
    finally:
        await sync.close()


if __name__ == "__main__":
    asyncio.run(demo())