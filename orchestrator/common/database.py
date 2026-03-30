"""
common/database.py
Async PostgreSQL connection management using asyncpg.
Provides a connection pool factory and thin query helpers used
by the API server, scheduler, and worker.
"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Optional

import asyncpg
from asyncpg import Pool, Connection

logger = logging.getLogger(__name__)


_pool: Optional[Pool] = None


async def create_pool(dsn: str, min_size: int = 2, max_size: int = 10) -> Pool:
    """Initialize the module-level connection pool. Call once at startup."""
    global _pool
    _pool = await asyncpg.create_pool(
        dsn,
        min_size=min_size,
        max_size=max_size,
        command_timeout=60,
        server_settings={"application_name": "orchestrator"},
        init=_init_connection,
    )
    logger.info("PostgreSQL connection pool created (min=%d, max=%d)", min_size, max_size)
    return _pool


async def _init_connection(conn: Connection) -> None:
    """Register JSON/JSONB codecs so asyncpg returns dicts instead of strings."""
    import json
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )
    await conn.set_type_codec(
        "json",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
    )


async def close_pool() -> None:
    global _pool
    if _pool:
        await _pool.close()
        _pool = None
        logger.info("PostgreSQL connection pool closed")


def get_pool() -> Pool:
    if _pool is None:
        raise RuntimeError("Database pool not initialized. Call create_pool() first.")
    return _pool


@asynccontextmanager
async def acquire() -> AsyncGenerator[Connection, None]:
    """Context manager that acquires a connection from the pool."""
    async with get_pool().acquire() as conn:
        yield conn


@asynccontextmanager
async def transaction() -> AsyncGenerator[Connection, None]:
    """Context manager that provides a connection inside a transaction."""
    async with get_pool().acquire() as conn:
        async with conn.transaction():
            yield conn


async def fetch_one(query: str, *args: Any) -> Optional[asyncpg.Record]:
    async with acquire() as conn:
        return await conn.fetchrow(query, *args)


async def fetch_all(query: str, *args: Any) -> list[asyncpg.Record]:
    async with acquire() as conn:
        return await conn.fetch(query, *args)


async def execute(query: str, *args: Any) -> str:
    async with acquire() as conn:
        return await conn.execute(query, *args)


async def execute_many(query: str, args: list[Any]) -> None:
    async with acquire() as conn:
        await conn.executemany(query, args)