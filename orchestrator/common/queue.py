"""
common/queue.py
Redis-backed task queue using redis-py (async).
The scheduler enqueues TaskMessage objects; workers dequeue and execute them.

Queue design:
  - Main queue key: orchestrator:tasks (LIST, LPUSH / BRPOP)
  - Inflight set key: orchestrator:inflight (HASH, job_name -> TaskMessage JSON)
  - Dead-letter key: orchestrator:dlq (LIST)
"""
from __future__ import annotations

import json
import logging
from typing import Optional

import redis.asyncio as aioredis

from common.models import TaskMessage

logger = logging.getLogger(__name__)

TASK_QUEUE_KEY = "orchestrator:tasks"
INFLIGHT_KEY = "orchestrator:inflight"
DLQ_KEY = "orchestrator:dlq"


class TaskQueue:
    def __init__(self, redis_url: str) -> None:
        self._redis_url = redis_url
        self._client: Optional[aioredis.Redis] = None

    async def connect(self) -> None:
        self._client = aioredis.from_url(
            self._redis_url,
            encoding="utf-8",
            decode_responses=True,
            socket_timeout=30,           # must be > brpop timeout
            socket_connect_timeout=5,
        )
        await self._client.ping()
        logger.info("Connected to Redis task queue at %s", self._redis_url)

    async def close(self) -> None:
        if self._client:
            await self._client.aclose()

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            raise RuntimeError("TaskQueue not connected. Call connect() first.")
        return self._client


    # Producer side (scheduler)

    async def enqueue(self, message: TaskMessage) -> None:
        """Push a task message onto the left side of the queue list."""
        payload = message.model_dump_json()
        await self.client.lpush(TASK_QUEUE_KEY, payload)
        logger.debug(
            "Enqueued task_run_id=%s task=%s attempt=%d",
            message.task_run_id,
            message.task_name,
            message.attempt,
        )

    async def queue_length(self) -> int:
        return await self.client.llen(TASK_QUEUE_KEY)


    # Consumer side (worker)

    async def dequeue(self, timeout: int = 5) -> Optional[TaskMessage]:
        """
        Block-pop from the right side. Returns None on timeout.
        Using BRPOP so idle workers don't spin-loop.
        """
        result = await self.client.brpop(TASK_QUEUE_KEY, timeout=timeout)
        if result is None:
            return None
        _, payload = result
        return TaskMessage.model_validate_json(payload)


    # Inflight tracking (worker marks job as running)

    async def mark_inflight(self, job_name: str, message: TaskMessage) -> None:
        await self.client.hset(INFLIGHT_KEY, job_name, message.model_dump_json())

    async def clear_inflight(self, job_name: str) -> None:
        await self.client.hdel(INFLIGHT_KEY, job_name)

    async def get_inflight(self) -> dict[str, TaskMessage]:
        raw = await self.client.hgetall(INFLIGHT_KEY)
        return {k: TaskMessage.model_validate_json(v) for k, v in raw.items()}


    # Dead-letter queue

    async def send_to_dlq(self, message: TaskMessage, reason: str) -> None:
        payload = {
            "message": message.model_dump(mode="json"),
            "reason": reason,
        }
        await self.client.lpush(DLQ_KEY, json.dumps(payload))
        logger.warning(
            "Task moved to DLQ: task_run_id=%s reason=%s", message.task_run_id, reason
        )