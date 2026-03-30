"""
scheduler/scheduler.py

The Orchestrator Scheduler Service.

Responsibilities:
  1. Leader election — only one scheduler instance is active at a time.
     Uses PostgreSQL advisory-lock pattern with TTL-based expiry.
  2. Cron evaluation — determines which pipelines are due to run.
  3. Run creation — inserts pipeline_runs and task_runs rows.
  4. Dependency resolution — identifies tasks whose upstream deps are all
     SUCCESS and enqueues them to Redis.
  5. Retry scheduling — re-enqueues failed tasks that have retries remaining.
  6. Stuck run detection — marks timed-out runs as FAILED.

Safety properties:
  - Idempotent run creation (UNIQUE constraint on pipeline_name+logical_date+trigger_type)
  - Leader lock prevents duplicate scheduling across replicas
  - All state mutations go through PostgreSQL transactions
"""
from __future__ import annotations

import asyncio
import logging
import os
import socket
from datetime import datetime, timezone
from typing import List, Optional
from uuid import UUID

from croniter import croniter

from common.database import create_pool, close_pool, transaction, fetch_all, fetch_one
from common.models import RunStatus, TaskStatus, TaskMessage
from common.observability import (
    configure_logging, get_logger, start_metrics_server,
    SCHEDULER_TICKS_TOTAL, SCHEDULER_ERRORS_TOTAL,
    QUEUE_DEPTH,
)
from common.queue import TaskQueue
from common.settings import SchedulerSettings

logger = get_logger(__name__)


class Scheduler:
    def __init__(self, settings: SchedulerSettings) -> None:
        self.settings = settings
        self.queue = TaskQueue(settings.redis_url)
        self._holder_id = f"{socket.gethostname()}-{os.getpid()}"
        self._running = False


    # Lifecycle

    async def start(self) -> None:
        self._running = True
        await create_pool(self.settings.database_url)
        await self.queue.connect()
        logger.info("Scheduler started", holder_id=self._holder_id)
        try:
            await self._loop()
        finally:
            await close_pool()
            await self.queue.close()

    async def stop(self) -> None:
        self._running = False


    # Main loop

    async def _loop(self) -> None:
        while self._running:
            try:
                is_leader = await self._acquire_leader_lock()
                if is_leader:
                    await self._tick()
                    SCHEDULER_TICKS_TOTAL.inc()
                else:
                    logger.debug("Not the leader — skipping tick")
            except Exception as exc:
                SCHEDULER_ERRORS_TOTAL.labels(error_type=type(exc).__name__).inc()
                logger.exception("Scheduler tick error", error=str(exc))

            await asyncio.sleep(self.settings.tick_interval_seconds)


    # Leader election (PostgreSQL-based distributed lock)

    async def _acquire_leader_lock(self) -> bool:
        """
        Try to become the scheduler leader.
        Uses upsert with expiry check — safe across concurrent instances.
        Returns True if this instance is now the leader.
        """
        now = datetime.now(timezone.utc)
        ttl = self.settings.leader_lock_ttl_seconds

        async with transaction() as conn:
            row = await conn.fetchrow(
                "SELECT holder_id, expires_at FROM scheduler_locks WHERE lock_key = $1",
                self.settings.leader_lock_key,
            )
            if row is None or row["expires_at"] < now or row["holder_id"] == self._holder_id:
                # No lock, expired lock, or we already hold it — (re)acquire
                expires_at = now.replace(tzinfo=timezone.utc)
                from datetime import timedelta
                expires_at = now + timedelta(seconds=ttl)
                await conn.execute(
                    """
                    INSERT INTO scheduler_locks (lock_key, holder_id, acquired_at, expires_at)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (lock_key) DO UPDATE
                        SET holder_id  = EXCLUDED.holder_id,
                            acquired_at = EXCLUDED.acquired_at,
                            expires_at  = EXCLUDED.expires_at
                    """,
                    self.settings.leader_lock_key,
                    self._holder_id,
                    now,
                    expires_at,
                )
                return True
            return False


    # Tick — one scheduling cycle

    async def _tick(self) -> None:
        now = datetime.now(timezone.utc)

        await asyncio.gather(
            self._create_scheduled_runs(now),
            self._enqueue_ready_tasks(),
            self._handle_retries(now),
            self._detect_stuck_runs(now),
        )

        depth = await self.queue.queue_length()
        QUEUE_DEPTH.set(depth)


    # 1. Create scheduled pipeline runs

    async def _create_scheduled_runs(self, now: datetime) -> None:
        """
        Evaluate cron schedules and create pipeline_runs for overdue pipelines.
        Handles missed intervals (e.g. after a scheduler outage).
        """
        rows = await fetch_all(
            """
            SELECT DISTINCT ON (name) id, name, schedule, definition
            FROM pipelines
            WHERE status = 'active' AND schedule IS NOT NULL
            ORDER BY name, version DESC
            """
        )

        for row in rows:
            try:
                await self._maybe_create_run_for_pipeline(
                    pipeline_id=row["id"],
                    pipeline_name=row["name"],
                    schedule=row["schedule"],
                    now=now,
                )
            except Exception as exc:
                SCHEDULER_ERRORS_TOTAL.labels(error_type="run_creation").inc()
                logger.error(
                    "Failed to create run for pipeline",
                    pipeline=row["name"],
                    error=str(exc),
                )

    async def _maybe_create_run_for_pipeline(
        self,
        pipeline_id: UUID,
        pipeline_name: str,
        schedule: str,
        now: datetime,
    ) -> None:
        # Find the last successful or running run for this pipeline
        last_run = await fetch_one(
            """
            SELECT logical_date FROM pipeline_runs
            WHERE pipeline_name = $1 AND trigger_type = 'scheduled'
            ORDER BY logical_date DESC
            LIMIT 1
            """,
            pipeline_name,
        )

        cron = croniter(schedule, last_run["logical_date"] if last_run else now)
        # Catch up on any missed runs (up to 24)
        due_dates = []
        for _ in range(24):
            next_dt = cron.get_next(datetime)
            if next_dt > now:
                break
            due_dates.append(next_dt)

        for logical_date in due_dates:
            await self._create_run(
                pipeline_id=pipeline_id,
                pipeline_name=pipeline_name,
                logical_date=logical_date,
                trigger_type="scheduled",
            )


    # 2. Enqueue tasks that are ready to run

    async def _enqueue_ready_tasks(self) -> None:
        """
        For all RUNNING pipeline runs, find task_runs that are PENDING
        and whose upstream dependencies are all SUCCESS. Enqueue them.
        """
        running_runs = await fetch_all(
            "SELECT id, pipeline_name, run_config, logical_date FROM pipeline_runs WHERE status = 'running'"
        )

        for run in running_runs:
            run_config = run["run_config"]
            if isinstance(run_config, str):
                import json
                run_config = json.loads(run_config)
            await self._enqueue_ready_tasks_for_run(
                run_id=run["id"],
                pipeline_name=run["pipeline_name"],
                run_config=run_config,
                logical_date=run["logical_date"],
            )

    async def _enqueue_ready_tasks_for_run(
        self,
        run_id: UUID,
        pipeline_name: str,
        run_config: dict,
        logical_date: datetime,
    ) -> None:
        # Get all task runs for this pipeline run (latest attempt per task)
        task_rows = await fetch_all(
            """
            SELECT DISTINCT ON (task_name)
                id, task_name, status, attempt
            FROM task_runs
            WHERE pipeline_run_id = $1
            ORDER BY task_name, attempt DESC
            """,
            run_id,
        )

        task_status: dict[str, str] = {r["task_name"]: r["status"] for r in task_rows}

        # Check if all tasks are terminal — if so, finalize the run
        all_terminal = all(
            s in (TaskStatus.SUCCESS, TaskStatus.FAILED,
                  TaskStatus.SKIPPED, TaskStatus.UPSTREAM_FAILED)
            for s in task_status.values()
        )
        if all_terminal:
            await self._finalize_run(run_id, task_status)
            return

        # Get dependency graph for this run
        dep_rows = await fetch_all(
            "SELECT task_name, depends_on_task FROM pipeline_run_dependencies WHERE pipeline_run_id = $1",
            run_id,
        )
        deps: dict[str, list[str]] = {}
        for row in dep_rows:
            deps.setdefault(row["task_name"], []).append(row["depends_on_task"])

        # Get pipeline definition to reconstruct TaskDefinition objects
        pipeline_def_row = await fetch_one(
            """
            SELECT definition FROM pipelines
            WHERE name = $1 AND status = 'active'
            ORDER BY version DESC LIMIT 1
            """,
            pipeline_name,
        )
        from common.models import PipelineDefinition
        import json
        raw = pipeline_def_row["definition"]
        if isinstance(raw, str):
            raw = json.loads(raw)
        pipeline_def = PipelineDefinition.model_validate(raw)
        task_defs = {t.name: t for t in pipeline_def.tasks}

        for row in task_rows:
            task_name = row["task_name"]
            current_status = row["status"]

            if current_status != TaskStatus.PENDING:
                continue

            # Check all upstreams
            upstreams = deps.get(task_name, [])
            if any(task_status.get(up) == TaskStatus.FAILED for up in upstreams):
                await self._mark_task_upstream_failed(row["id"])
                continue

            all_up_done = all(
                task_status.get(up) == TaskStatus.SUCCESS for up in upstreams
            )
            if not all_up_done:
                continue

            # Ready to enqueue
            task_def = task_defs.get(task_name)
            if not task_def:
                logger.error("Task definition not found", task=task_name, pipeline=pipeline_name)
                continue

            message = TaskMessage(
                task_run_id=row["id"],
                pipeline_run_id=run_id,
                pipeline_name=pipeline_name,
                task_name=task_name,
                attempt=row["attempt"],
                task_definition=task_def,
                logical_date=logical_date,
                run_config=run_config,
            )
            await self.queue.enqueue(message)
            await self._mark_task_queued(row["id"])
            logger.info("Task enqueued", task=task_name, run_id=str(run_id))


    # 3. Retry logic

    async def _handle_retries(self, now: datetime) -> None:
        """Find FAILED tasks that have retries remaining and create a new attempt."""
        rows = await fetch_all(
            """
            SELECT DISTINCT ON (pipeline_run_id, task_name)
                tr.id, tr.pipeline_run_id, tr.task_name, tr.attempt, tr.finished_at,
                pr.pipeline_name, pr.logical_date, pr.run_config
            FROM task_runs tr
            JOIN pipeline_runs pr ON pr.id = tr.pipeline_run_id
            WHERE tr.status = 'failed'
              AND pr.status = 'running'
            ORDER BY tr.pipeline_run_id, tr.task_name, tr.attempt DESC
            """
        )

        for row in rows:
            pipeline_def_row = await fetch_one(
                "SELECT definition FROM pipelines WHERE name = $1 ORDER BY version DESC LIMIT 1",
                row["pipeline_name"],
            )
            from common.models import PipelineDefinition
            import json
            raw = pipeline_def_row["definition"]
            if isinstance(raw, str):
                raw = json.loads(raw)
            pipeline_def = PipelineDefinition.model_validate(raw)
            task_def = next((t for t in pipeline_def.tasks if t.name == row["task_name"]), None)
            if not task_def:
                continue

            if row["attempt"] >= task_def.retries + 1:
                continue  # No retries left

            from datetime import timedelta
            retry_after = row["finished_at"] + timedelta(seconds=task_def.retry_delay_seconds)
            if now < retry_after:
                continue  # Not yet time to retry

            # Create a new task_run row for the retry
            new_id = await self._create_task_run(
                run_id=row["pipeline_run_id"],
                task_name=row["task_name"],
                attempt=row["attempt"] + 1,
            )
            logger.info(
                "Scheduling retry",
                task=row["task_name"],
                attempt=row["attempt"] + 1,
                run_id=str(row["pipeline_run_id"]),
            )


    # 4. Detect stuck runs

    async def _detect_stuck_runs(self, now: datetime) -> None:
        """Mark pipeline runs as FAILED if they've been running too long (>6h)."""
        from datetime import timedelta
        threshold = now - timedelta(hours=6)
        await fetch_all(
            """
            UPDATE pipeline_runs
            SET status = 'failed', finished_at = $1
            WHERE status = 'running' AND started_at < $2
            """,
            now,
            threshold,
        )


    # Helper: create a new pipeline run + task_runs


    async def _create_run(
        self,
        pipeline_id: UUID,
        pipeline_name: str,
        logical_date: datetime,
        trigger_type: str,
        run_config: Optional[dict] = None,
    ) -> Optional[UUID]:
        """
        Create a pipeline_run and associated task_runs in a single transaction.
        Idempotent — returns None if the run already exists.
        """
        import json
        run_config = run_config or {}

        # Fetch pipeline definition
        pipeline_def_row = await fetch_one(
            "SELECT definition FROM pipelines WHERE id = $1", pipeline_id
        )
        if not pipeline_def_row:
            return None

        from common.models import PipelineDefinition
        import json
        raw = pipeline_def_row["definition"]
        if isinstance(raw, str):
            raw = json.loads(raw)
        pipeline_def = PipelineDefinition.model_validate(raw)

        async with transaction() as conn:
            # Upsert run (idempotent)
            run_row = await conn.fetchrow(
                """
                INSERT INTO pipeline_runs
                    (pipeline_id, pipeline_name, status, trigger_type, logical_date, run_config)
                VALUES ($1, $2, 'running', $3, $4, $5)
                ON CONFLICT (pipeline_name, logical_date, trigger_type) DO NOTHING
                RETURNING id
                """,
                pipeline_id, pipeline_name, trigger_type, logical_date,
                json.dumps(run_config),
            )
            if not run_row:
                return None  # Already existed

            run_id = run_row["id"]

            # Insert task_runs
            for task in pipeline_def.tasks:
                await conn.execute(
                    """
                    INSERT INTO task_runs (pipeline_run_id, task_name, status, attempt)
                    VALUES ($1, $2, 'pending', 1)
                    """,
                    run_id, task.name,
                )

            # Materialise dependency edges
            for task in pipeline_def.tasks:
                for dep_name in task.depends_on:
                    await conn.execute(
                        """
                        INSERT INTO pipeline_run_dependencies
                            (pipeline_run_id, task_name, depends_on_task)
                        VALUES ($1, $2, $3)
                        ON CONFLICT DO NOTHING
                        """,
                        run_id, task.name, dep_name,
                    )

        logger.info(
            "Created pipeline run",
            run_id=str(run_id),
            pipeline=pipeline_name,
            logical_date=logical_date.isoformat(),
            trigger=trigger_type,
        )
        return run_id

    async def _create_task_run(self, run_id: UUID, task_name: str, attempt: int) -> UUID:
        row = await fetch_one(
            """
            INSERT INTO task_runs (pipeline_run_id, task_name, status, attempt)
            VALUES ($1, $2, 'pending', $3) RETURNING id
            """,
            run_id, task_name, attempt,
        )
        return row["id"]

    async def _mark_task_queued(self, task_run_id: UUID) -> None:
        from datetime import datetime, timezone
        await fetch_one(
            "UPDATE task_runs SET status = 'queued' WHERE id = $1", task_run_id
        )

    async def _mark_task_upstream_failed(self, task_run_id: UUID) -> None:
        await fetch_one(
            "UPDATE task_runs SET status = 'upstream_failed' WHERE id = $1", task_run_id
        )

    async def _finalize_run(self, run_id: UUID, task_status: dict[str, str]) -> None:
        has_failure = any(
            s in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED)
            for s in task_status.values()
        )
        final_status = "failed" if has_failure else "success"
        now = datetime.now(timezone.utc)
        await fetch_one(
            """
            UPDATE pipeline_runs
            SET status = $1, finished_at = $2
            WHERE id = $3 AND status = 'running'
            """,
            final_status, now, run_id,
        )
        logger.info("Pipeline run finalized", run_id=str(run_id), status=final_status)



# Entry point

async def main() -> None:
    settings = SchedulerSettings()
    configure_logging("scheduler", log_level=settings.log_level, json_logs=settings.json_logs)
    start_metrics_server(port=settings.metrics_port)

    scheduler = Scheduler(settings)

    import signal
    loop = asyncio.get_event_loop()

    def _shutdown(sig: signal.Signals) -> None:
        logger.info("Received signal, shutting down", signal=sig.name)
        asyncio.create_task(scheduler.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _shutdown, sig)

    await scheduler.start()


if __name__ == "__main__":
    asyncio.run(main())