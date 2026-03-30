"""
api/routers/backfill.py
Backfill endpoint — creates historical pipeline runs for a date range.

Backfills are critical for:
  - Re-processing data after a bug fix
  - Seeding a new pipeline with historical data
  - Recovering from a scheduler outage

Design:
  - The API generates one run per cron interval between start_date and end_date.
  - Runs are created with trigger_type = 'backfill'.
  - Runs are created in PENDING state — the scheduler picks them up.
  - Rate-limited: max 90 days of backfill per request.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone, timedelta
from typing import List

from croniter import croniter
from fastapi import APIRouter, HTTPException, status

from common.database import fetch_one, transaction
from common.models import BackfillRequest, PipelineDefinition
from common.observability import get_logger

logger = get_logger(__name__)
router = APIRouter()

MAX_BACKFILL_DAYS = 90
MAX_RUNS_PER_REQUEST = 500


@router.post(
    "/",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Trigger a backfill for a pipeline",
)
async def trigger_backfill(body: BackfillRequest) -> dict:
    """
    Enqueue historical runs for a pipeline between start_date and end_date.

    The pipeline must have a cron schedule defined — otherwise there is no
    cadence to replay. Use the manual trigger endpoint for unscheduled pipelines.
    """
    # Validate date range
    if body.end_date <= body.start_date:
        raise HTTPException(status_code=422, detail="end_date must be after start_date")

    days_diff = (body.end_date - body.start_date).days
    if days_diff > MAX_BACKFILL_DAYS:
        raise HTTPException(
            status_code=422,
            detail=f"Backfill range exceeds maximum of {MAX_BACKFILL_DAYS} days. "
                   "Break it into smaller requests.",
        )

    # Verify pipeline
    pipeline_row = await fetch_one(
        """
        SELECT id, schedule, definition FROM pipelines
        WHERE name = $1 AND status = 'active'
        ORDER BY version DESC LIMIT 1
        """,
        body.pipeline_name,
    )
    if not pipeline_row:
        raise HTTPException(status_code=404, detail=f"Pipeline '{body.pipeline_name}' not found")
    if not pipeline_row["schedule"]:
        raise HTTPException(
            status_code=422,
            detail=f"Pipeline '{body.pipeline_name}' has no schedule. "
                   "Use the manual trigger endpoint instead.",
        )

    import json
    raw = pipeline_row["definition"]
    if isinstance(raw, str):
        raw = json.loads(raw)
    pipeline_def = PipelineDefinition.model_validate(raw)
    schedule = pipeline_row["schedule"]
    pipeline_id = pipeline_row["id"]

    # Generate logical dates from the cron schedule
    cron = croniter(schedule, body.start_date - timedelta(seconds=1))
    logical_dates: List[datetime] = []
    while True:
        next_dt = cron.get_next(datetime).replace(tzinfo=timezone.utc)
        if next_dt > body.end_date:
            break
        logical_dates.append(next_dt)
        if len(logical_dates) >= MAX_RUNS_PER_REQUEST:
            raise HTTPException(
                status_code=422,
                detail=f"Backfill would create more than {MAX_RUNS_PER_REQUEST} runs. "
                       "Narrow the date range.",
            )

    if not logical_dates:
        return {
            "pipeline_name": body.pipeline_name,
            "runs_created": 0,
            "message": "No cron intervals found in the specified date range.",
        }

    # Create runs in batch
    created = 0
    skipped = 0

    for logical_date in logical_dates:
        async with transaction() as conn:
            run_row = await conn.fetchrow(
                """
                INSERT INTO pipeline_runs
                    (pipeline_id, pipeline_name, status, trigger_type, logical_date, run_config)
                VALUES ($1, $2, 'running', 'backfill', $3, $4)
                ON CONFLICT (pipeline_name, logical_date, trigger_type) DO NOTHING
                RETURNING id
                """,
                pipeline_id,
                body.pipeline_name,
                logical_date,
                json.dumps(body.run_config),
            )

            if not run_row:
                skipped += 1
                continue

            run_id = run_row["id"]
            created += 1

            for task in pipeline_def.tasks:
                await conn.execute(
                    "INSERT INTO task_runs (pipeline_run_id, task_name, status, attempt) VALUES ($1,$2,'pending',1)",
                    run_id, task.name,
                )
            for task in pipeline_def.tasks:
                for dep_name in task.depends_on:
                    await conn.execute(
                        """
                        INSERT INTO pipeline_run_dependencies (pipeline_run_id, task_name, depends_on_task)
                        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING
                        """,
                        run_id, task.name, dep_name,
                    )

    logger.info(
        "Backfill submitted",
        pipeline=body.pipeline_name,
        start=body.start_date.isoformat(),
        end=body.end_date.isoformat(),
        created=created,
        skipped=skipped,
    )

    return {
        "pipeline_name": body.pipeline_name,
        "start_date": body.start_date.isoformat(),
        "end_date": body.end_date.isoformat(),
        "runs_created": created,
        "runs_skipped_duplicate": skipped,
    }