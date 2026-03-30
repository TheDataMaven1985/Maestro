"""
api/routers/runs.py
Pipeline run trigger, listing, and status endpoints.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import List
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, status

from common.database import fetch_all, fetch_one, transaction
from common.models import (
    PaginatedResponse,
    RunResponse,
    RunStatus,
    TaskRunRow,
    TaskStatus,
    TriggerRunRequest,
    TriggerType,
)
from common.observability import get_logger, PIPELINE_RUNS_TOTAL

logger = get_logger(__name__)
router = APIRouter()


@router.post(
    "/trigger",
    response_model=RunResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Manually trigger a pipeline run",
)
async def trigger_run(request: Request, body: TriggerRunRequest) -> RunResponse:
    """
    Manually trigger a pipeline run.
    The logical_date defaults to now if not specified.
    The API creates the run directly (bypasses the scheduler for manual triggers).
    """
    logical_date = body.logical_date or datetime.now(timezone.utc)

    # Verify pipeline exists
    pipeline_row = await fetch_one(
        "SELECT id, definition FROM pipelines WHERE name = $1 AND status = 'active' ORDER BY version DESC LIMIT 1",
        body.pipeline_name,
    )
    if not pipeline_row:
        raise HTTPException(status_code=404, detail=f"Pipeline '{body.pipeline_name}' not found")

    from common.models import PipelineDefinition
    import json
    definition_raw = pipeline_row["definition"]
    if isinstance(definition_raw, str):
        definition_raw = json.loads(definition_raw)
    pipeline_def = PipelineDefinition.model_validate(definition_raw)

    async with transaction() as conn:
        run_row = await conn.fetchrow(
            """
            INSERT INTO pipeline_runs
                (pipeline_id, pipeline_name, status, trigger_type, logical_date, run_config)
            VALUES ($1, $2, 'running', $3, $4, $5)
            RETURNING id, pipeline_name, status, trigger_type, logical_date, started_at,
                      finished_at, created_at
            """,
            pipeline_row["id"],
            body.pipeline_name,
            body.trigger_type.value,
            logical_date,
            json.dumps(body.run_config),
        )
        run_id = run_row["id"]

        # Create task runs and dependency edges
        for task in pipeline_def.tasks:
            await conn.execute(
                "INSERT INTO task_runs (pipeline_run_id, task_name, status, attempt) VALUES ($1, $2, 'pending', 1)",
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

    PIPELINE_RUNS_TOTAL.labels(
        pipeline_name=body.pipeline_name,
        status="running",
        trigger_type=body.trigger_type.value,
    ).inc()

    logger.info(
        "Manual run triggered",
        pipeline=body.pipeline_name,
        run_id=str(run_id),
        logical_date=logical_date.isoformat(),
    )

    return await _get_run_response(run_id)


@router.get("/", response_model=PaginatedResponse, summary="List pipeline runs")
async def list_runs(
    pipeline_name: str | None = None,
    status: str | None = None,
    page: int = 1,
    page_size: int = 50,
) -> PaginatedResponse:
    offset = (page - 1) * page_size
    conditions = ["1=1"]
    params = []
    idx = 1

    if pipeline_name:
        conditions.append(f"pipeline_name = ${idx}")
        params.append(pipeline_name)
        idx += 1
    if status:
        conditions.append(f"pr.status = ${idx}")
        params.append(status)
        idx += 1

    where = " AND ".join(conditions)
    params += [page_size, offset]

    rows = await fetch_all(
        f"""
        SELECT id, pipeline_name, status, trigger_type, logical_date,
               started_at, finished_at, created_at
        FROM pipeline_runs pr
        WHERE {where}
        ORDER BY created_at DESC
        LIMIT ${idx} OFFSET ${idx+1}
        """,
        *params,
    )
    count_row = await fetch_one(
        f"SELECT COUNT(*) AS cnt FROM pipeline_runs pr WHERE {where}",
        *params[:-2],
    )

    items = [
        RunResponse(
            id=r["id"],
            pipeline_name=r["pipeline_name"],
            status=RunStatus(r["status"]),
            trigger_type=TriggerType(r["trigger_type"]),
            logical_date=r["logical_date"],
            started_at=r["started_at"],
            finished_at=r["finished_at"],
            created_at=r["created_at"],
        )
        for r in rows
    ]
    return PaginatedResponse(items=items, total=count_row["cnt"], page=page, page_size=page_size)


@router.get("/{run_id}", response_model=RunResponse, summary="Get detailed run status")
async def get_run(run_id: UUID) -> RunResponse:
    return await _get_run_response(run_id)


@router.post("/{run_id}/cancel", status_code=status.HTTP_202_ACCEPTED, summary="Cancel a run")
async def cancel_run(run_id: UUID) -> dict:
    row = await fetch_one(
        "SELECT status FROM pipeline_runs WHERE id = $1", run_id
    )
    if not row:
        raise HTTPException(status_code=404, detail="Run not found")
    if row["status"] not in ("pending", "running"):
        raise HTTPException(status_code=409, detail=f"Cannot cancel a run in status '{row['status']}'")

    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    await fetch_one(
        "UPDATE pipeline_runs SET status = 'cancelled', finished_at = $1 WHERE id = $2",
        now, run_id,
    )
    await fetch_one(
        """
        UPDATE task_runs SET status = 'skipped'
        WHERE pipeline_run_id = $1 AND status IN ('pending', 'queued')
        """,
        run_id,
    )
    logger.info("Run cancelled", run_id=str(run_id))
    return {"run_id": str(run_id), "status": "cancelled"}


# Internal helper

async def _get_run_response(run_id: UUID) -> RunResponse:
    row = await fetch_one(
        """
        SELECT id, pipeline_name, status, trigger_type, logical_date,
               started_at, finished_at, created_at
        FROM pipeline_runs WHERE id = $1
        """,
        run_id,
    )
    if not row:
        raise HTTPException(status_code=404, detail="Run not found")

    task_rows = await fetch_all(
        """
        SELECT DISTINCT ON (task_name)
            id, pipeline_run_id, task_name, status, attempt,
            started_at, finished_at, log_url, kubernetes_job_name, error_message, created_at
        FROM task_runs
        WHERE pipeline_run_id = $1
        ORDER BY task_name, attempt DESC
        """,
        run_id,
    )

    task_runs = [
        TaskRunRow(
            id=tr["id"],
            pipeline_run_id=tr["pipeline_run_id"],
            task_name=tr["task_name"],
            status=TaskStatus(tr["status"]),
            attempt=tr["attempt"],
            started_at=tr["started_at"],
            finished_at=tr["finished_at"],
            log_url=tr["log_url"],
            kubernetes_job_name=tr["kubernetes_job_name"],
            error_message=tr["error_message"],
            created_at=tr["created_at"],
        )
        for tr in task_rows
    ]

    return RunResponse(
        id=row["id"],
        pipeline_name=row["pipeline_name"],
        status=RunStatus(row["status"]),
        trigger_type=TriggerType(row["trigger_type"]),
        logical_date=row["logical_date"],
        started_at=row["started_at"],
        finished_at=row["finished_at"],
        created_at=row["created_at"],
        task_runs=task_runs,
    )