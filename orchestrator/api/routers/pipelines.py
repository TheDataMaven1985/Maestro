"""
api/routers/pipelines.py
Pipeline registration and listing endpoints.
"""
from __future__ import annotations

import json
from typing import List
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, status

from common.database import fetch_all, fetch_one, transaction
from common.models import (
    PipelineResponse,
    PipelineStatus,
    RegisterPipelineRequest,
    PaginatedResponse,
)
from common.observability import get_logger

logger = get_logger(__name__)
router = APIRouter()


@router.post(
    "/",
    response_model=PipelineResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register or update a pipeline",
)
async def register_pipeline(body: RegisterPipelineRequest) -> PipelineResponse:
    """
    Register a new pipeline or update an existing one.

    If a pipeline with the same name already exists, a new version is created
    and the old version is archived. This provides a full version history.
    """
    definition = body.definition

    # Determine next version
    existing = await fetch_one(
        "SELECT MAX(version) AS max_version FROM pipelines WHERE name = $1",
        definition.name,
    )
    next_version = (existing["max_version"] or 0) + 1

    async with transaction() as conn:
        # Archive the current active version
        await conn.execute(
            "UPDATE pipelines SET status = 'archived' WHERE name = $1 AND status = 'active'",
            definition.name,
        )
        # Insert new version
        row = await conn.fetchrow(
            """
            INSERT INTO pipelines (name, description, schedule, definition, status, version)
            VALUES ($1, $2, $3, $4, 'active', $5)
            RETURNING id, name, description, schedule, status, version, created_at, updated_at
            """,
            definition.name,
            definition.description,
            definition.schedule,
            json.dumps(definition.model_dump(mode="json")),
            next_version,
        )

    logger.info(
        "Pipeline registered",
        pipeline=definition.name,
        version=next_version,
        schedule=definition.schedule,
    )

    return PipelineResponse(
        id=row["id"],
        name=row["name"],
        description=row["description"],
        schedule=row["schedule"],
        status=PipelineStatus(row["status"]),
        version=row["version"],
        created_at=row["created_at"],
    )


@router.get("/", response_model=PaginatedResponse, summary="List all active pipelines")
async def list_pipelines(page: int = 1, page_size: int = 50) -> PaginatedResponse:
    offset = (page - 1) * page_size
    rows = await fetch_all(
        """
        SELECT DISTINCT ON (name)
            id, name, description, schedule, status, version, created_at, updated_at
        FROM pipelines
        WHERE status = 'active'
        ORDER BY name, version DESC
        LIMIT $1 OFFSET $2
        """,
        page_size, offset,
    )
    total_row = await fetch_one(
        "SELECT COUNT(DISTINCT name) AS cnt FROM pipelines WHERE status = 'active'"
    )
    items = [
        PipelineResponse(
            id=r["id"],
            name=r["name"],
            description=r["description"],
            schedule=r["schedule"],
            status=PipelineStatus(r["status"]),
            version=r["version"],
            created_at=r["created_at"],
        )
        for r in rows
    ]
    return PaginatedResponse(items=items, total=total_row["cnt"], page=page, page_size=page_size)


@router.get("/{name}", response_model=PipelineResponse, summary="Get pipeline by name")
async def get_pipeline(name: str) -> PipelineResponse:
    row = await fetch_one(
        """
        SELECT id, name, description, schedule, status, version, created_at, updated_at
        FROM pipelines WHERE name = $1 AND status = 'active'
        ORDER BY version DESC LIMIT 1
        """,
        name,
    )
    if not row:
        raise HTTPException(status_code=404, detail=f"Pipeline '{name}' not found")
    return PipelineResponse(
        id=row["id"],
        name=row["name"],
        description=row["description"],
        schedule=row["schedule"],
        status=PipelineStatus(row["status"]),
        version=row["version"],
        created_at=row["created_at"],
    )


@router.delete("/{name}", status_code=status.HTTP_200_OK, summary="Pause a pipeline")
async def pause_pipeline(name: str) -> dict:
    """Pausing prevents the scheduler from creating new runs. Existing runs are unaffected."""
    result = await fetch_one(
        "UPDATE pipelines SET status = 'paused' WHERE name = $1 AND status = 'active' RETURNING id",
        name,
    )
    if not result:
        raise HTTPException(status_code=404, detail=f"Pipeline '{name}' not found or already paused")
    logger.info("Pipeline paused", pipeline=name)
    return {"name": name, "status": "paused"}