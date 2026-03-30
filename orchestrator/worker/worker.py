"""
worker/worker.py

The Orchestrator Worker Service.

Responsibilities:
  1. Dequeue TaskMessage objects from Redis.
  2. Launch a Kubernetes Job for each task.
  3. Poll the K8s Job for completion.
  4. Stream/store task logs.
  5. Update task_run status in PostgreSQL.
  6. Handle failures: mark as failed, let the scheduler handle retry logic.

Concurrency model:
  - The worker runs a fixed-size asyncio task pool (concurrency setting).
  - Each slot picks up one task, launches the K8s Job, awaits completion.
  - No external coordination needed — Redis queue handles distribution.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional
from uuid import UUID

from kubernetes_asyncio import client, config, watch
from kubernetes_asyncio.client import ApiException

from common.database import create_pool, close_pool, fetch_one
from common.models import TaskMessage, TaskStatus
from common.observability import (
    configure_logging, get_logger, start_metrics_server,
    TASK_RUNS_TOTAL, TASK_RUN_DURATION_SECONDS,
    WORKER_JOBS_LAUNCHED_TOTAL, WORKER_ERRORS_TOTAL,
    INFLIGHT_TASKS,
)
from common.queue import TaskQueue
from common.settings import WorkerSettings

logger = get_logger(__name__)


class Worker:
    def __init__(self, settings: WorkerSettings) -> None:
        self.settings = settings
        self.queue = TaskQueue(settings.redis_url)
        self._semaphore = asyncio.Semaphore(settings.concurrency)
        self._running = False
        self._k8s_available = False
        self._k8s_batch: Optional[client.BatchV1Api] = None
        self._k8s_core: Optional[client.CoreV1Api] = None


    # Lifecycle

    async def start(self) -> None:
        self._running = True
        await create_pool(self.settings.database_url)
        await self.queue.connect()
        await self._init_kubernetes()
        logger.info("Worker started", concurrency=self.settings.concurrency)
        await self._loop()

    async def stop(self) -> None:
        self._running = False

    async def _init_kubernetes(self) -> None:
        try:
            if self.settings.kube_in_cluster:
                await config.load_incluster_config()
                logger.info("Loaded in-cluster Kubernetes config")
            else:
                await config.load_kube_config(config_file=self.settings.kube_config_path)
                logger.info("Loaded local Kubernetes config")
            self._k8s_batch = client.BatchV1Api()
            self._k8s_core = client.CoreV1Api()
            self._k8s_available = True
        except Exception as exc:
            logger.warning(
                "Kubernetes not available — worker will dequeue tasks but cannot launch jobs",
                error=str(exc),
            )
            self._k8s_available = False


    # Main dequeue loop

    async def _loop(self) -> None:
        while self._running:
            async with self._semaphore:
                message = await self.queue.dequeue(timeout=5)
                if message is None:
                    continue
                # Release semaphore after launch, not after completion
                asyncio.create_task(self._process_task(message))


    # Task processing

    async def _process_task(self, message: TaskMessage) -> None:
        INFLIGHT_TASKS.inc()
        job_name = self._make_job_name(message)
        start_time = datetime.now(timezone.utc)

        logger.info(
            "Processing task",
            task=message.task_name,
            run_id=str(message.pipeline_run_id),
            attempt=message.attempt,
            job_name=job_name,
        )

        try:
            await self._update_task_status(
                message.task_run_id,
                TaskStatus.RUNNING,
                started_at=start_time,
                kubernetes_job_name=job_name,
            )
            await self.queue.mark_inflight(job_name, message)

            if not self._k8s_available:
                await self._update_task_status(
                    message.task_run_id,
                    TaskStatus.FAILED,
                    finished_at=datetime.now(timezone.utc),
                    error_message="Kubernetes not available on this worker",
                )
                logger.warning("Task failed — no Kubernetes cluster", task=message.task_name)
                return

            # Launch the K8s Job
            await self._launch_k8s_job(message, job_name)
            WORKER_JOBS_LAUNCHED_TOTAL.labels(
                pipeline_name=message.pipeline_name,
                task_name=message.task_name,
            ).inc()

            # Poll until completion
            succeeded = await self._wait_for_job(job_name)
            finished_at = datetime.now(timezone.utc)
            duration = (finished_at - start_time).total_seconds()

            # Capture logs
            log_url = await self._capture_logs(message, job_name)

            if succeeded:
                await self._update_task_status(
                    message.task_run_id,
                    TaskStatus.SUCCESS,
                    finished_at=finished_at,
                    log_url=log_url,
                )
                TASK_RUNS_TOTAL.labels(
                    pipeline_name=message.pipeline_name,
                    task_name=message.task_name,
                    status="success",
                ).inc()
                TASK_RUN_DURATION_SECONDS.labels(
                    pipeline_name=message.pipeline_name,
                    task_name=message.task_name,
                ).observe(duration)
                logger.info("Task succeeded", task=message.task_name, duration_s=round(duration, 2))
            else:
                await self._update_task_status(
                    message.task_run_id,
                    TaskStatus.FAILED,
                    finished_at=finished_at,
                    log_url=log_url,
                    error_message="Kubernetes Job failed. Check logs for details.",
                )
                TASK_RUNS_TOTAL.labels(
                    pipeline_name=message.pipeline_name,
                    task_name=message.task_name,
                    status="failed",
                ).inc()
                logger.warning("Task failed", task=message.task_name, job_name=job_name)

        except Exception as exc:
            WORKER_ERRORS_TOTAL.labels(error_type=type(exc).__name__).inc()
            logger.exception("Unexpected worker error", task=message.task_name, error=str(exc))
            await self._update_task_status(
                message.task_run_id,
                TaskStatus.FAILED,
                finished_at=datetime.now(timezone.utc),
                error_message=str(exc),
            )
        finally:
            await self.queue.clear_inflight(job_name)
            INFLIGHT_TASKS.dec()
            # Best-effort Job cleanup (leave for debugging on failure)
            await self._cleanup_job(job_name, on_success_only=True)


    # Kubernetes Job management

    def _make_job_name(self, message: TaskMessage) -> str:
        run_short = str(message.pipeline_run_id).split("-")[0]
        return f"orch-{run_short}-{message.task_name.replace('_', '-')}-{message.attempt}"

    def _build_job_manifest(self, message: TaskMessage, job_name: str) -> client.V1Job:
        task = message.task_definition

        env_vars = [
            client.V1EnvVar(name="ORCHESTRATOR_PIPELINE_NAME", value=message.pipeline_name),
            client.V1EnvVar(name="ORCHESTRATOR_TASK_NAME", value=message.task_name),
            client.V1EnvVar(name="ORCHESTRATOR_RUN_ID", value=str(message.pipeline_run_id)),
            client.V1EnvVar(name="ORCHESTRATOR_TASK_RUN_ID", value=str(message.task_run_id)),
            client.V1EnvVar(name="ORCHESTRATOR_LOGICAL_DATE", value=message.logical_date.isoformat()),
            client.V1EnvVar(name="ORCHESTRATOR_ATTEMPT", value=str(message.attempt)),
        ] + [
            client.V1EnvVar(name=k, value=v) for k, v in task.env.items()
        ]

        resources = client.V1ResourceRequirements(
            requests={
                "cpu": task.resources.cpu_request,
                "memory": task.resources.memory_request,
            },
            limits={
                "cpu": task.resources.cpu_limit,
                "memory": task.resources.memory_limit,
            },
        )

        container = client.V1Container(
            name="task",
            image=task.image,
            command=task.command if task.command else None,
            env=env_vars,
            resources=resources,
            image_pull_policy="IfNotPresent",
        )

        pod_spec = client.V1PodSpec(
            restart_policy="Never",
            containers=[container],
            service_account_name="orchestrator-task-runner",
            automount_service_account_token=False,
        )

        pod_template = client.V1PodTemplateSpec(
            metadata=client.V1ObjectMeta(
                labels={
                    "app": "orchestrator-task",
                    "pipeline": message.pipeline_name,
                    "task": message.task_name,
                }
            ),
            spec=pod_spec,
        )

        job_spec = client.V1JobSpec(
            template=pod_template,
            backoff_limit=0,              # Worker handles retries, not K8s
            ttl_seconds_after_finished=3600,  # Auto-cleanup after 1h
            active_deadline_seconds=task.timeout_seconds,
        )

        return client.V1Job(
            api_version="batch/v1",
            kind="Job",
            metadata=client.V1ObjectMeta(
                name=job_name,
                namespace=self.settings.kube_namespace,
                labels={
                    "managed-by": "orchestrator",
                    "pipeline": message.pipeline_name,
                },
            ),
            spec=job_spec,
        )

    async def _launch_k8s_job(self, message: TaskMessage, job_name: str) -> None:
        manifest = self._build_job_manifest(message, job_name)
        await self._k8s_batch.create_namespaced_job(
            namespace=self.settings.kube_namespace,
            body=manifest,
        )
        logger.debug("Kubernetes Job created", job_name=job_name)

    async def _wait_for_job(self, job_name: str) -> bool:
        """
        Poll the K8s Job until it succeeds or fails.
        Returns True on success, False on failure.
        """
        poll_interval = self.settings.job_poll_interval_seconds
        while True:
            try:
                job = await self._k8s_batch.read_namespaced_job(
                    name=job_name,
                    namespace=self.settings.kube_namespace,
                )
            except ApiException as e:
                if e.status == 404:
                    logger.warning("Job not found — may have been deleted", job_name=job_name)
                    return False
                raise

            conditions = job.status.conditions or []
            for cond in conditions:
                if cond.type == "Complete" and cond.status == "True":
                    return True
                if cond.type == "Failed" and cond.status == "True":
                    return False

            await asyncio.sleep(poll_interval)

    async def _capture_logs(self, message: TaskMessage, job_name: str) -> Optional[str]:
        """Retrieve pod logs for the job. Stores to S3 if configured."""
        try:
            pod_list = await self._k8s_core.list_namespaced_pod(
                namespace=self.settings.kube_namespace,
                label_selector=f"job-name={job_name}",
            )
            if not pod_list.items:
                return None
            pod_name = pod_list.items[0].metadata.name
            logs = await self._k8s_core.read_namespaced_pod_log(
                name=pod_name,
                namespace=self.settings.kube_namespace,
                tail_lines=1000,
            )
            # TODO: upload to S3/GCS bucket if self.settings.log_bucket
            # For now return a placeholder reference
            return f"k8s://pod/{pod_name}"
        except Exception as exc:
            logger.warning("Failed to capture logs", job_name=job_name, error=str(exc))
            return None

    async def _cleanup_job(self, job_name: str, on_success_only: bool = False) -> None:
        try:
            job = await self._k8s_batch.read_namespaced_job(
                name=job_name, namespace=self.settings.kube_namespace
            )
            if on_success_only:
                conds = job.status.conditions or []
                if not any(c.type == "Complete" and c.status == "True" for c in conds):
                    return  # Don't clean up failed jobs (leave for debugging)
            await self._k8s_batch.delete_namespaced_job(
                name=job_name,
                namespace=self.settings.kube_namespace,
                body=client.V1DeleteOptions(propagation_policy="Foreground"),
            )
        except Exception:
            pass  # Best effort


    # Database helpers

    async def _update_task_status(
        self,
        task_run_id: UUID,
        status: TaskStatus,
        started_at: Optional[datetime] = None,
        finished_at: Optional[datetime] = None,
        log_url: Optional[str] = None,
        kubernetes_job_name: Optional[str] = None,
        error_message: Optional[str] = None,
    ) -> None:
        await fetch_one(
            """
            UPDATE task_runs
            SET status = $1,
                started_at = COALESCE($2, started_at),
                finished_at = COALESCE($3, finished_at),
                log_url = COALESCE($4, log_url),
                kubernetes_job_name = COALESCE($5, kubernetes_job_name),
                error_message = COALESCE($6, error_message)
            WHERE id = $7
            """,
            status.value, started_at, finished_at, log_url,
            kubernetes_job_name, error_message, task_run_id,
        )



# Entry point

async def main() -> None:
    settings = WorkerSettings()
    configure_logging("worker", log_level=settings.log_level, json_logs=settings.json_logs)
    start_metrics_server(port=settings.metrics_port)

    worker = Worker(settings)

    import signal
    loop = asyncio.get_event_loop()

    def _shutdown(sig: signal.Signals) -> None:
        logger.info("Shutting down worker", signal=sig.name)
        asyncio.create_task(worker.stop())

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _shutdown, sig)

    await worker.start()


if __name__ == "__main__":
    asyncio.run(main())