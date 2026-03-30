"""
sdk/orchestrator_sdk/pipeline.py

The developer-facing SDK for defining pipelines as DAGs.

Usage:
    from orchestrator_sdk import Pipeline, Task

    def extract_data(**ctx): ...
    def transform_data(**ctx): ...
    def load_data(**ctx): ...

    with Pipeline("daily_sales", schedule="0 6 * * *") as p:
        extract = Task("extract", image="myteam/etl:v1", command=["python", "extract.py"])
        transform = Task("transform", image="myteam/etl:v1", command=["python", "transform.py"],
                         depends_on=[extract])
        load = Task("load", image="myteam/etl:v1", command=["python", "load.py"],
                    depends_on=[transform])

    # Export the definition for registration
    definition = p.export()
"""
from __future__ import annotations

import collections
import re
from typing import Any, Dict, List, Optional

from common.models import (
    PipelineDefinition,
    ResourceRequirements,
    TaskDefinition,
)

CRON_RE = re.compile(
    r"^(\*|[0-9,\-\*/]+)\s+"  # minute
    r"(\*|[0-9,\-\*/]+)\s+"  # hour
    r"(\*|[0-9,\-\*/]+)\s+"  # day-of-month
    r"(\*|[0-9,\-\*/]+)\s+"  # month
    r"(\*|[0-9,\-\*/]+)$"    # day-of-week
)


class Task:
    """
    Represents a single unit of work in a pipeline DAG.

    Each task maps to exactly one Kubernetes Job at runtime.
    Tasks are registered into the active Pipeline context automatically.
    """

    def __init__(
        self,
        name: str,
        *,
        image: str = "orchestrator/task-runner:latest",
        command: Optional[List[str]] = None,
        env: Optional[Dict[str, str]] = None,
        depends_on: Optional[List["Task"]] = None,
        retries: int = 0,
        retry_delay_seconds: int = 30,
        timeout_seconds: Optional[int] = None,
        cpu_request: str = "100m",
        cpu_limit: str = "500m",
        memory_request: str = "128Mi",
        memory_limit: str = "512Mi",
    ) -> None:
        if not re.match(r"^[a-z][a-z0-9_-]*$", name):
            raise ValueError(
                f"Task name '{name}' must be lowercase alphanumeric with hyphens/underscores, "
                "starting with a letter."
            )
        if retries < 0:
            raise ValueError("retries must be >= 0")

        self.name = name
        self.image = image
        self.command = command or []
        self.env = env or {}
        self.depends_on: List[Task] = depends_on or []
        self.retries = retries
        self.retry_delay_seconds = retry_delay_seconds
        self.timeout_seconds = timeout_seconds
        self.resources = ResourceRequirements(
            cpu_request=cpu_request,
            cpu_limit=cpu_limit,
            memory_request=memory_request,
            memory_limit=memory_limit,
        )

        # Auto-register into active pipeline context
        ctx = Pipeline.get_active()
        if ctx is not None:
            ctx._register_task(self)

    def __rshift__(self, other: "Task") -> "Task":
        """Syntactic sugar: extract >> transform >> load"""
        other.depends_on.append(self)
        return other

    def to_definition(self) -> TaskDefinition:
        return TaskDefinition(
            name=self.name,
            image=self.image,
            command=self.command,
            env=self.env,
            retries=self.retries,
            retry_delay_seconds=self.retry_delay_seconds,
            timeout_seconds=self.timeout_seconds,
            depends_on=[t.name for t in self.depends_on],
            resources=self.resources,
        )

    def __repr__(self) -> str:
        deps = [t.name for t in self.depends_on]
        return f"Task(name={self.name!r}, depends_on={deps})"


class Pipeline:
    """
    Context manager that collects Task objects and validates the DAG.

    Example:
        with Pipeline("my_pipeline", schedule="@daily") as p:
            t1 = Task("step_1", ...)
            t2 = Task("step_2", ..., depends_on=[t1])
        definition = p.export()
    """

    _active_stack: List["Pipeline"] = []

    def __init__(
        self,
        name: str,
        *,
        description: str = "",
        schedule: Optional[str] = None,
        default_args: Optional[Dict[str, Any]] = None,
        tags: Optional[List[str]] = None,
    ) -> None:
        if not re.match(r"^[a-z][a-z0-9_-]*$", name):
            raise ValueError(
                f"Pipeline name '{name}' must be lowercase alphanumeric with hyphens/underscores."
            )
        if schedule is not None:
            schedule = self._normalize_schedule(schedule)

        self.name = name
        self.description = description
        self.schedule = schedule
        self.default_args = default_args or {}
        self.tags = tags or []
        self._tasks: Dict[str, Task] = {}


    # Context manager

    def __enter__(self) -> "Pipeline":
        Pipeline._active_stack.append(self)
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        Pipeline._active_stack.pop()
        if exc_type is None:
            self._validate()

    @classmethod
    def get_active(cls) -> Optional["Pipeline"]:
        return cls._active_stack[-1] if cls._active_stack else None

    # Task registration

    def _register_task(self, task: Task) -> None:
        if task.name in self._tasks:
            raise ValueError(
                f"Duplicate task name '{task.name}' in pipeline '{self.name}'."
            )
        self._tasks[task.name] = task


    # DAG validation (topological sort + cycle detection)

    def _validate(self) -> None:
        """Validate the DAG: no cycles, all dependencies exist."""
        if not self._tasks:
            raise ValueError(f"Pipeline '{self.name}' has no tasks defined.")

        # Ensure all dependency references are registered tasks
        for task in self._tasks.values():
            for dep in task.depends_on:
                if dep.name not in self._tasks:
                    raise ValueError(
                        f"Task '{task.name}' depends on '{dep.name}' "
                        f"which is not registered in pipeline '{self.name}'."
                    )

        # Kahn's algorithm — detect cycles
        in_degree: Dict[str, int] = {name: 0 for name in self._tasks}
        for task in self._tasks.values():
            for dep in task.depends_on:
                in_degree[task.name] += 1

        queue = collections.deque(
            name for name, degree in in_degree.items() if degree == 0
        )
        visited = 0
        while queue:
            node = queue.popleft()
            visited += 1
            for task in self._tasks.values():
                if any(d.name == node for d in task.depends_on):
                    in_degree[task.name] -= 1
                    if in_degree[task.name] == 0:
                        queue.append(task.name)

        if visited != len(self._tasks):
            raise ValueError(
                f"Pipeline '{self.name}' contains a cycle. "
                "Cycles are not allowed in DAG pipelines."
            )

    def topological_order(self) -> List[str]:
        """Return task names in a valid execution order."""
        in_degree: Dict[str, int] = {name: 0 for name in self._tasks}
        for task in self._tasks.values():
            for dep in task.depends_on:
                in_degree[task.name] += 1

        queue = collections.deque(
            sorted(name for name, degree in in_degree.items() if degree == 0)
        )
        order: List[str] = []
        while queue:
            node = queue.popleft()
            order.append(node)
            dependents = sorted(
                t.name for t in self._tasks.values()
                if any(d.name == node for d in t.depends_on)
            )
            for dep_name in dependents:
                in_degree[dep_name] -= 1
                if in_degree[dep_name] == 0:
                    queue.append(dep_name)
        return order


    # Serialization

    def export(self) -> PipelineDefinition:
        """Export the validated pipeline definition for API registration."""
        return PipelineDefinition(
            name=self.name,
            description=self.description,
            schedule=self.schedule,
            tasks=[task.to_definition() for task in self._tasks.values()],
            default_args=self.default_args,
            tags=self.tags,
        )


    # Helpers

    @staticmethod
    def _normalize_schedule(schedule: str) -> str:
        """Expand shorthand schedule aliases."""
        aliases = {
            "@hourly":  "0 * * * *",
            "@daily":   "0 0 * * *",
            "@weekly":  "0 0 * * 0",
            "@monthly": "0 0 1 * *",
            "@yearly":  "0 0 1 1 *",
        }
        resolved = aliases.get(schedule, schedule)
        if not CRON_RE.match(resolved):
            raise ValueError(
                f"Invalid cron expression: '{schedule}'. "
                "Use standard 5-field cron syntax or @daily/@hourly etc."
            )
        return resolved

    def __repr__(self) -> str:
        return (
            f"Pipeline(name={self.name!r}, tasks={list(self._tasks.keys())}, "
            f"schedule={self.schedule!r})"
        )