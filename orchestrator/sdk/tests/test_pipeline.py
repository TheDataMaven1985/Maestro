"""
sdk/tests/test_pipeline.py
Unit tests for the Pipeline SDK.
Tests cover: normal DAG construction, cycle detection, duplicate task names,
invalid names, missing dependency references, and serialization.
"""
import pytest
from orchestrator_sdk import Pipeline, Task


# Happy path
def test_linear_pipeline():
    with Pipeline("test_linear", schedule="@daily") as p:
        t1 = Task("extract", image="img:v1", command=["run"])
        t2 = Task("transform", image="img:v1", command=["run"], depends_on=[t1])
        t3 = Task("load", image="img:v1", command=["run"], depends_on=[t2])

    defn = p.export()
    assert defn.name == "test_linear"
    assert len(defn.tasks) == 3
    assert defn.schedule == "0 0 * * *"   # @daily expanded

    # Check dependency serialization
    load_def = next(t for t in defn.tasks if t.name == "load")
    assert load_def.depends_on == ["transform"]


def test_fan_out_fan_in():
    """Diamond DAG: extract → [branch_a, branch_b] → merge"""
    with Pipeline("test_diamond") as p:
        extract  = Task("extract",  image="img:v1", command=["x"])
        branch_a = Task("branch_a", image="img:v1", command=["a"], depends_on=[extract])
        branch_b = Task("branch_b", image="img:v1", command=["b"], depends_on=[extract])
        merge    = Task("merge",    image="img:v1", command=["m"], depends_on=[branch_a, branch_b])

    defn = p.export()
    merge_def = next(t for t in defn.tasks if t.name == "merge")
    assert set(merge_def.depends_on) == {"branch_a", "branch_b"}


def test_topological_order_linear():
    with Pipeline("topo_linear") as p:
        t1 = Task("a", image="x", command=["x"])
        t2 = Task("b", image="x", command=["x"], depends_on=[t1])
        t3 = Task("c", image="x", command=["x"], depends_on=[t2])

    order = p.topological_order()
    assert order.index("a") < order.index("b") < order.index("c")


def test_arrow_operator_syntax():
    """Test that >> operator correctly wires dependencies."""
    with Pipeline("arrow_test") as p:
        t1 = Task("step1", image="x", command=["x"])
        t2 = Task("step2", image="x", command=["x"])
        t3 = Task("step3", image="x", command=["x"])
        t1 >> t2 >> t3   # step1 → step2 → step3

    assert t2.depends_on == [t1]
    assert t3.depends_on == [t2]


def test_cron_aliases():
    schedules = {
        "@hourly":  "0 * * * *",
        "@daily":   "0 0 * * *",
        "@weekly":  "0 0 * * 0",
        "@monthly": "0 0 1 * *",
    }
    for alias, expected in schedules.items():
        with Pipeline(f"test_{alias.strip('@')}", schedule=alias) as p:
            Task("t1", image="x", command=["x"])
        assert p.schedule == expected


def test_resource_defaults():
    with Pipeline("resource_test") as p:
        t = Task("task1", image="x", command=["x"])
    defn = p.export()
    task_def = defn.tasks[0]
    assert task_def.resources.cpu_request == "100m"
    assert task_def.resources.memory_limit == "512Mi"


def test_retry_configuration():
    with Pipeline("retry_test") as p:
        Task("flaky", image="x", command=["x"], retries=3, retry_delay_seconds=120)
    defn = p.export()
    task_def = defn.tasks[0]
    assert task_def.retries == 3
    assert task_def.retry_delay_seconds == 120


# Error cases
def test_cycle_detection():
    """A → B → C → A should raise ValueError."""
    with pytest.raises(ValueError, match="cycle"):
        with Pipeline("cyclic") as p:
            a = Task("a", image="x", command=["x"])
            b = Task("b", image="x", command=["x"], depends_on=[a])
            c = Task("c", image="x", command=["x"])
            # Manually inject cycle (normally the SDK prevents this at definition time)
            a.depends_on = [c]
            c.depends_on = [b]  # c → b → a → c


def test_duplicate_task_name():
    with pytest.raises(ValueError, match="Duplicate task name"):
        with Pipeline("dup_test") as p:
            Task("extract", image="x", command=["x"])
            Task("extract", image="x", command=["x"])   # duplicate


def test_invalid_pipeline_name():
    with pytest.raises(ValueError, match="lowercase alphanumeric"):
        Pipeline("My Pipeline!")   # spaces and uppercase


def test_invalid_task_name():
    with Pipeline("name_test") as p:
        with pytest.raises(ValueError, match="lowercase alphanumeric"):
            Task("My Task", image="x", command=["x"])


def test_empty_pipeline():
    with pytest.raises(ValueError, match="no tasks"):
        with Pipeline("empty") as p:
            pass   # no tasks


def test_invalid_cron():
    with pytest.raises(ValueError, match="Invalid cron"):
        Pipeline("bad_cron", schedule="not-a-cron")


def test_negative_retries():
    with Pipeline("neg_retry") as p:
        with pytest.raises(ValueError, match="retries must be"):
            Task("t", image="x", command=["x"], retries=-1)


# Serialization round-trip
def test_export_round_trip():
    """Exported definition should deserialize back to identical data."""
    from common.models import PipelineDefinition

    with Pipeline("roundtrip", description="Test", schedule="@daily", tags=["test"]) as p:
        t1 = Task("a", image="img:1", command=["python", "a.py"], retries=2, env={"K": "V"})
        t2 = Task("b", image="img:1", command=["python", "b.py"], depends_on=[t1])

    defn = p.export()
    serialized = defn.model_dump_json()
    restored = PipelineDefinition.model_validate_json(serialized)

    assert restored.name == "roundtrip"
    assert len(restored.tasks) == 2
    task_a = next(t for t in restored.tasks if t.name == "a")
    assert task_a.retries == 2
    assert task_a.env == {"K": "V"}