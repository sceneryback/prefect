from copy import deepcopy
from typing import Any
from uuid import uuid4

import pytest

from prefect.client.orchestration import PrefectClient
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.workers.base import BaseJobConfiguration


class ManifestConfiguration(BaseJobConfiguration):
    job_manifest: dict[str, Any]


@pytest.fixture
def template() -> dict[str, Any]:
    return {
        "job_configuration": {
            "job_manifest": {
                "volumes": "{{ volumes }}",
                "volumeMounts": "{{ mounts }}",
                "args": "{{ args }}",
                "resources": "{{ resources }}",
                "command": "{{ command }}",
            }
        },
        "variables": {
            "properties": {
                "volumes": {
                    "type": "array",
                    "default": [{"name": "shared", "emptyDir": {}}],
                    "x-prefect-merge": {"strategy": "merge_by_key", "key": "name"},
                },
                "mounts": {
                    "type": "array",
                    "default": [{"name": "shared", "mountPath": "/shared"}],
                    "x-prefect-merge": {"strategy": "merge_by_key", "key": "mountPath"},
                },
                "args": {
                    "type": "array",
                    "default": ["pool"],
                    "x-prefect-merge": {"strategy": "append"},
                },
                "resources": {
                    "type": "object",
                    "default": {"limits": {"cpu": "1", "memory": "1Gi"}},
                    "x-prefect-merge": {"strategy": "deep_merge"},
                },
                "command": {"type": "array", "default": ["old"]},
            }
        },
    }


async def test_merge_template_and_overrides(
    template: dict[str, Any], prefect_client: PrefectClient
):
    original = deepcopy(template)
    overrides = {
        "volumes": [{"name": "data", "emptyDir": {}}],
        "mounts": [{"name": "data", "mountPath": "/shared"}],
        "args": ["user"],
        "resources.limits.cpu": "2",
        "command": ["new"],
    }
    config = await ManifestConfiguration.from_template_and_values(
        template, overrides, client=prefect_client
    )
    assert config.job_manifest == {
        "volumes": [
            {"name": "shared", "emptyDir": {}},
            {"name": "data", "emptyDir": {}},
        ],
        "volumeMounts": overrides["mounts"],
        "args": ["pool", "user"],
        "resources": {"limits": {"cpu": "2", "memory": "1Gi"}},
        "command": ["new"],
    }
    assert template == original


@pytest.mark.parametrize("clear", [False, True])
async def test_merge_from_pool_through_flow_run(
    template: dict[str, Any], prefect_client: PrefectClient, clear: bool
):
    flow_id = await prefect_client.create_flow_from_name("merge-variables")
    pool = await prefect_client.create_work_pool(
        WorkPoolCreate(
            name=f"test-{uuid4()}", type="kubernetes", base_job_template=template
        )
    )
    assert pool.base_job_template == template
    data = {"name": "data", "emptyDir": {}}
    pvc = {"name": "data", "persistentVolumeClaim": {"claimName": "pvc"}}
    deployment_id = await prefect_client.create_deployment(
        name=pool.name,
        work_pool_name=pool.name,
        flow_id=flow_id,
        job_variables={
            "volumes": [] if clear else [data],
            "args": [] if clear else ["deployment"],
            "resources": {"limits": {"memory": "4Gi"}},
            "env": {"A": "1"},
        },
    )
    deployment = await prefect_client.read_deployment(deployment_id)
    run = await prefect_client.create_flow_run_from_deployment(
        deployment_id,
        job_variables={
            "volumes": [pvc, {"name": "logs", "emptyDir": {}}],
            "args": ["run"],
            "resources.requests.cpu": "1",
            "env": {"B": "2"},
        },
    )
    original = deepcopy((template, deployment.job_variables, run.job_variables))
    for _ in range(2):
        config = await ManifestConfiguration.resolve_for_flow_run(
            run,
            deployment=deployment,
            client=prefect_client,
            work_pool=pool,
            worker_name="worker",
        )
        expected = [] if clear else [{"name": "shared", "emptyDir": {}}]
        assert config.job_manifest["volumes"] == [
            *expected,
            pvc,
            {"name": "logs", "emptyDir": {}},
        ]
        assert config.job_manifest["args"] == (
            ["run"] if clear else ["pool", "deployment", "run"]
        )
        assert config.job_manifest["resources"] == {
            "limits": {"cpu": "1", "memory": "4Gi"},
            "requests": {"cpu": "1"},
        }
    assert (
        pool.base_job_template,
        deployment.job_variables,
        run.job_variables,
    ) == original


@pytest.mark.parametrize("policy", [None, {"strategy": "replace"}])
async def test_replace_list(
    template: dict[str, Any],
    prefect_client: PrefectClient,
    policy: dict[str, str] | None,
):
    if policy:
        template["variables"]["properties"]["command"]["x-prefect-merge"] = policy
    config = await ManifestConfiguration.from_template_and_values(
        template, {"command": []}, client=prefect_client
    )
    assert config.job_manifest["command"] == []


@pytest.mark.parametrize("items", [[{}], ["bad"], [{"name": "a"}, {"name": "a"}]])
async def test_reject_invalid_keyed_items(
    template: dict[str, Any], prefect_client: PrefectClient, items: list[Any]
):
    with pytest.raises(ValueError, match="volumes.*name"):
        await ManifestConfiguration.from_template_and_values(
            template, {"volumes": items}, client=prefect_client
        )


async def test_explicit_env_replace(
    template: dict[str, Any], prefect_client: PrefectClient
):
    template["job_configuration"]["env"] = "{{ env }}"
    template["variables"]["properties"]["env"] = {
        "type": "object",
        "default": {"POOL": "1"},
        "x-prefect-merge": {"strategy": "replace"},
    }
    config = await ManifestConfiguration.from_template_and_values(
        template, {"env": {"USER": "2"}}, client=prefect_client
    )
    assert config.env == {"USER": "2"}


async def test_merge_without_default(
    template: dict[str, Any], prefect_client: PrefectClient
):
    del template["variables"]["properties"]["volumes"]["default"]
    config = await ManifestConfiguration.from_template_and_values(
        template, {"mounts": [], "args": []}, client=prefect_client
    )
    assert "volumes" not in config.job_manifest
    assert config.job_manifest["volumeMounts"] == []
    assert config.job_manifest["args"] == []


@pytest.mark.parametrize("clear_args", [True, False])
async def test_recursive_task_merge(prefect_client: PrefectClient, clear_args: bool):
    by_name = {"strategy": "merge_by_key", "key": "name"}
    recursive = {"strategy": "deep_merge"}
    containers = {
        "type": "array",
        "x-prefect-merge": by_name,
        "items": {
            "type": "object",
            "x-prefect-merge": recursive,
            "properties": {
                "env": {"type": "array", "x-prefect-merge": by_name},
                "args": {"type": "array", "x-prefect-merge": {"strategy": "append"}},
                "selector": {
                    "type": "object",
                    "x-prefect-merge": {"strategy": "replace"},
                },
            },
        },
    }

    def task(**overrides: Any) -> dict[str, Any]:
        return {
            "name": "worker",
            "template": {"spec": {"containers": [{"name": "trainer", **overrides}]}},
        }

    default_task = task(
        image="training:1",
        env=[{"name": "A", "value": "1"}, {"name": "B", "value": "2"}],
        args=["pool"],
        selector={"cpu": "arm"},
        command=["old"],
        resources={"limits": {"memory": "4Gi", "cpu": "1"}},
    )
    template = {
        "job_configuration": {"job_manifest": {"tasks": "{{ tasks }}"}},
        "variables": {
            "properties": {
                "tasks": {
                    "type": "array",
                    "default": [{"name": "master"}, default_task],
                    "x-prefect-merge": by_name,
                    "items": {
                        "type": "object",
                        "x-prefect-merge": recursive,
                        "properties": {
                            "template": {
                                "properties": {
                                    "spec": {"properties": {"containers": containers}}
                                }
                            }
                        },
                    },
                }
            }
        },
    }
    pool = await prefect_client.create_work_pool(
        WorkPoolCreate(
            name=f"tasks-{uuid4()}", type="kubernetes", base_job_template=template
        )
    )
    deployment_id = await prefect_client.create_deployment(
        name=pool.name,
        flow_id=await prefect_client.create_flow_from_name("nested-variables"),
        work_pool_name=pool.name,
        job_variables={
            "tasks": [
                task(
                    args=[] if clear_args else ["deployment"],
                    env=[
                        {
                            "name": "A",
                            "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}},
                        }
                    ],
                    resources={"limits": {"cpu": "8"}},
                )
            ]
        },
    )
    run = await prefect_client.create_flow_run_from_deployment(
        deployment_id,
        job_variables={
            "tasks": [
                task(
                    args=["run"],
                    selector={"gpu": "yes"},
                    command=["new"],
                    env=[{"name": "C", "value": "3"}],
                ),
                {"name": "metrics"},
            ]
        },
    )
    config = await ManifestConfiguration.resolve_for_flow_run(
        run,
        client=prefect_client,
        work_pool=pool,
        worker_name="worker",
    )
    assert config.job_manifest["tasks"] == [
        {"name": "master"},
        task(
            image="training:1",
            args=["run"] if clear_args else ["pool", "deployment", "run"],
            selector={"gpu": "yes"},
            command=["new"],
            env=[
                {
                    "name": "A",
                    "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}},
                },
                {"name": "B", "value": "2"},
                {"name": "C", "value": "3"},
            ],
            resources={"limits": {"memory": "4Gi", "cpu": "8"}},
        ),
        {"name": "metrics"},
    ]
    assert pool.base_job_template == template


async def test_nested_policy_under_unannotated_objects(prefect_client: PrefectClient):
    template = {
        "job_configuration": {"job_manifest": "{{ spec }}"},
        "variables": {
            "properties": {
                "spec": {
                    "type": "object",
                    "default": {"pod": {"flags": ["pool"], "image": "base"}},
                    "properties": {
                        "pod": {
                            "properties": {
                                "flags": {
                                    "type": "array",
                                    "x-prefect-merge": {"strategy": "append"},
                                }
                            }
                        }
                    },
                }
            }
        },
    }
    config = await ManifestConfiguration.from_template_and_values(
        template, {"spec.pod.flags": ["run"]}, client=prefect_client
    )
    assert config.job_manifest == {"pod": {"flags": ["pool", "run"], "image": "base"}}
