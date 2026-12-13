import json
import uuid
from contextlib import asynccontextmanager
from functools import partial
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from kubernetes_asyncio.client import ApiClient, ApiException
from kubernetes_asyncio.dynamic import DynamicClient
from prefect_kubernetes.worker import KubernetesWorker, KubernetesWorkerJobConfiguration

from prefect.client.orchestration import get_client
from prefect.client.schemas import FlowRun
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.exceptions import InfrastructureError, InfrastructureNotFound
from prefect.settings import PREFECT_API_AUTH_STRING, temporary_settings

RESOURCE_TYPE = "work.example.io/v1/XXXJob"
ALLOWED_TYPES = "PREFECT_INTEGRATIONS_KUBERNETES_WORKER_ALLOWED_RESOURCE_TYPES"
MANIFEST = """
apiVersion: work.example.io/v1
kind: XXXJob
metadata:
  generateName: "training-{{ variables.team }}-"
  labels:
    owner: "{{ variables.team }}"
spec:
  replicas: "{{ variables.replicas }}"
  options: "{{ variables.options }}"
  driver:
    metadata:
      labels: "{{ labels }}"
    spec:
      containers:
        - name: main
          image: "{{ image }}"
          args: "{{ command }}"
          env: "{{ env }}"
        - name: sidecar
          image: metrics:1
"""


@pytest.fixture
def flow_run():
    return FlowRun(flow_id=uuid.uuid4(), name="sample")


@pytest.fixture
def worker(monkeypatch):
    monkeypatch.setenv(ALLOWED_TYPES, json.dumps([RESOURCE_TYPE]))
    return KubernetesWorker(work_pool_name="test")


@pytest.fixture
def api(worker, monkeypatch, tmp_path):
    """Exercise real SDK discovery, paths and serialization with no live cluster."""
    client = MagicMock(spec=ApiClient)
    client.configuration = MagicMock(host="https://test.example.com")
    monkeypatch.setattr(
        "prefect_kubernetes._resource.DynamicClient",
        partial(DynamicClient, cache_file=str(tmp_path / "discovery.json")),
    )
    version = {"groupVersion": "work.example.io/v1", "version": "v1"}
    responses = {
        "/version": {"gitVersion": "v1.32.0"},
        "/apis": {
            "kind": "APIGroupList",
            "groups": [
                {
                    "name": "work.example.io",
                    "versions": [version],
                    "preferredVersion": version,
                }
            ],
        },
        "/apis/work.example.io/v1": {
            "kind": "APIResourceList",
            "resources": [
                {"name": "xxxjobs", "kind": "XXXJob", "namespaced": True},
                {"name": "globaljobs", "kind": "GlobalJob", "namespaced": False},
            ],
        },
    }

    async def call(path, method, *args, **kwargs):
        if method == "GET":
            data = responses[path]
        else:
            data = {"kind": "XXXJob", "metadata": {"name": "run-123", "uid": "uid-1"}}
        return MagicMock(json=AsyncMock(return_value=data))

    client.call_api = AsyncMock(side_effect=call)

    @asynccontextmanager
    async def connect(configuration):
        yield client

    monkeypatch.setattr(worker, "_get_configured_kubernetes_client", connect)
    return client.call_api


async def configure(flow_run, manifest=MANIFEST, **values):
    config = await KubernetesWorkerJobConfiguration.from_template_and_values(
        KubernetesWorker.get_default_base_job_template(),
        {
            "resource_manifest": manifest,
            "resource_variables": {
                "team": "ml",
                "replicas": 3,
                "options": {"debug": False, "datasets": ["a", "b"]},
            },
            "namespace": "runs",
            "image": "my-flow:1",
            "env": {"MODEL": "demo"},
            **values,
        },
    )
    config.prepare_for_flow_run(flow_run)
    return config


@pytest.mark.parametrize(
    "manifest", [MANIFEST, yaml.safe_load(MANIFEST)], ids=["yaml", "mapping"]
)
async def test_submit_and_cancel_resource(worker, api, flow_run, manifest, monkeypatch):
    monkeypatch.setenv(
        "PREFECT_INTEGRATIONS_KUBERNETES_WORKER_API_AUTH_STRING_SECRET_NAME", "auth"
    )
    monkeypatch.setenv(
        "PREFECT_INTEGRATIONS_KUBERNETES_WORKER_API_AUTH_STRING_SECRET_KEY",
        "credentials",
    )
    with temporary_settings(updates={PREFECT_API_AUTH_STRING: "test:password"}):
        config = await configure(flow_run, manifest)
    status = MagicMock()
    result = await worker.run(flow_run, config, task_status=status)
    assert result.identifier == "resource:work.example.io/v1:XXXJob:runs:run-123:uid-1"
    status.started.assert_called_once_with(result.identifier)
    path = "/apis/work.example.io/v1/namespaces/runs/xxxjobs"
    assert api.call_args.args[:2] == (path, "POST")
    body = api.call_args.kwargs["body"]
    assert body["metadata"]["namespace"] == "runs"
    assert body["metadata"]["generateName"] == "training-ml-"
    assert body["metadata"]["labels"]["owner"] == "ml"
    assert body["metadata"]["labels"]["prefect.io/flow-run-id"] == str(flow_run.id)
    assert body["spec"]["replicas"] == 3
    assert body["spec"]["options"] == {"debug": False, "datasets": ["a", "b"]}
    driver = body["spec"]["driver"]
    assert driver["metadata"]["labels"]["prefect.io/flow-run-id"] == str(flow_run.id)
    main, sidecar = driver["spec"]["containers"]
    assert sidecar == {"name": "sidecar", "image": "metrics:1"}
    assert main["image"] == "my-flow:1"
    assert main["args"] == ["prefect", "flow-run", "execute"]
    env = {item["name"]: item for item in main["env"]}
    assert env["MODEL"]["value"] == "demo"
    assert env["PREFECT__FLOW_RUN_ID"]["value"] == str(flow_run.id)
    assert env["PREFECT_API_AUTH_STRING"]["valueFrom"]["secretKeyRef"] == {
        "name": "auth",
        "key": "credentials",
    }
    assert "test:password" not in json.dumps(body)

    config.resource_manifest = None  # deployment changed after submission
    await worker.kill_infrastructure(result.identifier, config, grace_seconds=12)
    assert api.call_args.args[:2] == (path + "/run-123", "DELETE")
    assert api.call_args.kwargs["body"] == {
        "gracePeriodSeconds": 12,
        "propagationPolicy": "Foreground",
        "preconditions": {"uid": "uid-1"},
    }


async def test_adhoc_run_embeds_pool_pod_template(worker, api, flow_run):
    manifest = {
        "apiVersion": "work.example.io/v1",
        "kind": "XXXJob",
        "spec": {"launcher": "{{ pod_template }}"},
    }
    config = await configure(
        flow_run, manifest, cpu_request="1", command="python run.py"
    )
    await worker._initiate_run(flow_run, config)
    body = api.call_args.kwargs["body"]
    assert body["metadata"]["generateName"] == "sample-"
    container = body["spec"]["launcher"]["spec"]["containers"][0]
    assert "parallelism" not in body["spec"]["launcher"]["spec"]
    assert "completions" not in body["spec"]["launcher"]["spec"]
    assert container["args"] == ["python", "run.py"]
    assert container["resources"]["requests"]["cpu"] == "1"
    assert manifest["spec"]["launcher"] == "{{ pod_template }}"


@pytest.mark.parametrize(
    "manifest,error",
    [
        ("bad: [", "single YAML"),
        ("spec: &ref [*ref]", "aliases"),
        (MANIFEST.replace("{{ env }}", "prefix {{ env }}"), "entire YAML"),
        (MANIFEST.replace("variables.team", "env[0].value"), "Unknown"),
        ("---\n{}\n---\n{}", "single YAML"),
        ("- a", "apiVersion and kind"),
        ("kind: XXXJob", "apiVersion and kind"),
        (MANIFEST.replace("variables.team", "variables.unknown"), "Unknown"),
        (MANIFEST.replace("variables.team", "$HOME"), "Unknown"),
        (MANIFEST.replace("{{ env }}", "[]"), "must include"),
        (
            MANIFEST.replace("  generateName:", "  namespace: other\n  generateName:"),
            "namespace must match",
        ),
    ],
)
async def test_invalid_manifest_is_not_submitted(
    worker, api, flow_run, manifest, error
):
    config = await configure(flow_run, manifest)
    with pytest.raises(ValueError, match=error):
        await worker.run(flow_run, config)
    assert all(call.args[1] == "GET" for call in api.call_args_list)


async def test_requires_worker_opt_in(worker, api, flow_run, monkeypatch):
    monkeypatch.delenv(ALLOWED_TYPES)
    config = await configure(flow_run)
    with pytest.raises(ValueError, match="not allowed"):
        await worker.run(flow_run, config)
    api.assert_not_called()


async def test_rejects_cluster_scoped_resource(worker, api, flow_run, monkeypatch):
    monkeypatch.setenv(ALLOWED_TYPES, '["work.example.io/v1/GlobalJob"]')
    config = await configure(flow_run, MANIFEST.replace("XXXJob", "GlobalJob"))
    with pytest.raises(ValueError, match="namespaced"):
        await worker.run(flow_run, config)
    assert all(call.args[1] == "GET" for call in api.call_args_list)


async def test_does_not_downgrade_secret_storage(worker, api, flow_run, monkeypatch):
    monkeypatch.setenv(
        "PREFECT_INTEGRATIONS_KUBERNETES_WORKER_STORE_ENV_AS_SECRET", "true"
    )
    config = await configure(flow_run)
    with pytest.raises(ValueError, match="store_env_as_secret"):
        await worker.run(flow_run, config)
    api.assert_not_called()


async def test_delete_missing_resource(worker, api, flow_run):
    config = await configure(flow_run)
    result = await worker.run(flow_run, config)
    api.side_effect = ApiException(status=404)
    with pytest.raises(InfrastructureNotFound):
        await worker.kill_infrastructure(result.identifier, config)


async def test_deployment_and_run_overrides_through_server(worker, api):
    async with get_client() as client:
        pool = await client.create_work_pool(
            work_pool=WorkPoolCreate(
                name=f"resource-pool-{uuid.uuid4()}",
                type="kubernetes",
                base_job_template=worker.get_default_base_job_template(),
            )
        )
        flow_id = await client.create_flow_from_name(f"resource-flow-{uuid.uuid4()}")
        deployment_id = await client.create_deployment(
            flow_id=flow_id,
            name="example",
            work_pool_name=pool.name,
            job_variables={
                "namespace": "runs",
                "resource_manifest": MANIFEST,
                "resource_variables": {"team": "demo", "replicas": 1, "options": {}},
                "env": {"DATASET": "train", "MODEL": "original"},
            },
        )
        run = await client.create_flow_run_from_deployment(
            deployment_id,
            job_variables={"env": {"MODEL": "updated"}},
        )
        config = await KubernetesWorkerJobConfiguration.resolve_for_flow_run(
            run, client=client, work_pool=pool, worker_name=worker.name
        )
        await worker.run(run, config)
        body = api.call_args.kwargs["body"]
        assert body["spec"]["replicas"] == 1
        container = body["spec"]["driver"]["spec"]["containers"][0]
        env = {item["name"]: item.get("value") for item in container["env"]}
        assert env["DATASET"] == "train"
        assert env["MODEL"] == "updated"
        assert env["PREFECT__FLOW_RUN_ID"] == str(run.id)


async def test_older_pool_cannot_silently_submit_a_job():
    template = KubernetesWorker.get_default_base_job_template()
    del template["job_configuration"]["resource_manifest"]
    with pytest.raises(ValueError, match="Update the work pool"):
        await KubernetesWorkerJobConfiguration.from_template_and_values(
            template, {"resource_manifest": MANIFEST}
        )


async def test_admission_failure_does_not_echo_manifest_or_report_success(
    worker, api, flow_run
):
    config = await configure(flow_run)
    original = api.side_effect

    async def reject(path, method, *args, **kwargs):
        if method == "POST":
            exc = ApiException(status=422)
            exc.body = "sensitive data"
            raise exc
        return await original(path, method, *args, **kwargs)

    api.side_effect = reject
    status = MagicMock()
    with pytest.raises(InfrastructureError, match="HTTP 422") as exc:
        await worker.run(flow_run, config, task_status=status)
    assert "sensitive data" not in str(exc.value)
    status.started.assert_not_called()
