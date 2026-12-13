"""Render and submit opt-in, namespaced Kubernetes workloads for flow runs."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import yaml
from kubernetes_asyncio.client import ApiClient
from kubernetes_asyncio.dynamic import DynamicClient
from kubernetes_asyncio.dynamic.resource import Resource, ResourceList

from prefect.utilities.annotations import NotSet
from prefect.utilities.collections import get_from_dict
from prefect.utilities.templating import (
    PlaceholderType,
    apply_values,
    find_placeholders,
)

if TYPE_CHECKING:
    from prefect_kubernetes.worker import KubernetesWorkerJobConfiguration


def _parse_manifest(value: str | dict[str, Any]) -> dict[str, Any]:
    """Load one manifest without accepting aliases that expand during rendering."""
    if isinstance(value, str):
        try:
            if any(
                isinstance(token, yaml.tokens.AliasToken) for token in yaml.scan(value)
            ):
                raise ValueError("YAML aliases are not supported in resource_manifest")
            value = yaml.safe_load(value)
        except yaml.YAMLError as exc:
            raise ValueError(
                "resource_manifest must be a single YAML document"
            ) from exc
    if not isinstance(value, dict) or not all(
        isinstance(value.get(key), str) and value[key] for key in ("apiVersion", "kind")
    ):
        raise ValueError("resource_manifest requires apiVersion and kind")
    if "/" in value["kind"] or value["apiVersion"].count("/") > 1:
        raise ValueError("Invalid resource_manifest apiVersion or kind")
    return value


def _render_manifest(
    manifest: dict[str, Any], configuration: KubernetesWorkerJobConfiguration
) -> dict[str, Any]:
    """Use the prepared Job as a source of runtime values, including Secret refs."""
    job = configuration.job_manifest
    pod = job["spec"]["template"]
    # The native template carries two Job-only keys that strict PodTemplateSpec
    # schemas reject. Leave the original pool template untouched.
    pod_spec = {
        k: v for k, v in pod["spec"].items() if k not in {"parallelism", "completions"}
    }
    container = pod["spec"]["containers"][0]
    values = {
        "variables": configuration.resource_variables,
        "namespace": configuration.namespace,
        "labels": job["metadata"]["labels"],
        "annotations": job["metadata"]["annotations"],
        "image": container["image"],
        "command": container["args"],
        "env": container["env"],
        "pod_template": {**pod, "spec": pod_spec},
    }
    has_flow_environment = False

    def render(value: Any) -> Any:
        nonlocal has_flow_environment
        if isinstance(value, dict):
            return {key: render(item) for key, item in value.items()}
        if isinstance(value, list):
            return [render(item) for item in value]
        if not isinstance(value, str):
            return value
        for placeholder in find_placeholders(value):
            name = placeholder.name
            if (
                placeholder.type != PlaceholderType.STANDARD
                or (name not in values and not name.startswith("variables."))
                or get_from_dict(values, name, NotSet) is NotSet
            ):
                raise ValueError(f"Unknown resource_manifest placeholder: {name}")
            if name in {"env", "pod_template"}:
                if placeholder.full_match != value:
                    raise ValueError(f"{name} must occupy an entire YAML value")
                has_flow_environment = True
        return apply_values(value, values)

    body = render(manifest)
    if not has_flow_environment:
        raise ValueError(
            "resource_manifest must include {{ env }} or {{ pod_template }}"
        )
    metadata = body.setdefault("metadata", {})
    if not isinstance(metadata, dict):
        raise TypeError("resource_manifest metadata must be a mapping")
    if (
        metadata.setdefault("namespace", configuration.namespace)
        != configuration.namespace
    ):
        raise ValueError(
            "resource_manifest namespace must match the worker job namespace"
        )
    if not metadata.get("name") and not metadata.get("generateName"):
        metadata["generateName"] = job["metadata"]["generateName"]
    for key in ("labels", "annotations"):
        metadata[key] = {**metadata.get(key, {}), **values[key]}
    return body


async def _discover_resource(
    client: ApiClient,
    api_version: str,
    kind: str,
    namespace: str,
    allowed_types: set[str],
) -> Resource:
    """Resolve the exact namespaced type allowed by the worker operator."""
    resource_type = f"{api_version}/{kind}"
    if resource_type not in allowed_types:
        raise ValueError(
            f"Resource type {resource_type!r} is not allowed by this worker"
        )
    # The dynamic client interpolates the namespace directly into the URL.
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", namespace):
        raise ValueError("Invalid Kubernetes resource namespace")
    dynamic = await DynamicClient(client)
    resource = await dynamic.resources.get(
        prefix="apis" if "/" in api_version else "api",
        api_version=api_version,
        kind=kind,
    )
    if (
        isinstance(resource, ResourceList)
        or not resource.namespaced
        or resource.group_version != api_version
        or resource.kind != kind
    ):
        raise ValueError(f"Expected a single namespaced {resource_type} resource")
    return resource
