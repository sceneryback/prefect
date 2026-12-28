"""Job variable merge rules shared by work pool validation and worker rendering."""

from typing import Any

from prefect.utilities.collections import deep_merge, set_in_dict


def _schema(value: Any) -> dict[str, Any]:
    # Boolean schemas and tuple-style items have no inline merge policy.
    return value if isinstance(value, dict) else {}


def _has_policy(schema: Any) -> bool:
    if not isinstance(schema, dict):
        return False
    return (
        "x-prefect-merge" in schema
        or _has_policy(schema.get("items"))
        or any(_has_policy(prop) for prop in _schema(schema.get("properties")).values())
    )


def merge_properties(properties: dict[str, Any]) -> dict[str, Any]:
    """Select variables with a policy on the variable or one of its descendants."""
    return {name: prop for name, prop in properties.items() if _has_policy(prop)}


def expand_job_variables(
    values: dict[str, Any], *, only: set[str] | None = None
) -> dict[str, Any]:
    """Expand dotted overrides, giving explicit nested fields precedence."""
    expanded: dict[str, Any] = {}
    plain = {}
    for key, value in values.items():
        if "." in key and (only is None or key.partition(".")[0] in only):
            set_in_dict(expanded, key, value)
        else:
            plain[key] = value
    for key, value in plain.items():
        if isinstance(expanded.get(key), dict) and isinstance(value, dict):
            value = deep_merge(expanded[key], value)
        expanded[key] = value
    return expanded


def _index_items(name: str, items: list[Any], key: str) -> dict[str, Any]:
    indexed = {}
    for i, item in enumerate(items):
        value = item.get(key) if isinstance(item, dict) else None
        if not isinstance(value, str) or not value:
            raise ValueError(
                f"Job variable {name!r} item {i} needs a non-empty string {key!r}"
            )
        if value in indexed:
            raise ValueError(f"Job variable {name!r} has duplicate {key!r} at item {i}")
        indexed[value] = item
    return indexed


def _policy(path: str, schema: dict[str, Any]) -> tuple[str | None, str | None]:
    if "x-prefect-merge" not in schema:
        return None, None

    policy = _schema(schema["x-prefect-merge"])
    strategy = policy.get("strategy")
    error = f"Invalid x-prefect-merge for job variable {path!r}"
    if strategy == "replace":
        return strategy, None
    if strategy not in ("append", "merge_by_key", "deep_merge"):
        raise ValueError(
            f"{error}: expected replace, append, merge_by_key or deep_merge"
        )

    key = policy.get("key")
    if strategy == "merge_by_key" and (not isinstance(key, str) or not key):
        raise ValueError(f"{error}: merge_by_key requires a non-empty string key")

    expected = "object" if strategy == "deep_merge" else "array"
    declared = schema.get("type")
    if isinstance(declared, str) and declared != expected:
        raise ValueError(f"{error}: {strategy} requires type {expected}")
    return strategy, key if strategy == "merge_by_key" else None


def _merge_value(
    path: str,
    schema: dict[str, Any],
    previous: Any,
    value: Any,
    *,
    merge_objects: bool = True,
) -> Any:
    """Merge a single layer, descending into new values to validate nested policies."""
    strategy, key = _policy(path, schema)
    if value is None:
        return None
    if strategy == "deep_merge" and not isinstance(value, dict):
        raise ValueError(f"Job variable {path!r}: deep_merge requires an object")
    if strategy in ("append", "merge_by_key") and not isinstance(value, list):
        raise ValueError(f"Job variable {path!r}: {strategy} requires an array")

    if isinstance(value, dict):
        # Object fields inherit deep merging. Matched array items only opt in
        # explicitly, so changing a volume source still replaces the whole item.
        inherit = strategy == "deep_merge" or (strategy is None and merge_objects)
        base = previous if inherit and isinstance(previous, dict) else {}
        properties = _schema(schema.get("properties"))
        if not properties:
            return deep_merge(base, value)
        result = base.copy()
        for name, child in value.items():
            result[name] = _merge_value(
                f"{path}.{name}", _schema(properties.get(name)), result.get(name), child
            )
        return result

    # An empty list clears the previous layer for both array strategies.
    if not isinstance(value, list) or not value:
        return value

    items = _schema(schema.get("items"))
    prior = previous if isinstance(previous, list) else []
    if key is not None:
        indexed = _index_items(path, prior, key)
        for i, (identity, item) in enumerate(_index_items(path, value, key).items()):
            indexed[identity] = _merge_value(
                f"{path}[{i}]", items, indexed.get(identity), item, merge_objects=False
            )
        return list(indexed.values())

    # Appended and replaced lists have no correspondence between layers.
    if items:
        value = [
            _merge_value(f"{path}[{i}]", items, None, item)
            for i, item in enumerate(value)
        ]
    return [*prior, *value] if strategy == "append" else value


def _validate_schema(path: str, schema: dict[str, Any]) -> None:
    _policy(path, schema)
    for name, prop in _schema(schema.get("properties")).items():
        if isinstance(prop, dict):
            _validate_schema(f"{path}.{name}", prop)
    items = schema.get("items")
    if isinstance(items, dict):
        _validate_schema(f"{path}[]", items)
    if "default" in schema:
        _merge_value(path, schema, None, schema["default"])


def validate_merge_policies(properties: dict[str, Any]) -> None:
    """Check inline policies even on optional fields absent from the defaults."""
    for name, prop in merge_properties(properties).items():
        _validate_schema(name, prop)


def merge_job_variables(
    properties: dict[str, Any], *layers: dict[str, Any]
) -> dict[str, Any]:
    """Apply inline schema policies in order, replacing other variables as usual."""
    policies = merge_properties(properties)
    if policies:
        # Expand opted-in variables per layer. The worker expands other dotted
        # overrides after combining the deployment and run, as before.
        names = set(policies)
        layers = tuple(expand_job_variables(layer, only=names) for layer in layers)

    result: dict[str, Any] = {}
    for layer in layers:
        result.update(layer)
    for name, prop in policies.items():
        previous = None
        for layer in layers:
            if name in layer:
                previous = _merge_value(name, prop, previous, layer[name])
                result[name] = previous
    return result
