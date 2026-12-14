import pytest
from fixtures import load

from gpustack_runtime.deployer.__utils__ import (
    compare_versions,
    correct_runner_image,
    inject_default_env_var,
    load_yaml_or_json,
    parse_resource_values,
)
from tests.gpustack_runtime.deployer.fixtures import resolve_load_path


@pytest.mark.parametrize(
    "name, kwargs, expected",
    load(
        "test_compare_versions.json",
    ),
)
def test_compare_versions(name, kwargs, expected):
    actual = compare_versions(**kwargs)
    assert actual == expected, (
        f"case {name} expected {expected}, but got {actual} for kwargs: {kwargs}"
    )


@pytest.mark.parametrize(
    "name, kwargs, expected",
    load(
        "test_correct_runner_image.json",
    ),
)
def test_correct_runner_image(name, kwargs, expected):
    actual = correct_runner_image(**kwargs)
    assert list(actual) == expected, (
        f"case {name} expected {expected}, but got {actual} for kwargs: {kwargs}"
    )


@pytest.mark.parametrize(
    "name, kwargs, expected",
    load(
        "test_load_yaml_or_json.json",
    ),
)
def test_load_yaml_or_json(name, kwargs, expected):
    kwargs["path"] = resolve_load_path(kwargs["path"])
    actual = load_yaml_or_json(**kwargs)
    assert actual == expected, (
        f"case {name} expected {expected}, but got {actual} for kwargs: {kwargs}"
    )


@pytest.mark.parametrize(
    "value, expected",
    [
        (None, []),
        ("", []),
        ("   ", []),
        (",,,", []),
        (0, ["0"]),
        ("0", ["0"]),
        ("0, 1 , ", ["0", "1"]),
        ("all", ["all"]),
        ("all,", ["all"]),
    ],
)
def test_parse_resource_values(value, expected):
    assert parse_resource_values(value) == expected


def test_inject_default_env_var():
    options: dict = {}
    inject_default_env_var(options, "HCCL_TOPO_FILE_PATH", "/topo/a5.json")
    assert options["environment"] == {"HCCL_TOPO_FILE_PATH": "/topo/a5.json"}

    # Preserves existing non-empty value.
    inject_default_env_var(options, "HCCL_TOPO_FILE_PATH", "/topo/other.json")
    assert options["environment"]["HCCL_TOPO_FILE_PATH"] == "/topo/a5.json"

    # Preserves explicit empty string.
    empty_options: dict = {"environment": {"HCCL_TOPO_FILE_PATH": ""}}
    inject_default_env_var(empty_options, "HCCL_TOPO_FILE_PATH", "/topo/a5.json")
    assert empty_options["environment"]["HCCL_TOPO_FILE_PATH"] == ""
