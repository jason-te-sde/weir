import os

import pytest

from weir.harness.flink_rest import FlinkRest


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if os.environ.get("WEIR_INTEGRATION") == "1":
        return
    skip = pytest.mark.skip(reason="set WEIR_INTEGRATION=1 with the compose stack running")
    for item in items:
        if "tests/integration" in item.nodeid.replace("\\", "/"):
            item.add_marker(skip)


@pytest.fixture(scope="session")
def bootstrap() -> str:
    return os.environ.get("WEIR_BOOTSTRAP", "localhost:19092")


@pytest.fixture(scope="session")
def rest() -> FlinkRest:
    return FlinkRest(os.environ.get("WEIR_FLINK_REST", "http://localhost:8081"))
