import pytest

from weir.core.config import Config
from weir.core.model import ProducedRecord
from weir.gen.scenario import ScenarioSpec, generate
from weir.reference.runtime import Outputs, run

CFG2H = Config(settle_window_ms=7_200_000)


@pytest.fixture(scope="session")
def default_scenario() -> tuple[ProducedRecord, ...]:
    return generate(ScenarioSpec(1), CFG2H)


@pytest.fixture(scope="session")
def default_outputs(default_scenario: tuple[ProducedRecord, ...]) -> Outputs:
    return run(default_scenario, CFG2H)
