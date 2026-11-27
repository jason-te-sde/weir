import ast
from pathlib import Path

CONFTEST = Path(__file__).resolve().parents[1] / "integration" / "conftest.py"


def _is_autouse_fixture(node: ast.FunctionDef) -> bool:
    for decorator in node.decorator_list:
        if isinstance(decorator, ast.Call) and getattr(decorator.func, "attr", "") == "fixture":
            for keyword in decorator.keywords:
                if keyword.arg == "autouse" and getattr(keyword.value, "value", None) is True:
                    return True
    return False


def _called_names(node: ast.AST) -> set[str]:
    return {
        getattr(call.func, "id", getattr(call.func, "attr", ""))
        for call in ast.walk(node)
        if isinstance(call, ast.Call)
    }


def test_every_integration_test_first_makes_sure_a_taskmanager_is_registered() -> None:
    """A cancel can make the TaskManager exit; the next test would wait for slots that never come.

    The fixture calls the shared helper of weir.harness.crash, the one the scenario runner uses.
    """
    tree = ast.parse(CONFTEST.read_text(encoding="utf-8"))
    guards = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef)
        and _is_autouse_fixture(node)
        and "ensure_taskmanager" in _called_names(node)
    ]
    assert guards, "tests/integration/conftest.py has no autouse fixture calling ensure_taskmanager"
    imported = [
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "weir.harness.crash"
        for alias in node.names
    ]
    assert "ensure_taskmanager" in imported
