import ast
import sys
from pathlib import Path

CORE = Path(__file__).resolve().parents[2] / "src" / "weir" / "core"


def test_core_imports_only_stdlib_and_core() -> None:
    files = sorted(CORE.glob("*.py"))
    assert files, f"no modules found under {CORE}"
    for path in files:
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    continue
                names = [node.module or ""]
            else:
                continue
            for name in names:
                top = name.split(".")[0]
                ok = top in sys.stdlib_module_names or (
                    name == "weir.core" or name.startswith("weir.core.")
                )
                assert ok, f"{path.name} imports {name}, which is not stdlib or weir.core"
