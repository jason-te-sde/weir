import ast
from pathlib import Path

BACKFILL = Path(__file__).parents[2] / "src" / "weir" / "batch" / "backfill.py"
FORBIDDEN = ("account", "recon", "features", "rules")


def _imported_core_modules(source: str) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            found.add(node.module)
            found.update(f"{node.module}.{alias.name}" for alias in node.names)
    return found


def test_backfill_imports_none_of_the_stream_semantics_modules() -> None:
    imported = _imported_core_modules(BACKFILL.read_text(encoding="utf-8"))
    leaked = sorted(f"weir.core.{name}" for name in FORBIDDEN if f"weir.core.{name}" in imported)
    assert leaked == []


def test_the_import_check_sees_both_import_forms() -> None:
    seen = _imported_core_modules("from weir.core import rules\nimport weir.core.recon")
    assert {"weir.core.rules", "weir.core.recon"} <= seen
