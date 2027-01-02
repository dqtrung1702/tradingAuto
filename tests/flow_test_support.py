from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import patch

from app import experimental_flows
from app.paper_store import PaperStore


def create_isolated_experimental_flow_manager(
    temp_root: Path,
    manager_type: Any,
    *args: Any,
    **kwargs: Any,
) -> Any:
    root = Path(temp_root).resolve()
    repository_data = (Path(experimental_flows.ROOT_DIR) / "data").resolve()
    flow_db_root = root / "flow_dbs"
    original_store_init = PaperStore.__init__

    def isolate_database_path(db_path: str | Path) -> Path | str:
        if str(db_path) == ":memory:":
            return db_path
        candidate = Path(db_path)
        if not candidate.is_absolute():
            candidate = Path(experimental_flows.ROOT_DIR) / candidate
        resolved = candidate.resolve()
        if resolved == repository_data or repository_data in resolved.parents:
            rel = resolved.relative_to(repository_data)
            target = flow_db_root / (rel if rel.parts else Path("isolated.sqlite3"))
            target.parent.mkdir(parents=True, exist_ok=True)
            return target
        return resolved

    def isolated_store_init(
        store: PaperStore,
        db_path: str | Path,
        *store_args: Any,
        **store_kwargs: Any,
    ) -> None:
        original_store_init(store, isolate_database_path(db_path), *store_args, **store_kwargs)

    with patch.object(PaperStore, "__init__", new=isolated_store_init):
        manager = manager_type(*args, **kwargs)

    for runner in manager.runners.values():
        store_path = Path(runner.store.db_path).resolve()
        if store_path == repository_data or repository_data in store_path.parents:
            raise AssertionError(f"flow manager initialized repository database: {store_path}")
        runner.journal_path = root / "tuning" / "live_journal.jsonl"
    return manager
