from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

from .configs import (
    core_slot_flow_id,
    core_slot_paper_db_relpath,
    symbol_short_prefix,
)
from .experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS, resolve_effective_flow_configs

MODE_PAPER = "paper"
MODE_LIVE = "live"


class StorageIdentityCollision(RuntimeError):
    pass


@dataclass(frozen=True)
class FlowStorageIdentity:
    symbol: str
    flow_id: str
    mode: str
    db_path: Path

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.symbol.upper(), self.flow_id.upper(), self.mode)

    def to_manifest(self) -> dict[str, str]:
        return {
            "symbol": self.symbol,
            "flow_id": self.flow_id,
            "mode": self.mode,
            "db_file": self.db_path.name,
        }


def resolve_flow_db_path(
    symbol: str,
    flow_id: str,
    data_dir: Path,
    *,
    effective_configs: Sequence | None = None,
) -> Path | None:
    fid = str(flow_id).strip().upper()
    for slot in (1, 2):
        if fid in (core_slot_flow_id(symbol, slot), f"L{slot}"):
            cand = data_dir / Path(core_slot_paper_db_relpath(symbol, slot)).name
            if cand.exists():
                return cand
            legacy = data_dir / f"l{slot}_{symbol.lower()}_paper_trading.sqlite3"
            return legacy if legacy.exists() else cand
    configs = (
        effective_configs
        if effective_configs is not None
        else resolve_effective_flow_configs(db_path=data_dir / "paper_trading.sqlite3")
    )
    for cfg in configs:
        if cfg.flow_id.upper() == fid:
            return data_dir / Path(cfg.db_path).name
    for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
        if cfg.flow_id.upper() == fid:
            return data_dir / Path(cfg.db_path).name
    if len(fid) >= 2 and fid[1:].isdigit():
        return data_dir / f"{symbol_short_prefix(symbol).lower()}_{fid.lower()}_paper_trading.sqlite3"
    return None


def resolve_flow_storage_identity(
    symbol: str,
    flow_id: str,
    data_dir: Path,
    *,
    mode: str = MODE_PAPER,
    effective_configs: Sequence | None = None,
) -> FlowStorageIdentity | None:
    path = resolve_flow_db_path(symbol, flow_id, data_dir, effective_configs=effective_configs)
    if path is None:
        return None
    return FlowStorageIdentity(
        symbol=symbol, flow_id=str(flow_id).strip().upper(), mode=mode, db_path=path
    )


def find_storage_collisions(identities: Iterable[FlowStorageIdentity]) -> dict[str, list[tuple[str, str, str]]]:
    by_path: dict[str, set[tuple[str, str, str]]] = {}
    for ident in identities:
        by_path.setdefault(str(ident.db_path).lower(), set()).add(ident.key)
    return {p: sorted(keys) for p, keys in by_path.items() if len(keys) > 1}


def assert_no_storage_collisions(identities: Iterable[FlowStorageIdentity]) -> None:
    collisions = find_storage_collisions(identities)
    if collisions:
        raise StorageIdentityCollision(f"STORAGE_COLLISION: {collisions}")
