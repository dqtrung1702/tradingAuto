from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from typing import Iterable, Sequence

from .configs import (
    core_slot_flow_id,
    core_slot_paper_db_relpath,
    get_symbol_profile,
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

    def __post_init__(self) -> None:
        norm = str(self.mode or "").strip().lower()
        if norm not in (MODE_PAPER, MODE_LIVE):
            raise ValueError(f"Unsupported storage mode: {self.mode!r}")
        if norm != self.mode:
            object.__setattr__(self, "mode", norm)

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.symbol.strip().upper(), self.flow_id.strip().upper(), self.mode.strip().lower())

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
    sym_clean = str(symbol or "").strip()
    fid = str(flow_id or "").strip().upper()
    if not sym_clean or not fid:
        return None
    configs = (
        effective_configs
        if effective_configs is not None
        else resolve_effective_flow_configs(db_path=data_dir / "paper_trading.sqlite3")
    )
    for cfg in configs:
        if cfg.flow_id.upper() == fid:
            db_name = Path(str(cfg.db_path or "").strip()).name
            if not db_name:
                return None
            cand = data_dir / db_name
            if cand.exists() or cfg.poi_kind not in ("smc_poi_stack", "key_liquidity_sfp"):
                return cand
            slot = 1 if cfg.poi_kind == "smc_poi_stack" else 2
            if fid != core_slot_flow_id(sym_clean, slot).upper():
                return cand
            legacy = data_dir / f"l{slot}_{sym_clean.lower()}_paper_trading.sqlite3"
            return legacy if legacy.exists() else cand
    prof = get_symbol_profile(sym_clean)
    for slot in (1, 2):
        if prof is not None and ((slot == 1 and not prof.enable_luong_1) or (slot == 2 and not prof.enable_luong_2)):
            continue
        if fid in (core_slot_flow_id(sym_clean, slot), f"L{slot}"):
            cand = data_dir / Path(core_slot_paper_db_relpath(sym_clean, slot)).name
            if cand.exists():
                return cand
            legacy = data_dir / f"l{slot}_{sym_clean.lower()}_paper_trading.sqlite3"
            return legacy if legacy.exists() else cand
    for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
        if cfg.flow_id.upper() == fid:
            db_name = Path(str(cfg.db_path or "").strip()).name
            return (data_dir / db_name) if db_name else None
    if len(fid) >= 2 and fid[0].isascii() and fid[0].isalpha() and fid[1:].isascii() and fid[1:].isdigit():
        pfx = symbol_short_prefix(sym_clean).strip().lower()
        if pfx:
            return data_dir / f"{pfx}_{fid.lower()}_paper_trading.sqlite3"
    return None


def resolve_flow_storage_identity(
    symbol: str,
    flow_id: str,
    data_dir: Path,
    *,
    mode: str = MODE_PAPER,
    effective_configs: Sequence | None = None,
) -> FlowStorageIdentity | None:
    mode_norm = str(mode or "").strip().lower()
    if mode_norm not in (MODE_PAPER, MODE_LIVE):
        raise ValueError(f"Unsupported storage mode: {mode!r}")
    path = resolve_flow_db_path(symbol, flow_id, data_dir, effective_configs=effective_configs)
    if path is None:
        return None
    return FlowStorageIdentity(
        symbol=str(symbol).strip(), flow_id=str(flow_id).strip().upper(), mode=mode_norm, db_path=path
    )


def find_storage_collisions(identities: Iterable[FlowStorageIdentity]) -> dict[str, list[tuple[str, str, str]]]:
    by_path: dict[str, set[tuple[str, str, str]]] = {}
    for ident in identities:
        norm_key = os.path.normcase(os.path.abspath(str(ident.db_path))).lower()
        by_path.setdefault(norm_key, set()).add(ident.key)
    return {p: sorted(keys) for p, keys in by_path.items() if len(keys) > 1}


def assert_no_storage_collisions(identities: Iterable[FlowStorageIdentity]) -> None:
    collisions = find_storage_collisions(identities)
    if collisions:
        raise StorageIdentityCollision(f"STORAGE_COLLISION: {collisions}")
