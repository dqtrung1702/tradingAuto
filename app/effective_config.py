from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any, Sequence

from .experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    DEFAULT_PAPER_DB_PATH,
    ROOT_DIR,
    ExperimentalFlowConfig,
    _load_legacy_json_flow_overrides,
    _merge_flow_config,
    read_db_flow_overrides_readonly,
)

SOURCE_DEFAULT = "default"
SOURCE_JSON = "json"
SOURCE_SQLITE = "sqlite"

SNAPSHOT_SCHEMA_VERSION = 1


class EffectiveConfigError(RuntimeError):
    pass


@dataclass(frozen=True)
class FlowEffectiveConfig:
    flow_id: str
    config: ExperimentalFlowConfig
    field_sources: tuple[tuple[str, str], ...]
    ignored_override_keys: tuple[str, ...]

    def source_of(self, field_name: str) -> str:
        return dict(self.field_sources).get(field_name, SOURCE_DEFAULT)


@dataclass(frozen=True)
class EffectiveConfigSnapshot:
    flows: tuple[FlowEffectiveConfig, ...]
    config_hash: str
    degraded_reasons: tuple[str, ...]
    schema_version: int = SNAPSHOT_SCHEMA_VERSION

    @property
    def degraded(self) -> bool:
        return bool(self.degraded_reasons)

    @property
    def configs(self) -> list[ExperimentalFlowConfig]:
        return [f.config for f in self.flows]

    def get(self, flow_id: str) -> FlowEffectiveConfig | None:
        key = str(flow_id).strip().upper()
        for f in self.flows:
            if f.flow_id.upper() == key:
                return f
        return None

    def require_not_degraded(self) -> "EffectiveConfigSnapshot":
        if self.degraded:
            raise EffectiveConfigError(
                "CONFIG_DEGRADED: " + "; ".join(self.degraded_reasons)
            )
        return self

    def to_manifest(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "degraded": self.degraded,
            "degraded_reasons": list(self.degraded_reasons),
            "flows": {
                f.flow_id: {
                    "sources": {k: v for k, v in f.field_sources if v != SOURCE_DEFAULT},
                    "ignored_override_keys": list(f.ignored_override_keys),
                }
                for f in self.flows
            },
        }


def compute_config_hash(configs: Sequence[ExperimentalFlowConfig]) -> str:
    payload = json.dumps(
        [asdict(c) for c in sorted(configs, key=lambda c: c.flow_id)],
        sort_keys=True,
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _probe_json_paths(paths: Sequence[Path]) -> list[str]:
    reasons: list[str] = []
    for path in paths:
        if not path.exists():
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            reasons.append(f"json_unreadable:{path.name}:{type(exc).__name__}")
            continue
        if not isinstance(raw, dict):
            reasons.append(f"json_not_object:{path.name}")
    return reasons


def _probe_sqlite(db_path: Path) -> list[str]:
    if not db_path.exists():
        return []
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{db_path.resolve().as_posix()}?mode=ro", uri=True, timeout=5.0)
        has_tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='experimental_flow_configs'"
        ).fetchone()
        if has_tbl is None:
            return []
        reasons: list[str] = []
        for flow_id, config_json in conn.execute(
            "SELECT flow_id, config_json FROM experimental_flow_configs"
        ).fetchall():
            try:
                parsed = json.loads(str(config_json))
            except Exception:
                reasons.append(f"sqlite_row_unparsable:{str(flow_id).strip().upper()}")
                continue
            if not isinstance(parsed, dict):
                reasons.append(f"sqlite_row_not_object:{str(flow_id).strip().upper()}")
        return reasons
    except Exception as exc:
        return [f"sqlite_unreadable:{db_path.name}:{type(exc).__name__}"]
    finally:
        if conn is not None:
            conn.close()


def resolve_effective_config_snapshot(
    *,
    db_path: Path | None = None,
    root_dir: Path | None = None,
    config_paths: Sequence[Path] | None = None,
) -> EffectiveConfigSnapshot:
    base_root = Path(root_dir).resolve() if root_dir is not None else ROOT_DIR
    target_db = Path(db_path) if db_path is not None else (
        DEFAULT_PAPER_DB_PATH if root_dir is None else (base_root / "data" / "paper_trading.sqlite3")
    )
    if config_paths is not None:
        json_paths = tuple(Path(p) for p in config_paths)
    else:
        json_paths = (
            base_root / "configs" / "experimental_flows_config.json",
            base_root / "configs" / "btc_flows_config.json",
            base_root / "configs" / "extra_flows_config.json",
        )
    degraded = _probe_json_paths(json_paths) + _probe_sqlite(target_db)

    legacy_ov = _load_legacy_json_flow_overrides(base_root, config_paths=config_paths)
    db_ov = read_db_flow_overrides_readonly(target_db)
    merged_ov = {**legacy_ov, **db_ov}
    field_names = {f.name for f in fields(ExperimentalFlowConfig)}

    flows: list[FlowEffectiveConfig] = []
    for base_cfg in DEFAULT_EXPERIMENTAL_FLOWS:
        fid = base_cfg.flow_id
        ov = merged_ov.get(fid)
        effective = _merge_flow_config(base_cfg, ov)
        origin = SOURCE_SQLITE if fid in db_ov else (SOURCE_JSON if fid in legacy_ov else SOURCE_DEFAULT)
        sources: list[tuple[str, str]] = []
        ignored: list[str] = []
        for name in sorted(field_names):
            if name == "flow_id":
                sources.append((name, SOURCE_DEFAULT))
            elif isinstance(ov, dict) and name in ov:
                sources.append((name, origin))
            else:
                sources.append((name, SOURCE_DEFAULT))
        if isinstance(ov, dict):
            ignored = sorted(k for k in ov if k not in field_names)
        flows.append(
            FlowEffectiveConfig(
                flow_id=fid,
                config=effective,
                field_sources=tuple(sources),
                ignored_override_keys=tuple(ignored),
            )
        )

    configs = [f.config for f in flows]
    return EffectiveConfigSnapshot(
        flows=tuple(flows),
        config_hash=compute_config_hash(configs),
        degraded_reasons=tuple(degraded),
    )
