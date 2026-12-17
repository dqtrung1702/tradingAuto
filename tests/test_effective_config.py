import json
import sqlite3
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path

from app import effective_config as ec
from app import flow_storage_identity as fsi
from app.experimental_flows import (
    DEFAULT_EXPERIMENTAL_FLOWS,
    resolve_effective_flow_configs,
)


def write_json(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def make_db(path: Path, rows: dict) -> None:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE experimental_flow_configs (flow_id TEXT PRIMARY KEY, config_json TEXT)")
    for fid, raw in rows.items():
        conn.execute("INSERT INTO experimental_flow_configs VALUES (?, ?)", (fid, raw))
    conn.commit()
    conn.close()


class EffectiveConfigSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "data").mkdir()
        self.db = self.root / "data" / "paper_trading.sqlite3"
        self.json_path = self.root / "configs" / "experimental_flows_config.json"

    def tearDown(self):
        self.tmp.cleanup()

    def snap(self):
        return ec.resolve_effective_config_snapshot(db_path=self.db, root_dir=self.root)

    def test_defaults_only_matches_resolver_and_not_degraded(self):
        s = self.snap()
        self.assertFalse(s.degraded)
        expected = resolve_effective_flow_configs(db_path=self.db, root_dir=self.root)
        self.assertEqual([asdict(c) for c in s.configs], [asdict(c) for c in expected])
        self.assertEqual(len(s.configs), len(DEFAULT_EXPERIMENTAL_FLOWS))
        for f in s.flows:
            self.assertTrue(all(src == ec.SOURCE_DEFAULT for _, src in f.field_sources))

    def test_json_override_source_and_value(self):
        write_json(self.json_path, {"X2": {"primary_rr": 1.77}})
        s = self.snap()
        x2 = s.get("x2")
        self.assertEqual(x2.config.primary_rr, 1.77)
        self.assertEqual(x2.source_of("primary_rr"), ec.SOURCE_JSON)
        self.assertEqual(x2.source_of("buffer_atr_mult"), ec.SOURCE_DEFAULT)

    def test_sqlite_wins_over_json_for_same_flow(self):
        write_json(self.json_path, {"X2": {"primary_rr": 1.77, "enabled": False}})
        make_db(self.db, {"X2": json.dumps({"primary_rr": 2.5})})
        s = self.snap()
        x2 = s.get("X2")
        self.assertEqual(x2.config.primary_rr, 2.5)
        self.assertEqual(x2.source_of("primary_rr"), ec.SOURCE_SQLITE)
        self.assertEqual(x2.source_of("enabled"), ec.SOURCE_DEFAULT)
        expected = resolve_effective_flow_configs(db_path=self.db, root_dir=self.root)
        self.assertEqual([asdict(c) for c in s.configs], [asdict(c) for c in expected])

    def test_json_covers_flows_missing_in_sqlite(self):
        write_json(self.json_path, {"X3": {"primary_rr": 1.9}})
        make_db(self.db, {"X2": json.dumps({"primary_rr": 2.5})})
        s = self.snap()
        self.assertEqual(s.get("X3").source_of("primary_rr"), ec.SOURCE_JSON)
        self.assertEqual(s.get("X2").source_of("primary_rr"), ec.SOURCE_SQLITE)

    def test_ignored_keys_reported_and_flow_id_immutable(self):
        write_json(self.json_path, {"X2": {"bogus_key": 1, "flow_id": "HACK"}})
        s = self.snap()
        x2 = s.get("X2")
        self.assertIn("bogus_key", x2.ignored_override_keys)
        self.assertEqual(x2.config.flow_id, "X2")
        self.assertEqual(x2.source_of("flow_id"), ec.SOURCE_DEFAULT)

    def test_hash_stable_and_sensitive(self):
        a = self.snap().config_hash
        b = self.snap().config_hash
        self.assertEqual(a, b)
        write_json(self.json_path, {"X2": {"primary_rr": 1.77}})
        self.assertNotEqual(a, self.snap().config_hash)

    def test_corrupt_json_marks_degraded_and_require_raises(self):
        self.json_path.parent.mkdir(parents=True, exist_ok=True)
        self.json_path.write_text("{not json", encoding="utf-8")
        s = self.snap()
        self.assertTrue(s.degraded)
        self.assertTrue(any(r.startswith("json_unreadable") for r in s.degraded_reasons))
        with self.assertRaises(ec.EffectiveConfigError):
            s.require_not_degraded()

    def test_non_object_json_marks_degraded(self):
        write_json(self.json_path, [1, 2, 3])
        self.assertTrue(any(r.startswith("json_not_object") for r in self.snap().degraded_reasons))

    def test_corrupt_sqlite_row_marks_degraded(self):
        make_db(self.db, {"X2": "{broken", "X3": json.dumps([1])})
        s = self.snap()
        self.assertIn("sqlite_row_unparsable:X2", s.degraded_reasons)
        self.assertIn("sqlite_row_not_object:X3", s.degraded_reasons)

    def test_unreadable_sqlite_marks_degraded(self):
        self.db.write_bytes(b"this is not a sqlite database at all" * 10)
        s = self.snap()
        self.assertTrue(any(r.startswith("sqlite_unreadable") for r in s.degraded_reasons))

    def test_missing_sources_not_degraded(self):
        s = self.snap()
        self.assertEqual(s.degraded_reasons, ())
        self.assertIs(s.require_not_degraded(), s)

    def test_manifest_shape(self):
        write_json(self.json_path, {"X2": {"primary_rr": 1.77}})
        m = self.snap().to_manifest()
        self.assertEqual(m["config_hash"], self.snap().config_hash)
        self.assertEqual(m["flows"]["X2"]["sources"], {"primary_rr": ec.SOURCE_JSON})
        json.dumps(m)

    def test_snapshot_is_frozen(self):
        s = self.snap()
        with self.assertRaises(Exception):
            s.config_hash = "x"
        with self.assertRaises(Exception):
            s.flows[0].flow_id = "x"


class StorageIdentityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_experimental_flow_resolves_to_declared_db_name(self):
        cfg = DEFAULT_EXPERIMENTAL_FLOWS[0]
        ident = fsi.resolve_flow_storage_identity(cfg.symbol, cfg.flow_id, self.data)
        self.assertEqual(ident.db_path, self.data / Path(cfg.db_path).name)
        self.assertEqual(ident.mode, fsi.MODE_PAPER)
        self.assertEqual(ident.flow_id, cfg.flow_id.upper())

    def test_core_slots_resolve_and_legacy_fallback(self):
        from app.configs import core_slot_flow_id, core_slot_paper_db_relpath

        sym = "XAUUSDc"
        for slot in (1, 2):
            fid = core_slot_flow_id(sym, slot)
            default = self.data / Path(core_slot_paper_db_relpath(sym, slot)).name
            self.assertEqual(fsi.resolve_flow_db_path(sym, fid, self.data), default)
            self.assertEqual(fsi.resolve_flow_db_path(sym, f"L{slot}", self.data), default)
            legacy = self.data / f"l{slot}_{sym.lower()}_paper_trading.sqlite3"
            legacy.write_bytes(b"")
            self.assertEqual(fsi.resolve_flow_db_path(sym, fid, self.data), legacy)
            default.write_bytes(b"")
            self.assertEqual(fsi.resolve_flow_db_path(sym, fid, self.data), default)

    def test_unknown_flow_returns_none(self):
        self.assertIsNone(fsi.resolve_flow_db_path("XAUUSDc", "ZZZZ", self.data))
        self.assertIsNone(fsi.resolve_flow_storage_identity("XAUUSDc", "ZZZZ", self.data))

    def test_flow_id_case_insensitive(self):
        cfg = DEFAULT_EXPERIMENTAL_FLOWS[0]
        a = fsi.resolve_flow_db_path(cfg.symbol, cfg.flow_id.lower(), self.data)
        b = fsi.resolve_flow_db_path(cfg.symbol, cfg.flow_id.upper(), self.data)
        self.assertEqual(a, b)

    def test_all_default_flows_have_unique_storage(self):
        idents = [
            fsi.resolve_flow_storage_identity(c.symbol, c.flow_id, self.data) for c in DEFAULT_EXPERIMENTAL_FLOWS
        ]
        self.assertTrue(all(i is not None for i in idents))
        self.assertEqual(fsi.find_storage_collisions(idents), {})
        fsi.assert_no_storage_collisions(idents)

    def test_collision_detected(self):
        p = self.data / "same.sqlite3"
        a = fsi.FlowStorageIdentity("XAUUSDc", "X2", "paper", p)
        b = fsi.FlowStorageIdentity("XAUUSDc", "X3", "paper", p)
        self.assertEqual(len(fsi.find_storage_collisions([a, b])), 1)
        with self.assertRaises(fsi.StorageIdentityCollision):
            fsi.assert_no_storage_collisions([a, b])
        fsi.assert_no_storage_collisions([a, a])

    def test_backtest_delegates_to_shared_resolver(self):
        from scripts.backtest_live_parity import _resolve_isolated_paper_db_path

        for cfg in DEFAULT_EXPERIMENTAL_FLOWS:
            self.assertEqual(
                _resolve_isolated_paper_db_path(cfg.symbol, cfg.flow_id, data_dir=self.data),
                fsi.resolve_flow_db_path(cfg.symbol, cfg.flow_id, self.data),
            )

    def test_manifest_contains_only_file_name(self):
        ident = fsi.FlowStorageIdentity("XAUUSDc", "X2", "paper", self.data / "x.sqlite3")
        self.assertEqual(
            ident.to_manifest(),
            {"symbol": "XAUUSDc", "flow_id": "X2", "mode": "paper", "db_file": "x.sqlite3"},
        )


if __name__ == "__main__":
    unittest.main()
