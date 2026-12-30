from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from scripts import research_journal as rj

NOW = datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc)


def _seed(tmp: Path) -> Path:
    seed = tmp / "flows_seed.json"
    seed.write_text(
        json.dumps(
            {
                "X5": {"flow_id": "X5", "symbol": "XAUUSDc"},
                "X7": {"flow_id": "X7", "symbol": "XAUUSDc"},
                "B4": {"flow_id": "B4", "symbol": "BTCUSDc"},
            }
        ),
        encoding="utf-8",
    )
    return seed


def _entry(known: dict[str, str], **overrides):
    base = dict(
        kind="plateau",
        flows=["X5"],
        known=known,
        title="Plateau swing_left X5",
        hypothesis="swing_left=4 lọc pivot nhiễu phiên Á",
        verdict="ADOPTED",
        summary="Plateau phẳng 3-5, WF ổn định",
        params_tested="swing_left=3,4,5",
        params_proven="swing_left=4",
        now=NOW,
        git_commit="abc1234",
    )
    base.update(overrides)
    return rj.build_entry(**base)


class TestResearchJournalValidation(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.known = rj.load_known_flows(_seed(self.tmp))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_load_known_flows_maps_symbol_and_fails_closed(self) -> None:
        self.assertEqual(self.known, {"X5": "XAUUSDc", "X7": "XAUUSDc", "B4": "BTCUSDc"})
        bad = self.tmp / "bad.json"
        bad.write_text("[]", encoding="utf-8")
        with self.assertRaises(rj.JournalError):
            rj.load_known_flows(bad)
        with self.assertRaises(rj.JournalError):
            rj.load_known_flows(self.tmp / "missing.json")
        broken = self.tmp / "broken.json"
        broken.write_text("{not json", encoding="utf-8")
        with self.assertRaises(rj.JournalError):
            rj.load_known_flows(broken)

    def test_normalize_flows_dedup_case_all_and_unknown(self) -> None:
        self.assertEqual(rj.normalize_flows("x5, X7 ,x5", self.known), ["X5", "X7"])
        self.assertEqual(rj.normalize_flows("all", self.known), ["ALL"])
        for raw in ("", None, " , ", "ALL,X5", "X5,Z9"):
            with self.assertRaises(rj.JournalError):
                rj.normalize_flows(raw, self.known)

    def test_parse_metrics_requires_json_object(self) -> None:
        self.assertEqual(rj.parse_metrics(None), {})
        self.assertEqual(rj.parse_metrics("  "), {})
        self.assertEqual(rj.parse_metrics('{"pf": 1.4}'), {"pf": 1.4})
        for raw in ("[1,2]", "1.5", "{bad"):
            with self.assertRaises(rj.JournalError):
                rj.parse_metrics(raw)

    def test_validate_artifacts_relative_absolute_and_missing(self) -> None:
        art = self.tmp / "res.json"
        art.write_text("{}", encoding="utf-8")
        self.assertEqual(rj.validate_artifacts(None, self.tmp), [])
        self.assertEqual(rj.validate_artifacts("res.json", self.tmp), ["res.json"])
        self.assertEqual(rj.validate_artifacts(str(art), self.tmp), [str(art).replace("\\", "/")])
        with self.assertRaises(rj.JournalError):
            rj.validate_artifacts("res.json,nope.json", self.tmp)

    def test_build_entry_happy_path_fields(self) -> None:
        e = _entry(self.known, flows=["X5", "B4"])
        self.assertTrue(e["id"].startswith("rj_20261224T000000Z_"))
        self.assertEqual(e["symbols"], ["BTCUSDc", "XAUUSDc"])
        self.assertEqual(e["verdict"], "ADOPTED")
        self.assertEqual(e["kind"], "plateau")
        self.assertEqual(e["review_after_utc"], (NOW + timedelta(days=14)).isoformat())
        self.assertEqual(e["git_commit"], "abc1234")
        self.assertFalse(e["applied"])
        all_e = _entry(self.known, flows=["ALL"], verdict="INCONCLUSIVE", params_proven="")
        self.assertEqual(all_e["symbols"], [])

    def test_build_entry_rejects_invalid_inputs(self) -> None:
        cases = [
            dict(kind="guess"),
            dict(verdict="MAYBE"),
            dict(title="  "),
            dict(hypothesis=""),
            dict(summary=""),
            dict(review_after_days=-1),
            dict(applied=True, verdict="REJECTED", params_proven=""),
            dict(verdict="ADOPTED", params_proven=""),
        ]
        for override in cases:
            with self.subTest(override=override):
                with self.assertRaises(rj.JournalError):
                    _entry(self.known, **override)

    def test_build_entry_normalizes_case(self) -> None:
        e = _entry(self.known, kind="Deep_Audit", verdict="rejected", params_proven="")
        self.assertEqual(e["kind"], "deep_audit")
        self.assertEqual(e["verdict"], "REJECTED")


class TestResearchJournalStorageAndQuery(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.known = rj.load_known_flows(_seed(self.tmp))
        self.journal = self.tmp / "data" / "research" / "research_journal.jsonl"
        self.md = self.tmp / "reports" / "research_journal.md"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_append_creates_files_and_roundtrip(self) -> None:
        e1 = _entry(self.known)
        e2 = _entry(self.known, flows=["X7"], kind="deep_audit", verdict="IN_PROGRESS", params_proven="", now=NOW + timedelta(hours=1))
        rj.append_entry(e1, self.journal, self.md)
        rj.append_entry(e2, self.journal, self.md)
        entries, bad = rj.load_entries(self.journal)
        self.assertEqual(bad, 0)
        self.assertEqual([x["id"] for x in entries], [e1["id"], e2["id"]])
        md = self.md.read_text(encoding="utf-8")
        self.assertTrue(md.startswith("# NHẬT KÝ R&D"))
        self.assertEqual(md.count("# NHẬT KÝ R&D"), 1)
        self.assertIn("`ADOPTED`", md)
        self.assertIn("swing_left=4", md)

    def test_load_entries_missing_and_corrupt_lines(self) -> None:
        self.assertEqual(rj.load_entries(self.journal), ([], 0))
        self.journal.parent.mkdir(parents=True)
        good = _entry(self.known)
        self.journal.write_text(
            "\n".join(["{bad json", json.dumps({"no": "fields"}), "", json.dumps(good)]) + "\n",
            encoding="utf-8",
        )
        entries, bad = rj.load_entries(self.journal)
        self.assertEqual(len(entries), 1)
        self.assertEqual(bad, 2)

    def test_query_filters_window_flows_all_and_sort(self) -> None:
        old = _entry(self.known, now=NOW - timedelta(days=40))
        recent_x5 = _entry(self.known, now=NOW - timedelta(days=2))
        recent_b4 = _entry(self.known, flows=["B4"], verdict="REJECTED", params_proven="", now=NOW - timedelta(days=1))
        global_e = _entry(self.known, flows=["ALL"], verdict="MONITOR", params_proven="", now=NOW - timedelta(days=3))
        naive = dict(recent_x5, id="naive", logged_at_utc="2026-12-23T00:00:00")
        broken = dict(recent_x5, id="broken", logged_at_utc="not-a-date")
        entries = [old, recent_x5, recent_b4, global_e, naive, broken]
        got = rj.query_entries(entries, days=30, now=NOW)
        self.assertEqual([x["id"] for x in got], [recent_b4["id"], naive["id"], recent_x5["id"], global_e["id"]])
        x5 = rj.query_entries(entries, flows=["x5"], days=30, now=NOW)
        self.assertEqual({x["id"] for x in x5}, {recent_x5["id"], naive["id"], global_e["id"]})
        self.assertEqual(len(rj.query_entries(entries, days=None, now=NOW)), 5)

    def test_summarize_by_flow_latest_open_and_review_due(self) -> None:
        adopted_due = _entry(self.known, now=NOW - timedelta(days=20), review_after_days=14)
        in_progress = _entry(self.known, kind="rnd", verdict="IN_PROGRESS", params_proven="", now=NOW - timedelta(days=1))
        monitor_not_due = _entry(self.known, flows=["X7"], verdict="MONITOR", params_proven="", now=NOW - timedelta(days=2))
        s = rj.summarize_by_flow([adopted_due, in_progress, monitor_not_due], now=NOW)
        self.assertEqual(s["X5"]["count"], 2)
        self.assertEqual(s["X5"]["last_kind"], "rnd")
        self.assertEqual(s["X5"]["last_verdict"], "IN_PROGRESS")
        self.assertEqual(s["X5"]["open_items"], 1)
        self.assertEqual(s["X5"]["review_due"], 1)
        self.assertEqual(s["X7"]["review_due"], 0)

    def test_render_query_md_empty_and_with_bad_lines(self) -> None:
        empty = rj.render_query_md([], 30, 0, now=NOW)
        self.assertIn("Không có mục R&D", empty)
        filled = rj.render_query_md([_entry(self.known)], None, 3, now=NOW)
        self.assertIn("toàn bộ", filled)
        self.assertIn("Bỏ qua 3 dòng", filled)
        self.assertIn("| X5 |", filled)


class TestResearchJournalCli(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.seed = _seed(self.tmp)
        self.journal = self.tmp / "j.jsonl"
        self.md = self.tmp / "j.md"
        self.common = ["--journal", str(self.journal), "--md", str(self.md), "--flows-seed", str(self.seed)]
        self.runtime = {
            "X5": {"flow_id": "X5", "symbol": "XAUUSDc", "swing_left": 3, "displacement_mult": 0.55, "live_mode": True},
            "X7": {"flow_id": "X7", "symbol": "XAUUSDc", "swing_left": 2, "displacement_mult": 0.6, "live_mode": True},
            "B4": {"flow_id": "B4", "symbol": "BTCUSDc", "swing_left": 2, "displacement_mult": 0.5, "live_mode": False},
        }
        self._orig_resolver = rj.resolve_effective_runtime_configs
        rj.resolve_effective_runtime_configs = lambda: (json.loads(json.dumps(self.runtime)), rj.SOURCE_EFFECTIVE_RUNTIME, [])

    def tearDown(self) -> None:
        rj.resolve_effective_runtime_configs = self._orig_resolver
        self._tmp.cleanup()

    def _run(self, argv: list[str]) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = rj.main(self.common + argv)
        return code, out.getvalue(), err.getvalue()

    def test_cli_add_then_query_md_and_json(self) -> None:
        code, out, _ = self._run(
            [
                "add", "--kind", "plateau", "--flows", "x5", "--title", "T", "--hypothesis", "H",
                "--verdict", "ADOPTED", "--params-proven", "swing_left=4", "--summary", "S",
                "--metrics", '{"baseline": {"pf": 1.0}, "proposed": {"pf": 1.4}}', "--applied",
            ]
        )
        self.assertEqual(code, 0)
        res = json.loads(out)
        self.assertTrue(res["ok"])
        self.assertEqual(res["flows"], ["X5"])
        code, out, _ = self._run(["query", "--flows", "X5", "--format", "json", "--days", "0"])
        self.assertEqual(code, 0)
        payload = json.loads(out)
        self.assertEqual(payload["count"], 1)
        self.assertIsNone(payload["window_days"])
        self.assertTrue(payload["entries"][0]["applied"])
        self.assertEqual(payload["entries"][0]["metrics"]["proposed"]["pf"], 1.4)
        code, out, _ = self._run(["query"])
        self.assertEqual(code, 0)
        self.assertIn("| X5 |", out)

    def test_cli_add_fail_closed_writes_nothing(self) -> None:
        code, out, err = self._run(
            ["add", "--kind", "rnd", "--flows", "Z9", "--title", "T", "--hypothesis", "H", "--verdict", "REJECTED", "--summary", "S"]
        )
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertFalse(json.loads(err)["ok"])
        self.assertFalse(self.journal.exists())
        code, _, err = self._run(
            ["add", "--kind", "rnd", "--flows", "X5", "--title", "T", "--hypothesis", "H", "--verdict", "REJECTED",
             "--summary", "S", "--artifacts", "missing_file.json"]
        )
        self.assertEqual(code, 2)
        self.assertIn("Artifact", json.loads(err)["error"])
        self.assertFalse(self.journal.exists())

    def test_real_flows_seed_is_loadable(self) -> None:
        known = rj.load_known_flows()
        self.assertIn("X1", known)
        self.assertTrue(all(isinstance(v, str) for v in known.values()))

    def _add(self, flows: str, verdict: str = "ADOPTED", extra: list[str] | None = None) -> dict:
        argv = ["add", "--kind", "config_change", "--flows", flows, "--title", "T", "--hypothesis", "H", "--verdict", verdict, "--summary", "S"]
        if verdict == "ADOPTED":
            argv += ["--params-proven", "p"]
        code, out, err = self._run(argv + (extra or []))
        self.assertEqual(code, 0, err)
        return json.loads(out)

    def test_add_captures_snapshot_hash_and_changed_keys(self) -> None:
        first = self._add("X5")
        self.assertEqual(first["config_source"], rj.SOURCE_EFFECTIVE_RUNTIME)
        self.assertEqual(set(first["config_hash"]), {"X5"})
        self.assertEqual(first["config_changed_keys"], {})
        self.runtime["X5"]["swing_left"] = 4
        self.runtime["X5"]["live_mode"] = False
        second = self._add("X5")
        self.assertEqual(second["config_changed_keys"], {"X5": ["swing_left"]})
        self.assertNotEqual(first["config_hash"]["X5"], second["config_hash"]["X5"])
        entries, _ = rj.load_entries(self.journal)
        last = entries[-1]
        self.assertEqual(last["config_snapshot"]["X5"]["swing_left"], 4)
        self.assertEqual(last["config_before"]["X5"]["values"], {"swing_left": 3})
        self.assertEqual(last["config_before"]["X5"]["entry_id"], first["id"])
        self.assertIn("Cấu hình chốt", self.md.read_text(encoding="utf-8"))
        self.assertIn("swing_left", self.md.read_text(encoding="utf-8"))

    def test_add_all_snapshots_every_known_flow_and_no_snapshot_flag(self) -> None:
        all_res = self._add("ALL", verdict="MONITOR")
        self.assertEqual(set(all_res["config_hash"]), {"X5", "X7", "B4"})
        skip = self._add("X7", verdict="INCONCLUSIVE", extra=["--no-config-snapshot"])
        self.assertIsNone(skip["config_source"])
        self.assertEqual(skip["config_hash"], {})

    def test_add_falls_back_to_seed_when_runtime_unavailable(self) -> None:
        def boom():
            raise RuntimeError("db locked")

        rj.resolve_effective_runtime_configs = boom
        res = self._add("B4", verdict="REJECTED")
        self.assertEqual(res["config_source"], rj.SOURCE_FLOWS_SEED)
        entries, _ = rj.load_entries(self.journal)
        self.assertTrue(entries[-1]["config_degraded_reasons"][0].startswith("effective_runtime_unavailable:RuntimeError"))
        rj.resolve_effective_runtime_configs = lambda: ({}, rj.SOURCE_EFFECTIVE_RUNTIME, [])
        res2 = self._add("B4", verdict="REJECTED")
        self.assertEqual(res2["config_source"], rj.SOURCE_FLOWS_SEED)

    def test_add_fails_closed_when_flow_missing_from_runtime(self) -> None:
        del self.runtime["B4"]
        code, _, err = self._run(
            ["add", "--kind", "rnd", "--flows", "B4", "--title", "T", "--hypothesis", "H", "--verdict", "REJECTED", "--summary", "S"]
        )
        self.assertEqual(code, 2)
        self.assertIn("B4", json.loads(err)["error"])
        self.assertFalse(self.journal.exists())

    def test_drift_statuses_prefers_adopted_anchor_and_strict_exit(self) -> None:
        adopted = self._add("X5")
        self.runtime["X5"]["swing_left"] = 5
        self._add("X5", verdict="REJECTED")
        self._add("X7", verdict="MONITOR")
        self._add("B4", verdict="INCONCLUSIVE", extra=["--no-config-snapshot"])
        self.runtime["X7"]["live_mode"] = False
        code, out, _ = self._run(["drift", "--format", "json"])
        self.assertEqual(code, 0)
        rows = {r["flow"]: r for r in json.loads(out)["rows"]}
        self.assertEqual(rows["X5"]["status"], rj.DRIFT_DRIFTED)
        self.assertEqual(rows["X5"]["anchor_id"], adopted["id"])
        self.assertEqual(rows["X5"]["changes"], {"swing_left": {"journal": 3, "current": 5}})
        self.assertEqual(rows["X7"]["status"], rj.DRIFT_MATCH)
        self.assertEqual(rows["B4"]["status"], rj.DRIFT_NO_SNAPSHOT)
        code, _, _ = self._run(["drift", "--strict"])
        self.assertEqual(code, 3)
        code, out, _ = self._run(["drift", "--flows", "x7,Z9", "--strict"])
        self.assertEqual(code, 0)
        self.assertIn("| X7 | MATCH |", out)
        self.assertIn("| Z9 | UNKNOWN_FLOW |", out)


class TestResearchJournalConfigHelpers(unittest.TestCase):
    def test_strategy_hash_ignores_operational_keys_and_order(self) -> None:
        a = {"swing_left": 2, "displacement_mult": 0.5, "live_mode": True, "enabled": True, "db_path": "a", "name": "x", "initial_balance": 40}
        b = {"displacement_mult": 0.5, "swing_left": 2, "live_mode": False, "enabled": False, "db_path": "b", "name": "y", "initial_balance": 1}
        self.assertEqual(rj.strategy_hash(a), rj.strategy_hash(b))
        self.assertEqual(len(rj.strategy_hash(a)), 16)
        self.assertEqual(rj.diff_strategy_keys(a, b), [])
        c = dict(a, swing_left=3, new_gate=1)
        self.assertEqual(rj.diff_strategy_keys(a, c), ["new_gate", "swing_left"])

    def test_compute_drift_no_entry_and_empty_journal(self) -> None:
        rows = rj.compute_drift([], {"X1": {"swing_left": 2}})
        self.assertEqual(rows[0]["status"], rj.DRIFT_NO_ENTRY)
        self.assertEqual(rows[0]["current_hash"], rj.strategy_hash({"swing_left": 2}))

    def test_resolve_seed_configs_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "s.json"
            p.write_text("[]", encoding="utf-8")
            with self.assertRaises(rj.JournalError):
                rj.resolve_seed_configs(p)
            with self.assertRaises(rj.JournalError):
                rj.resolve_seed_configs(Path(tmp) / "missing.json")

    def test_real_effective_runtime_resolver_covers_seed_flows(self) -> None:
        configs, source, _ = rj.resolve_effective_runtime_configs()
        self.assertEqual(source, rj.SOURCE_EFFECTIVE_RUNTIME)
        self.assertTrue(set(rj.load_known_flows()).issubset(set(configs)))
        json.dumps(configs)


if __name__ == "__main__":
    unittest.main()
