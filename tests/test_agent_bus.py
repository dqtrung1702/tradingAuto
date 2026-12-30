from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from scripts import research_journal as rj
from tools import agent_bus as ab

NOW = datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc)

SEED = {
    "X1": {"flow_id": "X1", "symbol": "XAUUSDc", "enabled": True, "live_mode": True, "name": "XAU X1"},
    "X5": {"flow_id": "X5", "symbol": "XAUUSDc", "enabled": True, "live_mode": True, "name": "XAU X5"},
    "B7": {"flow_id": "B7", "symbol": "BTCUSDc", "enabled": True, "live_mode": False, "name": "BTC B7"},
    "T1": {"flow_id": "T1", "symbol": "USTECc", "enabled": False, "live_mode": False, "name": "TEC T1"},
}

CURRENT = {
    "X1": {"flow_id": "X1", "symbol": "XAUUSDc", "trigger_tf": "15min", "swing_left": 3},
    "X5": {"flow_id": "X5", "symbol": "XAUUSDc", "trigger_tf": "15min", "swing_left": 4},
    "B7": {"flow_id": "B7", "symbol": "BTCUSDc", "trigger_tf": "5min", "swing_left": 2},
    "T1": {"flow_id": "T1", "symbol": "USTECc", "trigger_tf": "5min", "swing_left": 2, "enabled": False, "live_mode": False},
}


def _resolver():
    return json.loads(json.dumps(CURRENT)), rj.SOURCE_EFFECTIVE_RUNTIME, []


def _decision(param, decision, *, to=None, d_exp=0.0, failed=None, cli=None):
    return {
        "param": param,
        "live": 3,
        "decision": decision,
        "to": to,
        "delta_exp_r": d_exp,
        "delta_sum_r": d_exp * 10,
        "affected_trades": 4,
        "trigger_mode": "standard",
        "reason": "r",
        "failed": failed or [],
        "cli": cli,
    }


def _flow_rec(fid, symbol, *, live, decisions, apply=None, n=10, exp=0.2, status="ok", coverage=True):
    return {
        "flow_id": fid,
        "symbol": symbol,
        "enabled": True,
        "live_mode": live,
        "status": status,
        "coverage_ok": coverage,
        "window_days": 14,
        "baseline": {"n": n, "exp": exp, "pf": 1.5, "wr": 0.5, "sum_r": n * exp, "max_dd": 1.2, "oos_n": 3},
        "decisions": decisions,
        "apply": apply or [],
    }


def _parity(run_id, generated, per_flow, *, match=True):
    return {
        "generated_at_utc": generated,
        "run_id": run_id,
        "start_utc": "2026-12-23T21:00:00+00:00",
        "end_utc": generated,
        "status": "ALERT" if any(v.get("LOGIC_PARITY_ALERT") for v in per_flow.values()) else "PASS",
        "summary": {"counts": {"MATCHED_CLEAN": 1}},
        "per_flow": per_flow,
        "items": [
            {"category": "LOGIC_PARITY_ALERT", "flow_id": fid, "detail": "x"}
            for fid, v in per_flow.items()
            if v.get("LOGIC_PARITY_ALERT")
        ]
        + [{"category": "MATCHED_CLEAN", "flow_id": "X1", "detail": "ok"}],
        "config_and_storage_audit": {"config_hash_match": match, "degraded": False},
    }


def _journal_entry(eid, logged, kind, flows, verdict, *, tested="", review=None, snapshot=None, hashes=None):
    return {
        "id": eid,
        "logged_at_utc": logged,
        "kind": kind,
        "flows": flows,
        "title": f"title {eid}",
        "hypothesis": "h",
        "params_tested": tested,
        "params_proven": "",
        "verdict": verdict,
        "review_after_utc": review,
        "config_hash": hashes or {},
        "config_snapshot": snapshot or {},
    }


def _write(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(payload, str):
        path.write_text(payload, encoding="utf-8")
    else:
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _make_root(tmp: Path, *, parity=None, promotion=None, journal=None) -> Path:
    root = tmp
    _write(root / "configs" / "flows_seed.json", SEED)
    recs = {
        "generated_at": "2026-12-24T03:00:00+00:00",
        "provenance": {"run_id": "tune_1"},
        "apply": ["update X5 swing_left 5"],
        "symbols": {
            "XAUUSDc": {
                "status": "ok",
                "coverage_ok": True,
                "baseline": {"n": 20, "exp": 0.1},
                "decisions": {"displacement_mult": _decision("displacement_mult", "change", to=0.6, d_exp=0.2, cli="cmd-core")},
                "apply": [],
            }
        },
        "specialized_flows": {
            "X1": _flow_rec("X1", "XAUUSDc", live=True, decisions={"swing_left": _decision("swing_left", "keep", to=4, d_exp=0.05, failed=["n>=12"])}),
            "X5": _flow_rec(
                "X5",
                "XAUUSDc",
                live=True,
                decisions={
                    "swing_left": _decision("swing_left", "change", to=5, d_exp=0.3, cli="update X5 swing_left 5"),
                    "displacement_mult": _decision("displacement_mult", "keep", to=0.7, d_exp=-0.1, failed=["x"]),
                },
                apply=["update X5 swing_left 5"],
            ),
            "B7": _flow_rec("B7", "BTCUSDc", live=False, decisions={}, n=5, exp=-0.1),
            "T1": _flow_rec("T1", "USTECc", live=False, decisions={}, status="no_data", coverage=False),
        },
    }
    _write(root / "data" / "tuning" / "recommendations.json", recs)
    _write(
        root / "scratch" / "parity_audits" / "latest_drift.json",
        parity
        if parity is not None
        else _parity(
            "run_A",
            "2026-12-24T03:30:00+00:00",
            {
                "B7": {"flow_id": "B7", "symbol": "BTCUSDc", "LOGIC_PARITY_ALERT": 1, "MATCHED_CLEAN": 0},
                "X5": {"flow_id": "X5", "symbol": "XAUUSDc", "LIFECYCLE_DRIFT": 1, "MATCHED_CLEAN": 1},
                "X1": {"flow_id": "X1", "symbol": "XAUUSDc", "MATCHED_CLEAN": 1},
            },
        ),
    )
    state = {
        "flow_modes": {
            "XAUUSDc:X1": {"mode": "LIVE", "role": "poi"},
            "XAUUSDc:X5": {"mode": "LIVE", "role": "sfp"},
            "BTCUSDc:B7": {"mode": "PAPER", "role": "flip"},
            "USTECc:T1": {"mode": "PAPER", "role": "div"},
        },
        "rolling_7d_health": {
            "live_7d": {"n": 10, "wr": 50.0, "pf": 1.1, "net_usc": 5},
            "paper_isolated_7d": {"n": 4, "wr": 75.0, "pf": 2.0, "net_usc": 9},
            "losing_streak_flows": [{"flow": "X1", "streak": 3}, {"flow": "X5", "streak": 2}],
            "top_blocked_gates_24h": [{"flow": "X1", "gate": "antitrap_shield", "count": 2}],
        },
        "liquidity_and_macro_memory": {"upcoming_blackouts": [{"x": 1}]},
    }
    _write(root / "data" / "routine_context_state.json", state)
    monthly = {
        "generated_at": "2026-12-01T00:00:00+00:00",
        "flags": ["flag-a", "flag-b", "flag-c", "flag-d"],
        "flow_promotion_scorecard": [
            {"flow_id": "X1", "verdict": "DEMOTE_TO_PAPER", "live_stats": {"n": 11, "pf": 0.12}, "paper_stats": {}, "sl_drift": {"drift_status": "WATCH", "alert": False}, "note": "bad"},
            {"flow_id": "B7", "verdict": "KEEP_IN_PAPER", "live_stats": {}, "paper_stats": {"n": 3}, "sl_drift": {"drift_status": "STABLE"}, "note": ""},
        ],
    }
    _write(root / "data" / "tuning" / "monthly_audit_summary.json", monthly)
    if promotion is not None:
        _write(root / "data" / "agent_bus" / "inputs" / "promotion_latest.json", promotion)
    x5_hash = rj.strategy_hash(CURRENT["X5"])
    entries = journal if journal is not None else [
        _journal_entry("rj_snap", "2026-12-20T00:00:00+00:00", "config_change", ["X1", "X5", "B7"], "MONITOR", snapshot={"X1": dict(CURRENT["X1"], trigger_tf="5min"), "X5": CURRENT["X5"], "B7": CURRENT["B7"]}),
        _journal_entry("rj_rej", "2026-12-21T00:00:00+00:00", "plateau", ["X5"], "REJECTED", tested="X5 swing_left=5 plateau", hashes={"X5": x5_hash}),
        _journal_entry("rj_adopt", "2026-11-01T00:00:00+00:00", "rnd", ["X1"], "ADOPTED", review="2026-12-01T00:00:00+00:00"),
        _journal_entry("rj_prog", "2026-11-20T00:00:00+00:00", "autopsy", ["B7"], "IN_PROGRESS"),
    ]
    _write(root / "data" / "research" / "research_journal.jsonl", "".join(json.dumps(e) + "\n" for e in entries))
    _write(
        root / "data" / "tuning" / "param_changes.jsonl",
        json.dumps({"logged_at": "2026-12-22T21:15:48+00:00", "symbol": "XAUUSDc", "flow": "X5", "param": "swing_left", "old": 3, "new": 4}) + "\n"
        + json.dumps({"logged_at": "2026-10-01T00:00:00+00:00", "symbol": "XAUUSDc", "flow": "X5", "param": "swing_left", "old": 2, "new": 3}) + "\n",
    )
    _write(
        root / "reports" / "tuning_report_latest.md",
        "# REPORT\n## XAUUSDc\n### XAUUSDc [X5] — X5 title\nline-x5-a\n#### sub\nline-x5-b\n### XAUUSDc [X1] — X1 title\nline-x1\n## BTCUSDc\n### BTCUSDc [B7] — B7\nline-b7\n",
    )
    return root


def _build(root: Path, now: datetime = NOW, **kw):
    return ab.build(root, now=now, config_resolver=_resolver, **kw)


def _append_journal(root: Path, entry: dict) -> None:
    with (root / "data" / "research" / "research_journal.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")


class AgentBusBuildTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_root(Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_build_writes_digest_cards_history_and_is_compact(self) -> None:
        res = _build(self.root)
        paths = ab.BusPaths(self.root)
        self.assertTrue(paths.digest.exists())
        self.assertTrue((paths.history / "digest_20261224.json").exists())
        self.assertEqual(sorted(p.stem for p in paths.cards.glob("*.json")), ["B7", "T1", "X1", "X5"])
        digest = res["digest"]
        self.assertEqual(digest["schema"], ab.DIGEST_SCHEMA)
        self.assertEqual(digest["counts"]["flows"], 4)
        self.assertLess(len(ab.render_digest_md(digest).encode("utf-8")), 4096)
        for card_path in paths.cards.glob("*.json"):
            self.assertLess(card_path.stat().st_size, 6144)
        self.assertEqual(digest["global"]["tuning_run_id"], "tune_1")
        self.assertEqual(digest["global"]["apply_count"], 1)
        self.assertEqual(digest["global"]["upcoming_blackouts"], 1)
        self.assertEqual(len(digest["global"]["monthly_flags"]), 3)
        self.assertEqual(digest["global"]["symbol_candidates"][0]["symbol"], "XAUUSDc")
        self.assertEqual(digest["global"]["symbol_candidates"][0]["cli"], "cmd-core")

    def test_attention_sorted_by_severity_then_live_first(self) -> None:
        digest = _build(self.root)["digest"]
        order = [a["flow"] for a in digest["attention"]]
        self.assertEqual(order[0], "B7")
        self.assertEqual(digest["attention"][0]["sev"], "critical")
        self.assertLess(order.index("X1"), order.index("X5"))
        self.assertEqual(digest["attention"][order.index("X1")]["sev"], "high")
        self.assertEqual(digest["attention"][order.index("X5")]["sev"], "warn")
        self.assertNotIn("T1", order)
        self.assertIn("T1", digest["healthy"])

    def test_flags_per_flow(self) -> None:
        cards = _build(self.root)["cards"]
        b7 = cards["B7"]
        self.assertIn("PARITY_LOCKED", b7["flags"])
        self.assertIn("PARITY_LOGIC_ALERT", b7["flags"])
        self.assertIn("IN_PROGRESS_STALE", b7["flags"])
        self.assertEqual(b7["severity"], "critical")
        self.assertEqual(b7["mode"], "PAPER")
        x5 = cards["X5"]
        self.assertIn("LIFECYCLE_DRIFT", x5["flags"])
        self.assertIn("TUNING_CANDIDATE", x5["flags"])
        self.assertIn("CANDIDATE_PREVIOUSLY_REJECTED", x5["flags"])
        self.assertNotIn("PARITY_LOCKED", x5["flags"])
        self.assertNotIn("LOSING_STREAK", x5["flags"])
        cand = x5["tuning"]["candidates"][0]
        self.assertEqual(cand["param"], "swing_left")
        self.assertEqual(cand["cli"], "update X5 swing_left 5")
        self.assertEqual(cand["prior_rejections"], [{"id": "rj_rej", "at": "2026-12-21T00:00", "same_config": True}])
        self.assertEqual(x5["tuning"]["near_misses"], [])
        self.assertEqual(x5["drift"]["status"], rj.DRIFT_MATCH)
        self.assertEqual(len(x5["ops"]["param_changes_30d"]), 1)
        x1 = cards["X1"]
        for flag in ("DEMOTE_CANDIDATE", "SL_DRIFT_WATCH", "CONFIG_DRIFTED", "REVIEW_DUE", "LOSING_STREAK"):
            self.assertIn(flag, x1["flags"])
        self.assertEqual(x1["drift"]["keys"], ["trigger_tf"])
        self.assertEqual(x1["ops"]["blocked_24h"], [{"gate": "antitrap_shield", "n": 2}])
        self.assertEqual(x1["tuning"]["near_misses"][0]["param"], "swing_left")
        self.assertEqual(x1["promotion"]["source"], "monthly")
        t1 = cards["T1"]
        self.assertEqual(t1["mode"], "OFF")
        self.assertNotIn("DATA_DEGRADED", t1["flags"])

    def test_runtime_config_overrides_state_and_recommendations_mode(self) -> None:
        global CURRENT
        saved = CURRENT
        try:
            CURRENT = dict(saved, B7=dict(saved["B7"], live_mode=True, enabled=True))
            cards = _build(self.root)["cards"]
            self.assertEqual(cards["B7"]["mode"], "LIVE")
            self.assertEqual(cards["T1"]["mode"], "OFF")
            self.assertEqual(cards["X5"]["mode"], "LIVE")
        finally:
            CURRENT = saved

    def test_seed_fallback_does_not_override_mode(self) -> None:
        def _boom():
            raise RuntimeError("down")

        cards = ab.build(self.root, now=NOW, config_resolver=_boom)["cards"]
        self.assertEqual(cards["B7"]["mode"], "PAPER")
        self.assertEqual(cards["T1"]["mode"], "PAPER")

    def test_data_degraded_flag_for_enabled_flow_with_bad_coverage(self) -> None:
        recs_path = self.root / "data" / "tuning" / "recommendations.json"
        recs = json.loads(recs_path.read_text(encoding="utf-8"))
        recs["specialized_flows"]["X1"]["coverage_ok"] = False
        _write(recs_path, recs)
        self.assertIn("DATA_DEGRADED", _build(self.root)["cards"]["X1"]["flags"])

    def test_prior_rejection_different_config_marked_not_same(self) -> None:
        global CURRENT
        saved = CURRENT
        try:
            CURRENT = dict(saved, X5=dict(saved["X5"], swing_left=6))
            cand = _build(self.root)["cards"]["X5"]["tuning"]["candidates"][0]
            self.assertFalse(cand["prior_rejections"][0]["same_config"])
        finally:
            CURRENT = saved

    def test_rejected_outside_lookback_ignored(self) -> None:
        entries = [_journal_entry("rj_old", "2026-08-01T00:00:00+00:00", "plateau", ["X5"], "REJECTED", tested="swing_left")]
        root = _make_root(Path(self._tmp.name) / "r2", journal=entries)
        cand = _build(root)["cards"]["X5"]["tuning"]["candidates"][0]
        self.assertNotIn("prior_rejections", cand)

    def test_events_deduplicated_and_tasks_not_duplicated_on_rebuild(self) -> None:
        first = _build(self.root)["digest"]
        self.assertTrue(first["build"]["new_events"])
        created = first["build"]["tasks"]["created"]
        self.assertTrue(created)
        second = _build(self.root, now=NOW + timedelta(hours=1))["digest"]
        self.assertEqual(second["build"]["new_events"], [])
        self.assertEqual(second["build"]["tasks"]["created"], [])
        tasks = ab.task_list(self.root, status="ALL")
        keys = [(t["flow"], t["kind"]) for t in tasks]
        self.assertEqual(len(keys), len(set(keys)))

    def test_router_maps_flags_to_task_kinds_and_priorities(self) -> None:
        _build(self.root)
        tasks = {(t["flow"], t["kind"]): t for t in ab.task_list(self.root, status="OPEN")}
        self.assertIn(("B7", "parity_investigation"), tasks)
        self.assertEqual(tasks[("B7", "parity_investigation")]["priority"], 4)
        self.assertIn(("X1", "autopsy"), tasks)
        self.assertEqual(tasks[("X1", "autopsy")]["priority"], 4)
        self.assertIn(("X1", "rollback_test"), tasks)
        self.assertEqual(tasks[("X1", "rollback_test")]["priority"], 3)
        self.assertIn(("X1", "config_change"), tasks)
        self.assertIn(("X5", "parity_investigation"), tasks)
        self.assertNotIn(("X5", "autopsy"), tasks)
        self.assertTrue(all(t["context_cmd"].endswith(f"--flows {t['flow']}") for t in tasks.values()))
        card = ab.load_cards(self.root, ["X1"])["cards"]["X1"]
        self.assertEqual({t["kind"] for t in card["open_tasks"]}, {"autopsy", "rollback_test", "config_change"})

    def test_new_parity_run_merges_into_open_task(self) -> None:
        _build(self.root)
        _write(
            self.root / "scratch" / "parity_audits" / "latest_drift.json",
            _parity("run_B", "2026-12-25T03:30:00+00:00", {"X5": {"flow_id": "X5", "symbol": "XAUUSDc", "LIFECYCLE_DRIFT": 2}}),
        )
        res = _build(self.root, now=NOW + timedelta(days=1))["digest"]
        self.assertTrue(res["build"]["tasks"]["merged"])
        x5_tasks = [t for t in ab.task_list(self.root, status="ALL", flow="X5") if t["kind"] == "parity_investigation"]
        self.assertEqual(len(x5_tasks), 1)

    def test_open_tasks_expire_after_ttl(self) -> None:
        _build(self.root)
        paths = ab.BusPaths(self.root)
        result = ab.route_events(paths, [], NOW + timedelta(days=ab.DEFAULT_TASK_TTL_DAYS + 1))
        self.assertTrue(result["expired"])
        self.assertEqual(ab.task_list(self.root, status="OPEN"), [])

    def test_no_route_skips_task_creation(self) -> None:
        digest = _build(self.root, route=False)["digest"]
        self.assertTrue(digest["build"]["new_events"])
        self.assertEqual(ab.task_list(self.root, status="ALL"), [])

    def test_write_false_leaves_disk_untouched(self) -> None:
        _build(self.root, write=False)
        self.assertFalse(ab.BusPaths(self.root).bus.exists())

    def test_missing_seed_fails_closed(self) -> None:
        (self.root / "configs" / "flows_seed.json").unlink()
        with self.assertRaises(ab.BusError):
            _build(self.root)

    def test_missing_optional_sources_degrade_not_crash(self) -> None:
        (self.root / "scratch" / "parity_audits" / "latest_drift.json").unlink()
        (self.root / "data" / "tuning" / "monthly_audit_summary.json").unlink()
        (self.root / "data" / "routine_context_state.json").unlink()
        digest = _build(self.root)["digest"]
        self.assertIn("parity:missing", digest["degraded"])
        self.assertIn("monthly:missing", digest["degraded"])
        self.assertIsNone(digest["global"]["parity"])
        card = ab.load_cards(self.root, ["X1"])["cards"]["X1"]
        self.assertEqual(card["parity"], {"covered": False, "report": "missing"})
        self.assertEqual(card["mode"], "LIVE")

    def test_invalid_json_source_reported(self) -> None:
        _write(self.root / "data" / "tuning" / "monthly_audit_summary.json", "{not json")
        digest = _build(self.root)["digest"]
        self.assertIn("monthly:invalid", digest["degraded"])
        self.assertEqual(digest["sources"]["monthly"]["status"], "invalid")

    def test_drift_resolver_failure_falls_back_to_seed_and_is_reported(self) -> None:
        def _boom():
            raise RuntimeError("sqlite down")

        res = ab.build(self.root, now=NOW, config_resolver=_boom)
        self.assertEqual(res["digest"]["drift_source"], rj.SOURCE_FLOWS_SEED)
        self.assertTrue(any("effective_runtime_unavailable" in d for d in res["digest"]["degraded"]))

    def test_untrusted_parity_creates_no_lock(self) -> None:
        root = _make_root(
            Path(self._tmp.name) / "r3",
            parity=_parity("run_X", "2026-12-24T03:30:00+00:00", {"B7": {"flow_id": "B7", "symbol": "BTCUSDc", "LOGIC_PARITY_ALERT": 2}}, match=False),
        )
        res = _build(root)
        self.assertEqual(res["digest"]["locks"], [])
        self.assertIn("parity:config_hash_mismatch_or_degraded", res["digest"]["degraded"])
        self.assertEqual(res["cards"]["B7"]["parity"]["report"], "untrusted")
        self.assertNotIn("PARITY_LOGIC_ALERT", res["cards"]["B7"]["flags"])

    def test_promotion_input_preferred_over_monthly(self) -> None:
        promo = {
            "scorecard": [
                {"flow_id": "B7", "verdict": "PROMOTE_TO_LIVE", "live_stats": {}, "paper_stats": {"n": 16, "pf": 1.6}, "sl_drift": {"drift_status": "STABLE"}, "note": "good"},
                {"flow_id": "X5", "verdict": "KEEP_LIVE", "live_stats": {"n": 9}, "paper_stats": {}, "sl_drift": {"drift_status": "STABLE"}},
            ],
            "creeping_sl_alerts": [{"flow_id": "X5"}],
        }
        root = _make_root(Path(self._tmp.name) / "r4", promotion=promo)
        cards = _build(root)["cards"]
        self.assertEqual(cards["B7"]["promotion"]["source"], "promotion")
        self.assertIn("PROMOTE_READY", cards["B7"]["flags"])
        self.assertIn("CREEPING_SL", cards["X5"]["flags"])
        self.assertEqual(cards["X1"]["promotion"], {})
        self.assertNotIn("DEMOTE_CANDIDATE", cards["X1"]["flags"])

    def test_stale_cards_removed_when_flow_leaves_roster(self) -> None:
        _build(self.root)
        seed = dict(SEED)
        seed.pop("T1")
        _write(self.root / "configs" / "flows_seed.json", seed)
        recs_path = self.root / "data" / "tuning" / "recommendations.json"
        recs = json.loads(recs_path.read_text(encoding="utf-8"))
        recs["specialized_flows"].pop("T1")
        _write(recs_path, recs)
        _build(self.root)
        self.assertFalse((ab.BusPaths(self.root).cards / "T1.json").exists())


class AgentBusLockTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_root(Path(self._tmp.name))
        _build(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _set_parity(self, run_id: str, generated: str, per_flow: dict) -> None:
        _write(self.root / "scratch" / "parity_audits" / "latest_drift.json", _parity(run_id, generated, per_flow))

    def test_lock_created_and_found_by_flow_and_symbol(self) -> None:
        self.assertEqual([l["flow"] for l in ab.find_blocking_locks(self.root, flow="b7")], ["B7"])
        self.assertEqual([l["flow"] for l in ab.find_blocking_locks(self.root, symbol="BTCUSDc")], ["B7"])
        self.assertEqual(ab.find_blocking_locks(self.root, flow="X5"), [])
        self.assertEqual(ab.find_blocking_locks(self.root, symbol="XAUUSDc"), [])
        self.assertEqual(ab.find_blocking_locks(self.root), [])

    def test_same_run_does_not_release(self) -> None:
        _build(self.root, now=NOW + timedelta(hours=2))
        self.assertEqual(len(ab.find_blocking_locks(self.root, flow="B7")), 1)

    def test_newer_clean_parity_run_releases(self) -> None:
        self._set_parity("run_B", "2026-12-25T03:30:00+00:00", {"B7": {"flow_id": "B7", "symbol": "BTCUSDc", "MATCHED_CLEAN": 1}})
        digest = _build(self.root, now=NOW + timedelta(days=1))["digest"]
        self.assertEqual(digest["build"]["locks_released"], ["B7"])
        self.assertEqual(ab.find_blocking_locks(self.root, flow="B7"), [])
        events = ab._read_events(ab.BusPaths(self.root))
        self.assertTrue(any(e["type"] == "PARITY_LOCK_RELEASED" and e["flow"] == "B7" for e in events))
        locks = json.loads(ab.BusPaths(self.root).locks.read_text(encoding="utf-8"))
        self.assertEqual(locks["released"][-1]["released_by"], "parity_clean:run_B")

    def test_newer_run_not_covering_flow_keeps_lock(self) -> None:
        self._set_parity("run_B", "2026-12-25T03:30:00+00:00", {"X1": {"flow_id": "X1", "MATCHED_CLEAN": 1}})
        _build(self.root, now=NOW + timedelta(days=1))
        self.assertEqual(len(ab.find_blocking_locks(self.root, flow="B7")), 1)

    def test_repeated_alert_keeps_original_since(self) -> None:
        self._set_parity("run_B", "2026-12-25T03:30:00+00:00", {"B7": {"flow_id": "B7", "symbol": "BTCUSDc", "LOGIC_PARITY_ALERT": 1}})
        _build(self.root, now=NOW + timedelta(days=1))
        lock = ab.find_blocking_locks(self.root, flow="B7")[0]
        self.assertEqual(lock["parity_run_id"], "run_A")
        self.assertEqual(lock["last_alert_run_id"], "run_B")

    def test_journal_investigation_releases_only_valid_entries(self) -> None:
        _append_journal(self.root, _journal_entry("rj_inc", "2026-12-24T05:00:00+00:00", "parity_investigation", ["B7"], "INCONCLUSIVE"))
        _append_journal(self.root, _journal_entry("rj_all", "2026-12-24T05:00:00+00:00", "parity_investigation", ["ALL"], "ADOPTED"))
        _append_journal(self.root, _journal_entry("rj_before", "2026-12-24T01:00:00+00:00", "parity_investigation", ["B7"], "ADOPTED"))
        _append_journal(self.root, _journal_entry("rj_kind", "2026-12-24T05:00:00+00:00", "rnd", ["B7"], "ADOPTED"))
        _build(self.root, now=NOW + timedelta(hours=3))
        self.assertEqual(len(ab.find_blocking_locks(self.root, flow="B7")), 1)
        _append_journal(self.root, _journal_entry("rj_ok", "2026-12-24T06:00:00+00:00", "parity_investigation", ["B7"], "MONITOR"))
        _build(self.root, now=NOW + timedelta(hours=4))
        self.assertEqual(ab.find_blocking_locks(self.root, flow="B7"), [])
        locks = json.loads(ab.BusPaths(self.root).locks.read_text(encoding="utf-8"))
        self.assertEqual(locks["released"][-1]["released_by"], "journal:rj_ok")

    def test_corrupt_locks_file_fails_closed(self) -> None:
        ab.BusPaths(self.root).locks.write_text("{broken", encoding="utf-8")
        with self.assertRaises(ab.BusError):
            ab.find_blocking_locks(self.root, flow="B7")
        with self.assertRaises(ab.BusError):
            _build(self.root)

    def test_wrong_schema_locks_file_fails_closed(self) -> None:
        ab.BusPaths(self.root).locks.write_text(json.dumps({"locks": "x"}), encoding="utf-8")
        with self.assertRaises(ab.BusError):
            ab.find_blocking_locks(self.root, flow="B7")

    def test_missing_locks_file_means_no_lock(self) -> None:
        ab.BusPaths(self.root).locks.unlink()
        self.assertEqual(ab.find_blocking_locks(self.root, flow="B7"), [])


class AgentBusReadTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_root(Path(self._tmp.name))
        _build(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_digest_fails_closed_when_source_changes(self) -> None:
        self.assertEqual(ab.load_digest(self.root)["stale_sources"], [])
        _append_journal(self.root, _journal_entry("rj_new", "2026-12-24T05:00:00+00:00", "rnd", ["X5"], "MONITOR"))
        with self.assertRaises(ab.BusError):
            ab.load_digest(self.root)
        with self.assertRaises(ab.BusError):
            ab.load_cards(self.root, ["X5"])
        self.assertEqual(ab.load_digest(self.root, allow_stale=True)["stale_sources"], ["research_journal"])

    def test_digest_stale_when_source_appears(self) -> None:
        _write(ab.BusPaths(self.root).promotion_input, {"scorecard": []})
        self.assertEqual(ab.load_digest(self.root, allow_stale=True)["stale_sources"], ["promotion"])

    def test_digest_missing_raises(self) -> None:
        ab.BusPaths(self.root).digest.unlink()
        with self.assertRaises(ab.BusError):
            ab.load_digest(self.root)

    def test_load_cards_unknown_flow_raises(self) -> None:
        with self.assertRaises(ab.BusError):
            ab.load_cards(self.root, ["X5", "ZZ9"])

    def test_detail_sections(self) -> None:
        tuning = ab.detail(self.root, "x5", "tuning")
        self.assertEqual(tuning["run_id"], "tune_1")
        self.assertIn("swing_left", tuning["flow"]["decisions"])
        parity = ab.detail(self.root, "B7", "parity")
        self.assertEqual(parity["per_flow"]["LOGIC_PARITY_ALERT"], 1)
        self.assertTrue(all(i["flow_id"] == "B7" for i in parity["items"]))
        promo = ab.detail(self.root, "X1", "promotion")
        self.assertEqual(promo["source"], "monthly")
        self.assertEqual(promo["entry"]["verdict"], "DEMOTE_TO_PAPER")
        journal = ab.detail(self.root, "X1", "journal")
        self.assertEqual([e["id"] for e in journal], ["rj_snap", "rj_adopt"])
        self.assertNotIn("config_snapshot", journal[0])
        with_snap = ab.detail(self.root, "X1", "journal", with_snapshot=True)
        self.assertIn("config_snapshot", with_snap[0])
        report = ab.detail(self.root, "X5", "report")
        self.assertIn("line-x5-a", report)
        self.assertIn("line-x5-b", report)
        self.assertNotIn("line-x1", report)
        self.assertEqual(ab.detail(self.root, "ZZ9", "report"), "")
        with self.assertRaises(ab.BusError):
            ab.detail(self.root, "X5", "bogus")

    def test_md_section_last_heading_runs_to_end(self) -> None:
        text = "## A\n### S [B7]\nb\n"
        self.assertEqual(ab._md_section(text, "B7"), "### S [B7]\nb")

    def test_rollup_counts_history(self) -> None:
        _build(self.root, now=NOW + timedelta(days=1))
        out = ab.rollup(self.root, days=30, now=NOW + timedelta(days=1))
        self.assertEqual(out["snapshots"], 2)
        self.assertEqual(out["per_flow"]["B7"]["days_in_attention"], 2)
        self.assertEqual(out["per_flow"]["B7"]["flags"]["PARITY_LOCKED"], 2)
        self.assertGreater(out["event_counts"]["PARITY_LOGIC_ALERT"], 0)
        self.assertGreater(out["task_counts"]["OPEN"], 0)
        self.assertNotIn("T1", out["per_flow"])

    def test_rollup_window_excludes_old_snapshots(self) -> None:
        out = ab.rollup(self.root, days=5, now=NOW + timedelta(days=40))
        self.assertEqual(out["snapshots"], 0)


class AgentBusTaskTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_root(Path(self._tmp.name))
        _build(self.root)
        self.task = next(t for t in ab.task_list(self.root) if t["flow"] == "B7" and t["kind"] == "parity_investigation")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_complete_requires_valid_journal_evidence(self) -> None:
        tid = self.task["id"]
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_missing")
        _append_journal(self.root, _journal_entry("rj_other_flow", "2026-12-24T06:00:00+00:00", "parity_investigation", ["X5"], "ADOPTED"))
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_other_flow")
        _append_journal(self.root, _journal_entry("rj_wrong_kind", "2026-12-24T06:00:00+00:00", "rnd", ["B7"], "ADOPTED"))
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_wrong_kind")
        _append_journal(self.root, _journal_entry("rj_open", "2026-12-24T06:00:00+00:00", "parity_investigation", ["B7"], "IN_PROGRESS"))
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_open")
        _append_journal(self.root, _journal_entry("rj_early", "2026-12-24T03:59:00+00:00", "parity_investigation", ["B7"], "ADOPTED"))
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_early")
        _append_journal(self.root, _journal_entry("rj_good", "2026-12-24T06:00:00+00:00", "parity_investigation", ["B7"], "REJECTED"))
        done = ab.task_complete(self.root, task_id=tid, journal_id="rj_good", note="spread")
        self.assertEqual(done["status"], "DONE")
        self.assertEqual(done["verdict"], "REJECTED")
        with self.assertRaises(ab.BusError):
            ab.task_complete(self.root, task_id=tid, journal_id="rj_good")

    def test_complete_accepts_all_flows_entry(self) -> None:
        _append_journal(self.root, _journal_entry("rj_all", "2026-12-24T06:00:00+00:00", "parity_investigation", ["ALL"], "MONITOR"))
        self.assertEqual(ab.task_complete(self.root, task_id=self.task["id"], journal_id="rj_all")["status"], "DONE")

    def test_dismiss_requires_reason(self) -> None:
        with self.assertRaises(ab.BusError):
            ab.task_dismiss(self.root, task_id=self.task["id"], reason="  ")
        out = ab.task_dismiss(self.root, task_id=self.task["id"], reason="trùng")
        self.assertEqual(out["status"], "DISMISSED")
        with self.assertRaises(ab.BusError):
            ab.task_dismiss(self.root, task_id=self.task["id"], reason="again")

    def test_claim_order_and_kind_filter(self) -> None:
        first = ab.task_claim(self.root, agent="a1", now=NOW)
        self.assertEqual(first["status"], "CLAIMED")
        self.assertEqual(first["claimed_by"], "a1")
        self.assertEqual(first["priority"], max(t["priority"] for t in ab.task_list(self.root, status="ALL")))
        by_kind = ab.task_claim(self.root, kind="rollback_test", now=NOW)
        self.assertEqual(by_kind["kind"], "rollback_test")
        self.assertIsNone(ab.task_claim(self.root, kind="tournament", now=NOW))
        with self.assertRaises(ab.BusError):
            ab.task_claim(self.root, task_id=first["id"], now=NOW)
        with self.assertRaises(ab.BusError):
            ab.task_claim(self.root, task_id="T_missing", now=NOW)

    def test_claimed_task_not_expired_and_still_completable(self) -> None:
        claimed = ab.task_claim(self.root, task_id=self.task["id"], now=NOW)
        ab.route_events(ab.BusPaths(self.root), [], NOW + timedelta(days=30))
        self.assertEqual(next(t for t in ab.task_list(self.root, status="ALL") if t["id"] == claimed["id"])["status"], "CLAIMED")

    def test_task_add_manual_dedupe_and_all(self) -> None:
        created = ab.task_add(self.root, kind="tournament", flows=["X5,B7"], title="grid", source="monthly_2026_12", evidence=["reports/m.md"], now=NOW)
        self.assertEqual(sorted(t["flow"] for t in created), ["B7", "X5"])
        self.assertEqual(created[0]["evidence"], ["reports/m.md"])
        again = ab.task_add(self.root, kind="tournament", flows=["X5"], title="grid", source="monthly", now=NOW)
        self.assertEqual(again, [])
        all_created = ab.task_add(self.root, kind="deep_audit", flows=["ALL"], title="all", source="m", priority=9, now=NOW)
        self.assertEqual(sorted(t["flow"] for t in all_created), sorted(SEED))
        self.assertTrue(all(t["priority"] == 5 for t in all_created))
        with self.assertRaises(rj.JournalError):
            ab.task_add(self.root, kind="tournament", flows=["ZZ9"], title="x", source="m", now=NOW)
        with self.assertRaises(ab.BusError):
            ab.task_add(self.root, kind="bogus", flows=["X5"], title="x", source="m", now=NOW)

    def test_corrupt_tasks_file_fails_closed(self) -> None:
        ab.BusPaths(self.root).tasks.write_text(json.dumps({"tasks": {}}), encoding="utf-8")
        with self.assertRaises(ab.BusError):
            ab.task_list(self.root)


class AgentBusCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_root(Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with patch.object(rj, "resolve_effective_runtime_configs", side_effect=lambda *a, **k: _resolver()):
            with redirect_stdout(out), redirect_stderr(err):
                rc = ab.main(["--root-dir", str(self.root), *argv])
        return rc, out.getvalue(), err.getvalue()

    def test_cli_flow(self) -> None:
        rc, out, _ = self._run("digest")
        self.assertEqual(rc, 2)
        rc, out, _ = self._run("build", "--quiet")
        self.assertEqual(rc, 0)
        self.assertTrue(json.loads(out)["ok"])
        rc, out, _ = self._run("digest")
        self.assertEqual(rc, 0)
        self.assertIn("AGENT BUS DIGEST", out)
        rc, out, _ = self._run("digest", "--format", "json")
        self.assertEqual(json.loads(out)["schema"], ab.DIGEST_SCHEMA)
        rc, out, _ = self._run("card", "--flows", "x5")
        self.assertIn("X5", json.loads(out)["cards"])
        rc, out, _ = self._run("detail", "--flow", "X5", "--section", "report")
        self.assertIn("line-x5-a", out)
        rc, out, _ = self._run("events", "--since-hours", "1000000", "--min-severity", "critical")
        self.assertTrue(all(e["severity"] == "critical" for e in json.loads(out)))
        rc, out, _ = self._run("locks", "--flow", "B7")
        self.assertEqual(json.loads(out)[0]["flow"], "B7")
        rc, out, _ = self._run("task", "list")
        tasks = json.loads(out)
        self.assertTrue(tasks)
        rc, out, _ = self._run("task", "claim", "--id", tasks[0]["id"], "--agent", "cli")
        self.assertEqual(json.loads(out)["status"], "CLAIMED")
        rc, out, err = self._run("task", "complete", "--id", tasks[0]["id"], "--journal-id", "rj_missing")
        self.assertEqual(rc, 2)
        self.assertIn("BusError", err)
        rc, out, _ = self._run("task", "add", "--kind", "ab_test", "--flows", "X5", "--title", "t", "--evidence", "a,b")
        self.assertEqual(json.loads(out)[0]["evidence"], ["a", "b"])
        rc, out, _ = self._run("rollup", "--days", "30")
        self.assertEqual(json.loads(out)["window_days"], 30)


class UpdateParamsParityLockTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_root(Path(self._tmp.name))
        _build(self.root)
        from scripts import update_smc_params

        self.usp = update_smc_params

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_blocked_flow_returns_4(self) -> None:
        err = io.StringIO()
        with redirect_stderr(err):
            self.assertEqual(self.usp.enforce_parity_lock("B7", None, None, self.root), 4)
        self.assertIn("B7", err.getvalue())

    def test_unlocked_flow_passes(self) -> None:
        self.assertEqual(self.usp.enforce_parity_lock("X5", None, None, self.root), 0)
        self.assertEqual(self.usp.enforce_parity_lock(None, "XAUUSDc", None, self.root), 0)

    def test_symbol_level_update_blocked_by_flow_lock_on_symbol(self) -> None:
        with redirect_stderr(io.StringIO()):
            self.assertEqual(self.usp.enforce_parity_lock(None, "BTCUSDc", None, self.root), 4)

    def test_flow_update_ignores_symbol_of_other_locked_flow(self) -> None:
        self.assertEqual(self.usp.enforce_parity_lock("X5", "BTCUSDc", None, self.root), 0)

    def test_override_records_event(self) -> None:
        with redirect_stderr(io.StringIO()):
            self.assertEqual(self.usp.enforce_parity_lock("B7", None, "spread giãn đã xác minh", self.root), 0)
        events = ab._read_events(ab.BusPaths(self.root))
        ov = [e for e in events if e["type"] == "PARITY_LOCK_OVERRIDE"]
        self.assertEqual(len(ov), 1)
        self.assertEqual(ov[0]["reason"], "spread giãn đã xác minh")
        self.assertEqual(ov[0]["locks"], ["B7"])

    def test_blank_override_still_blocked(self) -> None:
        with redirect_stderr(io.StringIO()):
            self.assertEqual(self.usp.enforce_parity_lock("B7", None, "   ", self.root), 4)

    def test_corrupt_lock_file_fails_closed(self) -> None:
        ab.BusPaths(self.root).locks.write_text("{x", encoding="utf-8")
        with redirect_stderr(io.StringIO()):
            self.assertEqual(self.usp.enforce_parity_lock("X5", None, None, self.root), 4)

    def test_no_bus_dir_passes(self) -> None:
        empty = Path(self._tmp.name) / "empty"
        empty.mkdir()
        self.assertEqual(self.usp.enforce_parity_lock("B7", None, None, empty), 0)


class PromotionAuditJsonTests(unittest.TestCase):
    def test_main_writes_json_sidecar(self) -> None:
        from scripts import daily_flow_promotion_audit as dfp

        report = {"window_days": 30, "generated_at_vn": "x", "summary_counts": {}, "promote_candidates": [], "demote_alerts": [], "creeping_sl_alerts": [], "scorecard": [], "total_flows": 0}
        with tempfile.TemporaryDirectory() as tmp:
            md = Path(tmp) / "p.md"
            js = Path(tmp) / "bus" / "p.json"
            with patch.object(dfp, "evaluate_all_flows_promotion", return_value=report), patch.object(dfp, "get_settings") as gs:
                gs.return_value.paper_db_path = str(Path(tmp) / "db.sqlite3")
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(dfp.main(["--out", str(md), "--out-json", str(js)]), 0)
            self.assertEqual(json.loads(js.read_text(encoding="utf-8"))["window_days"], 30)
            self.assertTrue(md.exists())
            js.unlink()
            with patch.object(dfp, "evaluate_all_flows_promotion", return_value=report), patch.object(dfp, "get_settings") as gs:
                gs.return_value.paper_db_path = str(Path(tmp) / "db.sqlite3")
                with redirect_stdout(io.StringIO()):
                    dfp.main(["--out", str(md), "--out-json", str(js), "--no-write"])
            self.assertFalse(js.exists())


class McpBusToolTests(unittest.TestCase):
    def test_bus_tools(self) -> None:
        from tools import radartrading_mcp

        with tempfile.TemporaryDirectory() as tmp:
            root = _make_root(Path(tmp))
            _build(root)
            digest = radartrading_mcp.execute_mcp_tool("radartrading_bus_digest", {}, root_dir=root)
            self.assertEqual(digest["schema"], ab.DIGEST_SCHEMA)
            cards = radartrading_mcp.execute_mcp_tool("radartrading_bus_flow_cards", {"flows": "X5,B7"}, root_dir=root)
            self.assertEqual(sorted(cards["cards"]), ["B7", "X5"])
            det = radartrading_mcp.execute_mcp_tool("radartrading_bus_detail", {"flow": "x5", "section": "report"}, root_dir=root)
            self.assertEqual(det["flow"], "X5")
            self.assertIn("line-x5-a", det["data"])
            tasks = radartrading_mcp.execute_mcp_tool("radartrading_bus_tasks", {"flow": "B7"}, root_dir=root)
            self.assertTrue(all(t["flow"] == "B7" for t in tasks["tasks"]))
            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool("radartrading_bus_flow_cards", {"flows": ""}, root_dir=root)
            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool("radartrading_bus_detail", {"flow": "X5", "section": "bad"}, root_dir=root)
            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool("radartrading_bus_digest", {"extra": 1}, root_dir=root)
            with self.assertRaises(ValueError):
                radartrading_mcp.execute_mcp_tool("radartrading_bus_digest", {"allow_stale": "yes"}, root_dir=root)


class PromotionSupersessionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_demote_and_creeping_sl_remain_until_applied_strategy_change_then_clear(self) -> None:
        promo = {
            "generated_at_utc": "2026-12-24T01:00:00+00:00",
            "scorecard": [
                {
                    "flow_id": "X1",
                    "symbol": "XAUUSDc",
                    "configured_mode": "LIVE",
                    "verdict": "DEMOTE_TO_PAPER",
                    "live_stats": {"n": 11, "pf": 0.12, "net_usc": -517},
                    "paper_stats": {},
                    "sl_drift": {"drift_status": "WATCH", "alert": True},
                    "note": "Suy thoái Live",
                },
                {
                    "flow_id": "B7",
                    "symbol": "BTCUSDc",
                    "configured_mode": "PAPER",
                    "verdict": "PROMOTE_TO_LIVE",
                    "live_stats": {},
                    "paper_stats": {"n": 16, "pf": 1.65, "net_usc": 320},
                    "sl_drift": {"drift_status": "STABLE", "alert": False},
                    "note": "Paper đạt chuẩn",
                },
            ],
            "creeping_sl_alerts": [{"flow_id": "X1"}],
        }
        root = _make_root(Path(self._tmp.name) / "sup", promotion=promo)
        state_path = root / "data" / "routine_context_state.json"
        st_obj = json.loads(state_path.read_text(encoding="utf-8"))
        st_obj["updated_at_utc"] = "2026-12-24T01:00:00+00:00"
        st_obj["rolling_7d_health"]["losing_streak_flows"][0]["last_closed_utc"] = "2026-12-23T22:00:00+00:00"
        _write(state_path, st_obj)

        cards0 = _build(root, route=False)["cards"]
        self.assertIn("DEMOTE_CANDIDATE", cards0["X1"]["flags"])
        self.assertIn("CREEPING_SL", cards0["X1"]["flags"])
        self.assertIn("LOSING_STREAK", cards0["X1"]["flags"])
        self.assertIn("PROMOTE_READY", cards0["B7"]["flags"])

        _append_journal(
            root,
            {
                **_journal_entry("rj_mon", "2026-12-24T02:00:00+00:00", "autopsy", ["X1"], "MONITOR"),
                "applied": False,
            },
        )
        _append_journal(
            root,
            {
                **_journal_entry("rj_seed_only", "2026-12-24T02:10:00+00:00", "config_change", ["X1"], "ADOPTED"),
                "applied": True,
                "config_changed_keys": {},
            },
        )
        with (root / "data" / "tuning" / "param_changes.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "logged_at": "2026-12-24T02:15:00+00:00",
                        "symbol": "XAUUSDc",
                        "flow": "X1",
                        "param": "live_mode",
                        "old": False,
                        "new": True,
                    }
                )
                + "\n"
            )

        cards1 = _build(root, route=False)["cards"]
        self.assertIn("DEMOTE_CANDIDATE", cards1["X1"]["flags"])
        self.assertIn("CREEPING_SL", cards1["X1"]["flags"])

        _append_journal(
            root,
            {
                **_journal_entry("rj_fix_x1", "2026-12-24T02:30:00+00:00", "plateau", ["X1"], "ADOPTED"),
                "applied": True,
                "config_changed_keys": {"X1": ["trigger_tf", "macro_tf"]},
            },
        )
        with (root / "data" / "tuning" / "param_changes.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "logged_at": "2026-12-24T02:35:00+00:00",
                        "symbol": "BTCUSDc",
                        "flow": "B7",
                        "param": "displacement_mult",
                        "old": 0.5,
                        "new": 0.65,
                    }
                )
                + "\n"
            )

        res2 = _build(root, now=NOW + timedelta(days=8))
        cards2 = res2["cards"]
        self.assertTrue(cards2["X1"]["promotion"]["superseded"])
        self.assertEqual(cards2["X1"]["promotion"]["verdict"], "LIVE_WARMING_UP")
        self.assertEqual(cards2["X1"]["promotion"]["stale_verdict"], "DEMOTE_TO_PAPER")
        self.assertNotIn("DEMOTE_CANDIDATE", cards2["X1"]["flags"])
        self.assertNotIn("CREEPING_SL", cards2["X1"]["flags"])
        self.assertNotIn("SL_DRIFT_WATCH", cards2["X1"]["flags"])
        self.assertNotIn("LOSING_STREAK", cards2["X1"]["flags"])

        self.assertTrue(cards2["B7"]["promotion"]["superseded"])
        self.assertEqual(cards2["B7"]["promotion"]["verdict"], "ACCUMULATING_PAPER")
        self.assertNotIn("PROMOTE_READY", cards2["B7"]["flags"])

        open_autopsy_x1 = [
            t for t in ab.task_list(root, status="OPEN", flow="X1") if t["kind"] == "autopsy"
        ]
        self.assertEqual(open_autopsy_x1, [])


class AgentBusEnrichmentAndCacheTests(unittest.TestCase):
    def test_config_ledger_dedupe_sync_upgrade_and_read(self) -> None:
        from app.config_ledger import append_config_ledger_entry, read_config_ledger

        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp) / "data"
            old_cfg = {"flow_id": "X5", "symbol": "XAUUSDc", "trigger_tf": "15min", "swing_left": 3, "live_mode": True}
            new_cfg = {"flow_id": "X5", "symbol": "XAUUSDc", "trigger_tf": "15min", "swing_left": 4, "live_mode": True}
            self.assertIsNone(
                append_config_ledger_entry(
                    flow_id="X5",
                    symbol="XAUUSDc",
                    old_cfg=old_cfg,
                    new_cfg=old_cfg,
                    actor="cli",
                    data_dir_or_db=data_dir,
                    now_utc=NOW,
                )
            )
            rec1 = append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDc",
                old_cfg=old_cfg,
                new_cfg=new_cfg,
                actor="cli_update_smc_params",
                api_synced=False,
                data_dir_or_db=data_dir,
                now_utc=NOW,
            )
            assert rec1 is not None
            self.assertTrue(rec1["strategy_changed"])
            self.assertFalse(rec1["api_synced"])
            self.assertNotEqual(rec1["old_hash"], rec1["new_hash"])

            rec2 = append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDc",
                old_cfg=old_cfg,
                new_cfg=new_cfg,
                actor="webapp_runtime",
                api_synced=True,
                data_dir_or_db=data_dir,
                now_utc=NOW + timedelta(seconds=2),
            )
            assert rec2 is not None
            self.assertTrue(rec2["api_synced"])
            rows = read_config_ledger(data_dir_or_db=data_dir, flow_id="X5")
            self.assertEqual(len(rows), 1)
            self.assertTrue(rows[0]["api_synced"])

    def test_dataset_funnel_session_overlap_gate_counterfactual_boss_and_manifests(self) -> None:
        import pandas as pd
        import sqlite3
        from app.config_ledger import append_config_ledger_entry

        with tempfile.TemporaryDirectory() as tmp:
            root = _make_root(Path(tmp))
            ds_dir = root / "data" / "tuning" / "datasets"
            ds_dir.mkdir(parents=True, exist_ok=True)
            _write(
                ds_dir / "XAUUSDC_meta.json",
                {
                    "symbol": "XAUUSDc",
                    "l1_funnel": {
                        "3": {
                            "zones_total": 40,
                            "zones_retested": 18,
                            "zones_triggered": 6,
                            "antitrap": {"blocked": 5, "saved_sl": 4, "missed_win": 1, "net_r_saved": 2.5},
                        }
                    },
                },
            )
            _write(
                ds_dir / "FLOW_X1_meta.json",
                {"flow_id": "X1", "bars_trigger_window": 1200, "rows": 14, "live_params": {"swing_left": 3, "displacement_mult": 0.5}},
            )
            _write(
                ds_dir / "FLOW_X5_meta.json",
                {"flow_id": "X5", "bars_trigger_window": 900, "rows": 10, "live_params": {"swing_left": 4, "displacement_mult": 0.5}},
            )
            df_x1 = pd.DataFrame(
                [
                    {"swing_left": 3, "mss_ratio": 0.8, "session": "london", "r_flow": 1.6, "side": "buy", "entry_time": pd.Timestamp("2026-12-22T08:00:00Z")},
                    {"swing_left": 3, "mss_ratio": 0.7, "session": "us", "r_flow": -1.0, "side": "sell", "entry_time": pd.Timestamp("2026-12-22T15:00:00Z")},
                ]
            )
            df_x5 = pd.DataFrame(
                [
                    {"swing_left": 4, "mss_ratio": -1.0, "session": "london", "r_flow": 1.5, "side": "buy", "entry_time": pd.Timestamp("2026-12-22T08:15:00Z")},
                ]
            )
            df_x1.to_parquet(ds_dir / "FLOW_X1_signals.parquet")
            df_x5.to_parquet(ds_dir / "FLOW_X5_signals.parquet")

            ohlcv_p = root / "data" / "ohlcv" / "15min" / "XAUUSDC" / "data.parquet"
            ohlcv_p.parent.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(
                [
                    {"datetime": pd.Timestamp("2026-12-23T14:00:00Z"), "open": 3600.0, "high": 3625.0, "low": 3598.0, "close": 3620.0},
                    {"datetime": pd.Timestamp("2026-12-23T14:15:00Z"), "open": 3620.0, "high": 3630.0, "low": 3615.0, "close": 3628.0},
                ]
            ).to_parquet(ohlcv_p)
            _write(
                root / "data" / "tuning" / "live_journal.jsonl",
                json.dumps(
                    {
                        "logged_at": "2026-12-23T14:00:05+00:00",
                        "event": "blocked",
                        "symbol": "XAUUSDc",
                        "flow": "X5",
                        "gate": "sl_chase_filter",
                        "side": "sell",
                        "bar_time": "2026-12-23T13:45:00+00:00",
                        "entry": "3600.0",
                        "stop": "3615.0",
                    }
                )
                + "\n",
            )

            db_p = root / "data" / "paper_trading.sqlite3"
            conn = sqlite3.connect(str(db_p))
            conn.execute(
                "CREATE TABLE closed_trades (position_id TEXT PRIMARY KEY, realized_pnl REAL, entry_price REAL, stop_loss REAL, exit_price REAL, side TEXT)"
            )
            conn.execute("INSERT INTO closed_trades VALUES ('pos_loss_1', -20.0, 3600.0, 3610.0, 3610.0, 'sell')")
            conn.execute("INSERT INTO closed_trades VALUES ('pos_win_1', 30.0, 3600.0, 3590.0, 3615.0, 'buy')")
            conn.commit()
            conn.close()
            _write(
                root / "data" / "boss_reviews.jsonl",
                json.dumps(
                    {
                        "reviewed_at": "2026-12-23T10:00:00+00:00",
                        "status": "ok",
                        "signal_id": "X5:pos_loss_1",
                        "flow_id": "X5",
                        "review": {"decision": "NO_SETUP", "total_score": 40, "strongest_reason_against": "stretched"},
                    }
                )
                + "\n"
                + json.dumps(
                    {
                        "reviewed_at": "2026-12-23T12:00:00+00:00",
                        "status": "ok",
                        "signal_id": "X1:pos_win_1",
                        "flow_id": "X1",
                        "review": {"decision": "WAIT_SETUP", "total_score": 65, "strongest_reason_against": "wait close"},
                    }
                )
                + "\n",
            )

            append_config_ledger_entry(
                flow_id="X5",
                symbol="XAUUSDc",
                old_cfg={"flow_id": "X5", "symbol": "XAUUSDc", "swing_left": 3},
                new_cfg={"flow_id": "X5", "symbol": "XAUUSDc", "swing_left": 4},
                actor="cli_update_smc_params",
                api_synced=False,
                data_dir_or_db=root / "data",
                now_utc=NOW - timedelta(minutes=10),
            )

            bt_dir = root / "data" / "backtest_runs"
            bt_dir.mkdir(parents=True, exist_ok=True)
            _write(
                bt_dir / "run_20261224T030000Z_abc123.json",
                {
                    "run_id": "run_20261224T030000Z_abc123",
                    "generated_at_utc": "2026-12-24T03:00:00+00:00",
                    "start_utc": "2026-12-10T00:00:00+00:00",
                    "config_sha256": "sha_exact_1",
                    "effective_config": {"config_hash": "eff_hash_1", "flows": {"X5": {"symbol": "XAUUSDc"}}},
                    "cli_args": "scripts/backtest_live_parity.py --flows X5 --symbols XAUUSDc",
                    "trades": [{"flow_id": "X5", "outcome": "TP"}],
                },
            )

            res = _build(root)
            cards = res["cards"]
            digest = res["digest"]

            self.assertEqual(cards["X1"]["perf"]["funnel"]["zones"], 40)
            self.assertEqual(cards["X1"]["perf"]["by_session"]["london"]["n"], 1)
            self.assertEqual(cards["X1"]["perf"]["co_entry_overlap"]["peers"][0]["flow"], "X5")
            self.assertEqual(cards["X5"]["perf"]["co_entry_overlap"]["pct"], 100.0)
            self.assertEqual(cards["X5"]["ops"]["gate_stats_14d"][0]["saved_sl"], 1)
            self.assertEqual(cards["X5"]["ops"]["gate_stats_14d"][0]["net_saved_r"], 1.0)
            self.assertTrue(cards["X5"]["ops"]["pending_runtime_sync"])
            self.assertIn("PENDING_RUNTIME_SYNC", cards["X5"]["flags"])
            self.assertEqual(digest["global"]["boss"]["veto_saved_sl"], 1)
            self.assertEqual(digest["global"]["boss"]["veto_missed_win"], 1)
            self.assertAlmostEqual(digest["global"]["boss"]["veto_net_saved_r"], -0.5, places=2)

            hit = ab.find_cached_manifest(root, config_sha256="eff_hash_1", flows=["X5"], now=NOW)
            assert hit is not None
            self.assertEqual(hit["run_id"], "run_20261224T030000Z_abc123")
            self.assertIsNone(ab.find_cached_manifest(root, config_sha256="wrong_hash", flows=["X5"], now=NOW))

            boss_det = ab.detail(root, "X5", "boss")
            self.assertEqual(boss_det["flow"]["saved_sl"], 1)
            ledger_det = ab.detail(root, "X5", "ledger")
            self.assertEqual(len(ledger_det["entries"]), 1)
            man_det = ab.detail(root, "X5", "manifests")
            self.assertEqual(man_det["manifests"][0]["run_id"], "run_20261224T030000Z_abc123")

    def test_low_sample_bleed_escalates_only_when_no_recent_concluded_rnd(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = _make_root(Path(tmp), journal=[])
            recs_p = root / "data" / "tuning" / "recommendations.json"
            recs = json.loads(recs_p.read_text(encoding="utf-8"))
            recs["specialized_flows"]["B7"]["baseline"] = {
                "n": 5,
                "exp": -0.60,
                "pf": 0.30,
                "wr": 0.2,
                "sum_r": -3.0,
                "max_dd": 3.0,
                "oos_n": 1,
            }
            _write(recs_p, recs)
            res = _build(root)
            self.assertIn("LOW_SAMPLE_BLEED", res["cards"]["B7"]["flags"])
            tour_tasks = [t for t in ab.task_list(root, status="OPEN", flow="B7") if t["kind"] == "tournament"]
            self.assertEqual(len(tour_tasks), 1)

    def test_resolved_parity_downgrades_flag_until_new_alert_and_dedupes_release_history(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = _make_root(Path(tmp), journal=[])
            first = _build(root)
            self.assertIn("PARITY_LOCKED", first["cards"]["B7"]["flags"])
            self.assertIn("PARITY_LOGIC_ALERT", first["cards"]["B7"]["flags"])
            self.assertEqual(first["cards"]["B7"]["severity"], "critical")

            _append_journal(
                root,
                _journal_entry("rj_fix_b7", "2026-12-24T05:30:00+00:00", "parity_investigation", ["B7"], "ADOPTED"),
            )
            second = _build(root, now=NOW + timedelta(hours=2))
            b7_after = second["cards"]["B7"]
            self.assertNotIn("PARITY_LOCKED", b7_after["flags"])
            self.assertNotIn("PARITY_LOGIC_ALERT", b7_after["flags"])
            self.assertIn("PARITY_RESOLVED_PENDING_REAUDIT", b7_after["flags"])
            self.assertEqual(b7_after["parity"]["resolved_by"], "journal:rj_fix_b7")
            self.assertEqual(b7_after["severity"], "info")
            self.assertNotIn("B7", [a["flow"] for a in second["digest"]["attention"]])

            dup_locks_path = ab.BusPaths(root).locks
            raw_locks = json.loads(dup_locks_path.read_text(encoding="utf-8"))
            raw_locks["released"] = raw_locks["released"] * 3
            _write(dup_locks_path, raw_locks)
            _build(root, now=NOW + timedelta(hours=3))
            cleaned_locks = json.loads(dup_locks_path.read_text(encoding="utf-8"))
            self.assertEqual(len(cleaned_locks["released"]), 1)

            _write(
                root / "scratch" / "parity_audits" / "latest_drift.json",
                {
                    "run_id": "run_new_alert",
                    "generated_at_utc": "2026-12-24T08:00:00+00:00",
                    "start_utc": "2026-12-23T08:00:00+00:00",
                    "end_utc": "2026-12-24T08:00:00+00:00",
                    "status": "ALERT",
                    "summary": {"counts": {"LOGIC_PARITY_ALERT": 1}},
                    "config_and_storage_audit": {"config_hash_match": True, "degraded": False},
                    "per_flow": {"B7": {"flow_id": "B7", "symbol": "BTCUSDc", "LOGIC_PARITY_ALERT": 1}},
                    "items": [],
                },
            )
            third = _build(root, now=NOW + timedelta(hours=5))
            self.assertIn("PARITY_LOCKED", third["cards"]["B7"]["flags"])
            self.assertIn("PARITY_LOGIC_ALERT", third["cards"]["B7"]["flags"])
            self.assertEqual(third["cards"]["B7"]["severity"], "critical")

    def test_pending_runtime_sync_reason_and_task_ownership_lock(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = _make_root(Path(tmp))
            changes_path = root / "data" / "tuning" / "param_changes.jsonl"
            changes_path.write_text(
                json.dumps(
                    {
                        "logged_at": "2026-12-24T03:45:00+00:00",
                        "symbol": "XAUUSDc",
                        "flow": "X5",
                        "param": "swing_left",
                        "old": 3,
                        "new": 4,
                        "api_synced": False,
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            built = _build(root)
            x5_ops = built["cards"]["X5"]["ops"]
            self.assertTrue(x5_ops["pending_runtime_sync"])
            self.assertIn("param_changes(swing_left)@2026-12-24T03:45", x5_ops["pending_runtime_sync_reason"])

            with changes_path.open("a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "logged_at": "2026-12-24T03:50:00+00:00",
                            "symbol": "XAUUSDc",
                            "flow": "X5",
                            "param": "swing_left",
                            "old": 3,
                            "new": 4,
                            "api_synced": True,
                        }
                    )
                    + "\n"
                )
            rebuilt = _build(root)
            self.assertNotIn("pending_runtime_sync", rebuilt["cards"]["X5"]["ops"])
            self.assertNotIn("pending_runtime_sync_reason", rebuilt["cards"]["X5"]["ops"])

            claimed = ab.task_claim(root, kind="parity_investigation", agent="parity-auditor", now=NOW)
            assert claimed is not None
            tid = claimed["id"]
            _append_journal(
                root,
                _journal_entry("rj_owner", "2026-12-24T06:00:00+00:00", "parity_investigation", ["B7"], "ADOPTED"),
            )
            with self.assertRaises(ab.BusError):
                ab.task_complete(root, task_id=tid, journal_id="rj_owner", agent="other-agent", now=NOW)
            with self.assertRaises(ab.BusError):
                ab.task_dismiss(root, task_id=tid, reason="steal", agent="other-agent", now=NOW)

            done = ab.task_complete(root, task_id=tid, journal_id="rj_owner", agent="parity-auditor", now=NOW)
            self.assertEqual(done["status"], "DONE")
            self.assertEqual(done["completed_by"], "parity-auditor")
            listed = next(t for t in ab.task_list(root, status="DONE", flow="B7") if t["id"] == tid)
            self.assertEqual(listed["claimed_by"], "parity-auditor")
            self.assertEqual(listed["completed_by"], "parity-auditor")

            extra_tasks = ab.task_add(root, kind="autopsy", flows=["X5"], title="force test", source="manual", now=NOW)
            tid2 = extra_tasks[0]["id"]
            ab.task_claim(root, task_id=tid2, agent="agent-a", now=NOW)
            _append_journal(
                root,
                _journal_entry("rj_force", "2026-12-24T06:10:00+00:00", "autopsy", ["X5"], "REJECTED"),
            )
            forced = ab.task_complete(root, task_id=tid2, journal_id="rj_force", agent="agent-b", force=True, now=NOW)
            self.assertEqual(forced["status"], "DONE")
            self.assertEqual(forced["completed_by"], "agent-b")

    def test_safe_patch_auto_rebuilds_initialized_agent_bus_leaving_zero_stale_sources(self) -> None:
        from app.experimental_flows import DEFAULT_EXPERIMENTAL_FLOWS
        from dataclasses import asdict
        from tools.radartrading_ops import apply_verified_flow_update

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            seed_payload = {
                cfg.flow_id: asdict(cfg)
                for cfg in DEFAULT_EXPERIMENTAL_FLOWS
                if cfg.flow_id in ("X2", "X5")
            }
            _write(root / "configs" / "flows_seed.json", seed_payload)
            ab.build(root, route=False)
            self.assertTrue((root / "data" / "agent_bus" / "digest_latest.json").is_file())

            upd = apply_verified_flow_update(
                "X2",
                {"enabled": False},
                root_dir=root,
                hot_reload=False,
            )
            self.assertTrue(upd["ok"])
            self.assertIn("data/agent_bus/digest_latest.json", upd["synced_layers"])
            fresh_digest = ab.load_digest(root, allow_stale=False)
            self.assertEqual(fresh_digest["stale_sources"], [])


if __name__ == "__main__":
    unittest.main()
