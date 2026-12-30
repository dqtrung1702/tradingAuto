from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]
if str(WORKSPACE_ROOT) not in sys.path:
    sys.path.insert(0, str(WORKSPACE_ROOT))

from tools.agent_hooks import (
    DENY_COMMENT_OR_DOCSTRING_REASON,
    DENY_SQLITE_OPEN_POS_REASON,
    STOP_PARITY_REMINDER_REASON,
    STOP_RESEARCH_JOURNAL_REMINDER_REASON,
    evaluate_hook_payload,
)

HASH = chr(35)
TQ_DOUBLE = '"' * 3
TQ_SINGLE = "'" * 3


class TestAgentHooksGate1PythonCleanCode(unittest.TestCase):
    def test_write_file_blocks_hash_comments(self) -> None:
        samples = [
            f"{HASH} header note\nx = 1\n",
            f"def calc(a: int) -> int:\n    return a + 1  {HASH} inline note\n",
            f"class Box:\n    {HASH} indented note\n    value = 10\n",
        ]
        for code in samples:
            payload = {
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "name": "write_file",
                    "args": {"Path": "tools/sample_mod.py", "Content": code},
                },
            }
            res = evaluate_hook_payload(payload)
            self.assertEqual(res["decision"], "deny")
            self.assertEqual(res["reason"], DENY_COMMENT_OR_DOCSTRING_REASON)

    def test_write_file_blocks_all_docstring_kinds(self) -> None:
        samples = [
            f"{TQ_DOUBLE}Module doc.{TQ_DOUBLE}\nx = 1\n",
            f"class Engine:\n    {TQ_SINGLE}Class doc.{TQ_SINGLE}\n    x = 1\n",
            f"def run() -> int:\n    {TQ_DOUBLE}Func doc.{TQ_DOUBLE}\n    return 1\n",
            'async def fetch() -> int:\n    "Single line async docstring."\n    return 2\n',
            f"def run() -> int:\n    x = 1\n    {TQ_DOUBLE}Standalone block note.{TQ_DOUBLE}\n    return x\n",
        ]
        for code in samples:
            payload = {
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "name": "write_file",
                    "args": {"Path": "app/sample_doc.py", "Content": code},
                },
            }
            res = evaluate_hook_payload(payload)
            self.assertEqual(res["decision"], "deny")
            self.assertEqual(res["reason"], DENY_COMMENT_OR_DOCSTRING_REASON)

    def test_write_file_allows_hash_inside_strings_and_regex_and_sql(self) -> None:
        clean_code = (
            "import re\n\n"
            "PATTERN = re.compile(r'" + HASH + r"\d+')\n"
            "SQL_QUERY = " + TQ_DOUBLE + "\n"
            "SELECT position_id, symbol\n"
            "FROM paper_positions\n"
            "WHERE position_id LIKE '%1'\n"
            + TQ_DOUBLE + "\n\n"
            "def render(idx: int) -> str:\n"
            '    print("' + HASH * 3 + " HEADER " + HASH * 3 + '")\n'
            '    return f"item-' + HASH + '{idx}"\n'
        )
        payload = {
            "hookEventName": "PreToolUse",
            "toolCall": {
                "name": "write_file",
                "args": {"Path": "tools/clean_mod.py", "Content": clean_code},
            },
        }
        res = evaluate_hook_payload(payload)
        self.assertEqual(res, {"decision": "allow"})

    def test_non_python_files_allow_comments_and_markdown_headers(self) -> None:
        for rel_path, body in (
            ("docs/NOTES.md", f"{HASH} Heading\n\n{TQ_DOUBLE}block{TQ_DOUBLE}\n"),
            ("configs/sample.json", json.dumps({"marker": f"{HASH}not-a-py-comment"})),
        ):
            payload = {
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "name": "write_file",
                    "args": {"Path": rel_path, "Content": body},
                },
            }
            self.assertEqual(evaluate_hook_payload(payload), {"decision": "allow"})

    def test_edit_file_allows_preserving_or_removing_legacy_comment_but_blocks_new_comment(self) -> None:
        legacy_target = f"    {HASH} legacy note kept intact\n    x = 1\n"
        keep_replacement = f"    {HASH} legacy note kept intact\n    x = 2\n"
        allow_keep = evaluate_hook_payload(
            {
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "name": "edit_file",
                    "args": {
                        "Path": "scripts/legacy_script.py",
                        "Target": legacy_target,
                        "Replacement": keep_replacement,
                    },
                },
            }
        )
        self.assertEqual(allow_keep, {"decision": "allow"})

        allow_delete = evaluate_hook_payload(
            {
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "name": "edit_file",
                    "args": {
                        "Path": "scripts/legacy_script.py",
                        "Target": legacy_target,
                        "Replacement": "    x = 2\n",
                    },
                },
            }
        )
        self.assertEqual(allow_delete, {"decision": "allow"})

        deny_new = evaluate_hook_payload(
            {
                "hookEventName": "PreToolUse",
                "toolCall": {
                    "name": "edit_file",
                    "args": {
                        "Path": "scripts/legacy_script.py",
                        "Target": legacy_target,
                        "Replacement": f"    {HASH} legacy note kept intact\n    x = 2  {HASH} extra note\n",
                    },
                },
            }
        )
        self.assertEqual(deny_new["decision"], "deny")
        self.assertEqual(deny_new["reason"], DENY_COMMENT_OR_DOCSTRING_REASON)

    def test_edit_file_handles_multi_edits_dedent_and_disk_docstring_simulation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            py_file = root / "mod.py"
            py_file.write_text("def compute(v: int) -> int:\n    x = v + 1\n    return x\n", encoding="utf-8")

            deny_body_triple_doc = evaluate_hook_payload(
                {
                    "hookEventName": "PreToolUse",
                    "cwd": str(root),
                    "toolCall": {
                        "name": "edit_file",
                        "args": {
                            "Path": "mod.py",
                            "Target": "    x = v + 1",
                            "Replacement": f"    {TQ_DOUBLE}Inserted docstring.{TQ_DOUBLE}\n    x = v + 1",
                        },
                    },
                }
            )
            self.assertEqual(deny_body_triple_doc["decision"], "deny")

            deny_disk_single_quote_doc = evaluate_hook_payload(
                {
                    "hookEventName": "PreToolUse",
                    "cwd": str(root),
                    "toolCall": {
                        "name": "edit_file",
                        "args": {
                            "Path": str(py_file),
                            "Target": "    x = v + 1",
                            "Replacement": '    "Inserted single-line docstring."\n    x = v + 1',
                        },
                    },
                }
            )
            self.assertEqual(deny_disk_single_quote_doc["decision"], "deny")

            dedent_rep = (
                "        return 1\n"
                "    def second(self) -> int:\n"
                f"        return 2  {HASH} hidden after dedent\n"
            )
            deny_dedent = evaluate_hook_payload(
                {
                    "hookEventName": "PreToolUse",
                    "cwd": str(root),
                    "toolCall": {
                        "name": "edit_file",
                        "args": {
                            "Path": "mod.py",
                            "Edits": [
                                {"Target": "    return x", "Replacement": "    return x + 1"},
                                {"Target": "        return 1", "Replacement": dedent_rep},
                            ],
                        },
                    },
                }
            )
            self.assertEqual(deny_dedent["decision"], "deny")


class TestAgentHooksGate2SqliteOpenPositions(unittest.TestCase):
    def _init_positions_db(self, db_path: Path, rows: list[tuple[str, str, str]]) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "CREATE TABLE paper_positions (position_id TEXT PRIMARY KEY, symbol TEXT, origin TEXT)"
            )
            for pid, sym, orig in rows:
                conn.execute(
                    "INSERT INTO paper_positions (position_id, symbol, origin) VALUES (?, ?, ?)",
                    (pid, sym, orig),
                )
            conn.commit()
        finally:
            conn.close()

    def test_blocks_sqlite_config_writes_when_open_position_exists(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            self._init_positions_db(
                root / "data" / "paper_trading.sqlite3",
                [("pos_001", "XAUUSDc", "auto_x1")],
            )

            blocked_cmds = [
                '.venv\\Scripts\\python.exe -c "from app.paper_store import PaperStore; PaperStore().save_auto_state(st)"',
                '.venv\\Scripts\\python.exe -c "store.save_experimental_flow_config(\'X2\', cfg)"',
                '.venv\\Scripts\\python.exe -c "store.save_all_experimental_flow_configs(cfgs)"',
                'sqlite3 data/paper_trading.sqlite3 "UPDATE paper_symbol_auto_state SET l1_live_mode=1 WHERE symbol=\'XAUUSDc\'"',
                'sqlite3 data/paper_trading.sqlite3 "DELETE FROM experimental_flow_configs WHERE flow_id=\'X2\'"',
            ]
            for cmd in blocked_cmds:
                res = evaluate_hook_payload(
                    {
                        "hookEventName": "PreToolUse",
                        "cwd": str(root),
                        "toolCall": {
                            "name": "run_command",
                            "args": {"CommandLine": cmd},
                        },
                    }
                )
                self.assertEqual(res["decision"], "deny", msg=f"Expected deny for: {cmd}")
                self.assertEqual(res["reason"], DENY_SQLITE_OPEN_POS_REASON)

    def test_blocks_when_isolated_paper_db_has_open_position(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            self._init_positions_db(root / "data" / "paper_trading.sqlite3", [])
            self._init_positions_db(
                root / "data" / "exp_x2_paper_trading.sqlite3",
                [("pos_iso_1", "XAUUSDc", "auto_x2")],
            )
            res = evaluate_hook_payload(
                {
                    "hookEventName": "PreToolUse",
                    "cwd": str(root),
                    "toolCall": {
                        "name": "run_command",
                        "args": {
                            "CommandLine": 'sqlite3 data/paper_trading.sqlite3 "UPDATE experimental_flow_configs SET updated_at_msc=1"'
                        },
                    },
                }
            )
            self.assertEqual(res["decision"], "deny")

    def test_allows_when_positions_empty_or_unittest_or_mcp_tool(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            db_file = root / "data" / "paper_trading.sqlite3"
            self._init_positions_db(db_file, [])

            cmd_write = 'sqlite3 data/paper_trading.sqlite3 "UPDATE paper_symbol_auto_state SET swing_left=2"'
            self.assertEqual(
                evaluate_hook_payload(
                    {
                        "hookEventName": "PreToolUse",
                        "cwd": str(root),
                        "toolCall": {"name": "run_command", "args": {"CommandLine": cmd_write}},
                    }
                ),
                {"decision": "allow"},
            )

            self._init_positions_db(
                root / "data" / "exp_b2_paper_trading.sqlite3",
                [("pos_live_9", "BTCUSDc", "auto_b2")],
            )

            unittest_cmd = ".venv\\Scripts\\python.exe -m unittest tests/test_paper_store.py"
            self.assertEqual(
                evaluate_hook_payload(
                    {
                        "hookEventName": "PreToolUse",
                        "cwd": str(root),
                        "toolCall": {"name": "run_command", "args": {"CommandLine": unittest_cmd}},
                    }
                ),
                {"decision": "allow"},
            )

            mcp_cli_cmd = (
                '.venv\\Scripts\\python.exe tools/radartrading_mcp.py --cli radartrading_apply_verified_update '
                '--args "{\\"flow_id\\": \\"X2\\", \\"updates\\": {\\"enabled\\": false}}"'
            )
            self.assertEqual(
                evaluate_hook_payload(
                    {
                        "hookEventName": "PreToolUse",
                        "cwd": str(root),
                        "toolCall": {"name": "run_command", "args": {"CommandLine": mcp_cli_cmd}},
                    }
                ),
                {"decision": "allow"},
            )


class TestAgentHooksGate3StopParityReminder(unittest.TestCase):
    def _write_transcript(self, path: Path, entries: list[dict]) -> None:
        lines = [json.dumps(e, ensure_ascii=False) for e in entries]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def test_stop_continues_once_when_core_strategy_edited_without_parity_backtest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tr_path = Path(tmp_dir) / "transcript.jsonl"
            self._write_transcript(
                tr_path,
                [
                    {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "Update strategy"},
                    {
                        "step_index": 1,
                        "source": "MODEL",
                        "type": "PLANNER_RESPONSE",
                        "status": "DONE",
                        "tool_calls": [
                            {
                                "name": "edit_file",
                                "args": {
                                    "Path": json.dumps("c:\\Users\\trung\\Desktop\\tradingAuto\\app\\smc_strategy.py")
                                },
                            }
                        ],
                    },
                ],
            )

            first_stop = evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": False,
                    "transcriptPath": str(tr_path),
                }
            )
            self.assertEqual(first_stop["decision"], "continue")
            self.assertEqual(first_stop["reason"], STOP_PARITY_REMINDER_REASON)

            second_stop = evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": True,
                    "transcriptPath": str(tr_path),
                }
            )
            self.assertEqual(second_stop, {"decision": "allow"})

            non_normal_stop = evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "USER_CANCELED",
                    "continuationActive": False,
                    "transcriptPath": str(tr_path),
                }
            )
            self.assertEqual(non_normal_stop, {"decision": "allow"})

    def test_stop_allows_when_both_core_and_parity_updated_or_in_previous_turn(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tr_path = Path(tmp_dir) / "transcript.jsonl"
            self._write_transcript(
                tr_path,
                [
                    {"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Turn 1"},
                    {
                        "type": "PLANNER_RESPONSE",
                        "status": "DONE",
                        "tool_calls": [
                            {"name": "edit_file", "args": {"Path": "app/smc_risk.py"}},
                            {"name": "edit_file", "args": {"Path": "scripts/backtest_live_parity.py"}},
                        ],
                    },
                ],
            )
            both_synced = evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": False,
                    "transcriptPath": str(tr_path),
                }
            )
            self.assertEqual(both_synced, {"decision": "allow"})

            self._write_transcript(
                tr_path,
                [
                    {"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Turn 1"},
                    {
                        "type": "PLANNER_RESPONSE",
                        "status": "DONE",
                        "tool_calls": [{"name": "write_file", "args": {"Path": "app/experimental_flows.py"}}],
                    },
                    {"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Turn 2"},
                    {
                        "type": "PLANNER_RESPONSE",
                        "status": "DONE",
                        "tool_calls": [{"name": "edit_file", "args": {"Path": "README.md"}}],
                    },
                ],
            )
            next_turn = evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": False,
                    "transcriptPath": str(tr_path),
                }
            )
            self.assertEqual(next_turn, {"decision": "allow"})


class TestAgentHooksGate4StopResearchJournalReminder(unittest.TestCase):
    def _stop(self, tmp_dir: str, tool_calls: list[dict], prior_turn: list[dict] | None = None) -> dict:
        tr_path = Path(tmp_dir) / "transcript.jsonl"
        entries: list[dict] = []
        if prior_turn is not None:
            entries.append({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Turn 1"})
            entries.append({"type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": prior_turn})
        entries.append({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Turn 2"})
        entries.append({"type": "PLANNER_RESPONSE", "status": "DONE", "tool_calls": tool_calls})
        tr_path.write_text("\n".join(json.dumps(e, ensure_ascii=False) for e in entries) + "\n", encoding="utf-8")
        return evaluate_hook_payload(
            {
                "hookEventName": "Stop",
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": False,
                "transcriptPath": str(tr_path),
            }
        )

    def test_reminds_when_research_activity_without_journal(self) -> None:
        abs_scratch = str(WORKSPACE_ROOT / "scratch" / "x5_plateau" / "run.py")
        cases = [
            [{"name": "write_file", "args": {"Path": "scratch/b4_research/sweep.py"}}],
            [{"name": "edit_file", "args": {"Path": json.dumps(abs_scratch)}}],
            [{"name": "run_command", "args": {"CommandLine": ".venv\\Scripts\\python.exe scratch\\x7_wf\\walk.py --days 28"}}],
            [{"name": "run_command", "args": {"CommandLine": ".venv\\Scripts\\python.exe scripts/backtest_live_parity.py --days 30"}}],
            [{"name": "run_command", "args": {"CommandLine": ".venv\\Scripts\\python.exe tools/quant_tournament_harness.py"}}],
            [{"name": "run_command", "args": json.dumps({"CommandLine": "python .agents/skills/quant-entry-optimizer/scripts/entry_autopsy.py"})}],
            [{"name": "run_command", "args": {"CommandLine": "python ab_compare_manifests.py a.json b.json"}}],
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            for calls in cases:
                with self.subTest(calls=calls):
                    res = self._stop(tmp_dir, calls)
                    self.assertEqual(res["decision"], "continue")
                    self.assertEqual(res["reason"], STOP_RESEARCH_JOURNAL_REMINDER_REASON)

    def test_allows_when_journal_logged_or_no_research(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            logged = self._stop(
                tmp_dir,
                [
                    {"name": "write_file", "args": {"Path": "scratch/b4_research/sweep.py"}},
                    {
                        "name": "run_command",
                        "args": {
                            "CommandLine": ".venv\\Scripts\\python.exe scripts/research_journal.py add --kind plateau --flows B4"
                        },
                    },
                ],
            )
            self.assertEqual(logged, {"decision": "allow"})
            query_only = self._stop(
                tmp_dir,
                [
                    {"name": "write_file", "args": {"Path": "scratch/b4_research/sweep.py"}},
                    {"name": "run_command", "args": {"CommandLine": "python scripts/research_journal.py query --days 30"}},
                ],
            )
            self.assertEqual(query_only["decision"], "continue")
            daily_ops = self._stop(
                tmp_dir,
                [
                    {"name": "run_command", "args": {"CommandLine": "python scripts/tuning_run.py --days 14 --no-purge"}},
                    {"name": "run_command", "args": {"CommandLine": "python tools/parity_drift_audit.py --run-backtest"}},
                    {"name": "edit_file", "args": {"Path": "reports/tuning_journal.md"}},
                    {"name": "write_file", "args": {"Path": "C:\\Users\\x\\.gemini\\antigravity\\brain\\abc\\scratch\\note.py"}},
                    {"name": "write_file", "args": {"Path": "tools/scratch_helper.py"}},
                ],
            )
            self.assertEqual(daily_ops, {"decision": "allow"})
            previous_turn_only = self._stop(
                tmp_dir,
                [{"name": "edit_file", "args": {"Path": "README.md"}}],
                prior_turn=[{"name": "write_file", "args": {"Path": "scratch/b4_research/sweep.py"}}],
            )
            self.assertEqual(previous_turn_only, {"decision": "allow"})
            failed_call = self._stop(
                tmp_dir,
                [{"name": "write_file", "args": {"Path": "README.md"}}],
            )
            self.assertEqual(failed_call, {"decision": "allow"})

    def test_combines_parity_and_research_reasons_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            res = self._stop(
                tmp_dir,
                [
                    {"name": "edit_file", "args": {"Path": "app/smc_strategy.py"}},
                    {"name": "write_file", "args": {"Path": "scratch/exp/run.py"}},
                ],
            )
            self.assertEqual(res["decision"], "continue")
            self.assertIn(STOP_PARITY_REMINDER_REASON, res["reason"])
            self.assertIn(STOP_RESEARCH_JOURNAL_REMINDER_REASON, res["reason"])
            tr_path = Path(tmp_dir) / "transcript.jsonl"
            again = evaluate_hook_payload(
                {
                    "hookEventName": "Stop",
                    "terminationReason": "NO_TOOL_CALL",
                    "continuationActive": True,
                    "transcriptPath": str(tr_path),
                }
            )
            self.assertEqual(again, {"decision": "allow"})


class TestHooksConfigAndSubprocessContract(unittest.TestCase):
    def test_hooks_json_structure_and_cmd_execution_from_agents_dir(self) -> None:
        hooks_json_path = WORKSPACE_ROOT / ".agents" / "hooks.json"
        self.assertTrue(hooks_json_path.is_file())
        cfg = json.loads(hooks_json_path.read_text(encoding="utf-8"))
        self.assertIsInstance(cfg, dict)
        self.assertIn("agents-md-governance", cfg)

        gov = cfg["agents-md-governance"]
        self.assertIn("PreToolUse", gov)
        self.assertIn("Stop", gov)
        self.assertIsInstance(gov["PreToolUse"], list)
        self.assertGreaterEqual(len(gov["PreToolUse"]), 2)

        matchers = {grp.get("matcher") for grp in gov["PreToolUse"]}
        self.assertIn("write_file|edit_file", matchers)
        self.assertIn("run_command", matchers)
        for grp in gov["PreToolUse"]:
            self.assertIn("matcher", grp)
            self.assertIsInstance(grp.get("hooks"), list)
            self.assertGreaterEqual(len(grp["hooks"]), 1)
            for h in grp["hooks"]:
                self.assertEqual(h.get("type", "command"), "command")
                self.assertEqual(h.get("command"), "..\\.venv\\Scripts\\python.exe ..\\tools\\agent_hooks.py")
                self.assertEqual(h.get("timeout"), 10)

        self.assertIsInstance(gov["Stop"], list)
        self.assertGreaterEqual(len(gov["Stop"]), 1)
        for h in gov["Stop"]:
            self.assertNotIn("matcher", h)
            self.assertNotIn("hooks", h)
            self.assertEqual(h.get("type", "command"), "command")
            self.assertEqual(h.get("command"), "..\\.venv\\Scripts\\python.exe ..\\tools\\agent_hooks.py")
            self.assertEqual(h.get("timeout"), 10)

        with tempfile.TemporaryDirectory() as tmp_dir:
            env = dict(os.environ)
            env["RADARTRADING_ROOT"] = tmp_dir

            deny_payload = {
                "hookEventName": "PreToolUse",
                "cwd": tmp_dir,
                "toolCall": {
                    "name": "write_file",
                    "args": {
                        "Path": "tools/bad.py",
                        "Content": f"x = 1  {HASH} forbidden\n",
                    },
                },
            }

            t0 = time.perf_counter()
            proc = subprocess.run(
                ["cmd", "/c", "..\\.venv\\Scripts\\python.exe ..\\tools\\agent_hooks.py"],
                cwd=str(WORKSPACE_ROOT / ".agents"),
                input=json.dumps(deny_payload, ensure_ascii=False).encode("utf-8"),
                capture_output=True,
                env=env,
                timeout=10,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0

            self.assertEqual(proc.returncode, 0)
            self.assertEqual(proc.stderr.decode("utf-8", errors="replace").strip(), "")
            out = json.loads(proc.stdout.decode("utf-8"))
            self.assertEqual(set(out.keys()), {"decision", "reason"})
            self.assertEqual(out["decision"], "deny")
            self.assertEqual(out["reason"], DENY_COMMENT_OR_DOCSTRING_REASON)
            self.assertLess(elapsed_ms, 2000.0)

    def test_extended_core_strategy_paths_and_sqlite_db_target_and_error_logging(self) -> None:
        extended_targets = [
            "app/configs/symbol_profiles.py",
            "app/configs/risk_profiles.py",
            "c:\\Users\\trung\\Desktop\\tradingAuto\\app\\configs\\strategy_constants.py",
            "configs/flows_seed.json",
            "app/lifecycle_contract.py",
            "app/liquidity_context.py",
            "app/smc_data_quality.py",
        ]
        non_strategy_targets = [
            "app/configs/README.md",
            "app/templates/index.html",
            "docs/AI_KNOWLEDGE_TRANSFER.md",
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            tr_path = root / "transcript.jsonl"
            for rel_target in extended_targets:
                tr_path.write_text(
                    "\n".join(
                        [
                            json.dumps({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Edit"}),
                            json.dumps(
                                {
                                    "type": "PLANNER_RESPONSE",
                                    "status": "DONE",
                                    "tool_calls": [{"name": "edit_file", "args": {"Path": rel_target}}],
                                }
                            ),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )
                stop_res = evaluate_hook_payload(
                    {
                        "hookEventName": "Stop",
                        "terminationReason": "NO_TOOL_CALL",
                        "continuationActive": False,
                        "transcriptPath": str(tr_path),
                    }
                )
                self.assertEqual(stop_res["decision"], "continue", msg=f"Expected reminder for {rel_target}")
                self.assertEqual(stop_res["reason"], STOP_PARITY_REMINDER_REASON)

                tr_path.write_text(
                    "\n".join(
                        [
                            json.dumps({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Edit both"}),
                            json.dumps(
                                {
                                    "type": "PLANNER_RESPONSE",
                                    "status": "DONE",
                                    "tool_calls": [
                                        {"name": "edit_file", "args": {"Path": rel_target}},
                                        {"name": "edit_file", "args": {"Path": "scripts/backtest_live_parity.py"}},
                                    ],
                                }
                            ),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )
                synced_res = evaluate_hook_payload(
                    {
                        "hookEventName": "Stop",
                        "terminationReason": "NO_TOOL_CALL",
                        "continuationActive": False,
                        "transcriptPath": str(tr_path),
                    }
                )
                self.assertEqual(synced_res, {"decision": "allow"})

            for non_target in non_strategy_targets:
                tr_path.write_text(
                    "\n".join(
                        [
                            json.dumps({"type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "Edit doc"}),
                            json.dumps(
                                {
                                    "type": "PLANNER_RESPONSE",
                                    "status": "DONE",
                                    "tool_calls": [{"name": "edit_file", "args": {"Path": non_target}}],
                                }
                            ),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )
                self.assertEqual(
                    evaluate_hook_payload(
                        {
                            "hookEventName": "Stop",
                            "terminationReason": "NO_TOOL_CALL",
                            "continuationActive": False,
                            "transcriptPath": str(tr_path),
                        }
                    ),
                    {"decision": "allow"},
                )

            db_path = root / "data" / "xau_x1_paper_trading.sqlite3"
            db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(db_path))
            conn.execute("CREATE TABLE paper_positions (id TEXT PRIMARY KEY, symbol TEXT, origin TEXT)")
            conn.execute("INSERT INTO paper_positions VALUES ('p1', 'XAUUSDc', 'auto_x1')")
            conn.commit()
            conn.close()

            direct_delete = 'sqlite3 data/xau_x1_paper_trading.sqlite3 "DELETE FROM paper_positions"'
            self.assertEqual(
                evaluate_hook_payload(
                    {
                        "hookEventName": "PreToolUse",
                        "cwd": str(root),
                        "toolCall": {"name": "run_command", "args": {"CommandLine": direct_delete}},
                    }
                )["decision"],
                "deny",
            )

            readonly_select = 'sqlite3 data/xau_x1_paper_trading.sqlite3 "SELECT COUNT(*) FROM paper_positions"'
            self.assertEqual(
                evaluate_hook_payload(
                    {
                        "hookEventName": "PreToolUse",
                        "cwd": str(root),
                        "toolCall": {"name": "run_command", "args": {"CommandLine": readonly_select}},
                    }
                ),
                {"decision": "allow"},
            )

            env = dict(os.environ)
            env["RADARTRADING_ROOT"] = str(root)
            bad_proc = subprocess.run(
                ["cmd", "/c", "..\\.venv\\Scripts\\python.exe ..\\tools\\agent_hooks.py"],
                cwd=str(WORKSPACE_ROOT / ".agents"),
                input=b"{corrupt_json_payload",
                capture_output=True,
                env=env,
                timeout=10,
            )
            self.assertEqual(bad_proc.returncode, 0)
            self.assertEqual(json.loads(bad_proc.stdout.decode("utf-8")), {"decision": "allow"})
            err_log = root / "logs" / "agent_hooks_errors.log"
            self.assertTrue(err_log.is_file())
            logged_rec = json.loads(err_log.read_text(encoding="utf-8").splitlines()[-1])
            self.assertEqual(logged_rec["error"], "JSONDecodeError")


if __name__ == "__main__":
    unittest.main()
