from __future__ import annotations

import ast
from collections import Counter
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import textwrap
import tokenize
from typing import Any
from urllib.parse import quote

DEFAULT_WORKSPACE_ROOT = Path(__file__).resolve().parents[1]

DENY_COMMENT_OR_DOCSTRING_REASON = (
    "Chặn bởi AGENTS.md Mục 1: Không viết comment (#) hoặc docstring trong code Python. "
    "Hãy xóa comment/docstring và gọi lại công cụ."
)
DENY_SQLITE_OPEN_POS_REASON = (
    "Đang có vị thế OPEN trong data/*.sqlite3. Hãy dùng MCP tool radartrading_apply_verified_update "
    "để kiểm tra khóa vị thế từng luồng trước khi ghi SQLite."
)
STOP_PARITY_REMINDER_REASON = (
    "Nhắc nhở AGENTS.md Mục 3.1: Bạn vừa sửa logic chiến lược trong app/ trong lượt này. "
    "Hãy kiểm tra đồng bộ 1:1 với scripts/backtest_live_parity.py (hoặc xác nhận không ảnh hưởng parity) "
    "và chạy unittest liên quan trước khi kết thúc."
)

STOP_RESEARCH_JOURNAL_REMINDER_REASON = (
    "Nhắc nhở AGENTS.md Mục 2.6: Lượt này có hoạt động R&D / kiểm định sâu (script trong scratch/, backtest parity, "
    "tournament, autopsy hoặc A/B manifest) nhưng chưa ghi nhật ký. Hãy chạy "
    "`.venv\\Scripts\\python.exe scripts/research_journal.py add --kind ... --flows ... --title ... --hypothesis ... "
    "--verdict ... --summary ...` (kèm --metrics/--artifacts nếu có) để Daily Ops & Monthly Audit thẩm định được."
)

CORE_STRATEGY_RELPATHS: tuple[str, ...] = (
    "app/smc_auto.py",
    "app/experimental_flows.py",
    "app/smc_strategy.py",
    "app/smc_risk.py",
    "app/lifecycle_contract.py",
    "app/liquidity_context.py",
    "app/smc_data_quality.py",
    "configs/flows_seed.json",
)
CORE_STRATEGY_REL_PREFIXES: tuple[str, ...] = (
    "app/configs/",
)
PARITY_BACKTEST_RELPATH = "scripts/backtest_live_parity.py"
RESEARCH_SCRATCH_RELDIR = "scratch"
_RESEARCH_CMD_RE = re.compile(
    r"(?:scripts[\\/]backtest_live_parity\.py|tools[\\/]quant_tournament_harness\.py|entry_autopsy\.py"
    r"|ab_compare_manifests\.py|(?:^|[\s\"'\\/])scratch[\\/][^\s\"']+\.py)",
    re.IGNORECASE,
)
_NON_RESEARCH_CMD_PREFIX_RE = re.compile(
    r"^\s*[&\s]*(?:['\"]?[^\s'\"]*[\\/])?(?:git|ruff|rg|Select-String|Get-Content|echo|Write-Output)(?:\.exe)?\b",
    re.IGNORECASE,
)
_PYTHON_INLINE_C_RE = re.compile(
    r"^\s*[&\s]*(?:['\"]?[^\s'\"]*[\\/])?python(?:\d+(?:\.\d+)*)?(?:\.exe)?['\"]?\s+-c\b",
    re.IGNORECASE,
)
_PYTHON_STDIN_PIPE_RE = re.compile(
    r"\|\s*[&\s]*(?:['\"]?[^\s'\"]*[\\/])?python(?:\d+(?:\.\d+)*)?(?:\.exe)?['\"]?\s+-\s*$",
    re.IGNORECASE,
)
_SHIFT_LEFT_CMD_RE = re.compile(r"(?:^|[\s\"'\\/])shift_left_check\.py\b", re.IGNORECASE)
_RESEARCH_JOURNAL_ADD_RE = re.compile(r"research_journal\.py\b.*\badd\b", re.IGNORECASE)

_TRIPLE_QUOTE_RE = re.compile(r"^[rRuUbBfF]*(?:\"\"\"|''')")
_UNITTEST_CMD_RE = re.compile(r"(?:^|[\s\"'\\/])(?:-m\s+unittest\b|unittest\b|pytest\b)", re.IGNORECASE)
_SAFE_MCP_UPDATE_RE = re.compile(
    r"\b(?:radartrading_apply_verified_update|apply_verified_flow_update)\b|radartrading_mcp\.py\b",
    re.IGNORECASE,
)
_DIRECT_CONFIG_API_RE = re.compile(
    r"\b(?:save_auto_state|save_experimental_flow_config|save_all_experimental_flow_configs)\b"
)
_SQL_WRITE_VERB_RE = re.compile(r"\b(?:UPDATE|INSERT|REPLACE|DELETE|DROP|ALTER)\b", re.IGNORECASE)
_SQL_CONFIG_TABLE_RE = re.compile(
    r"\b(?:paper_symbol_auto_state|experimental_flow_configs)\b",
    re.IGNORECASE,
)
_SQLITE_DB_TARGET_RE = re.compile(
    r"(?:paper_trading\.sqlite3|_paper_trading\.sqlite3|boss_paper\.db)",
    re.IGNORECASE,
)
_MCP_RESEARCH_TOOL_RE = re.compile(
    r"(?:^|_)(?:radartrading_run_backtest|radartrading_compare_manifests)$",
    re.IGNORECASE,
)


def _iter_resilient_tokens(src: str) -> list[list[tokenize.TokenInfo]]:
    chunks: list[list[tokenize.TokenInfo]] = []
    if not src:
        return chunks
    lines = src.splitlines(keepends=True)
    start_idx = 0
    total_lines = len(lines)
    while start_idx < total_lines:
        chunk_text = textwrap.dedent("".join(lines[start_idx:]))
        current_tokens: list[tokenize.TokenInfo] = []
        try:
            for tok in tokenize.generate_tokens(io.StringIO(chunk_text).readline):
                current_tokens.append(tok)
            if current_tokens:
                chunks.append(current_tokens)
            break
        except IndentationError as exc:
            err_line = int(getattr(exc, "lineno", 1) or 1)
            if err_line > 1:
                valid = [t for t in current_tokens if t.start[0] < err_line]
                if valid:
                    chunks.append(valid)
                start_idx += err_line - 1
            else:
                stripped = lines[start_idx].lstrip(" \t")
                if stripped != lines[start_idx]:
                    lines[start_idx] = stripped
                else:
                    if current_tokens:
                        chunks.append(current_tokens)
                    start_idx += 1
        except tokenize.TokenError:
            if current_tokens:
                chunks.append(current_tokens)
            break
    return chunks


def extract_comment_tokens(src: str) -> Counter[str]:
    counts: Counter[str] = Counter()
    for tok_list in _iter_resilient_tokens(src):
        for tok in tok_list:
            if tok.type == tokenize.COMMENT:
                counts[tok.string.strip()] += 1
    return counts


def _normalize_triple_literal(token_str: str) -> str:
    try:
        val = ast.literal_eval(token_str)
        if isinstance(val, str):
            return val.strip()
    except Exception:
        pass
    return token_str.strip()


def extract_standalone_triple_docstrings(src: str) -> Counter[str]:
    counts: Counter[str] = Counter()
    for tok_list in _iter_resilient_tokens(src):
        filtered = [
            t
            for t in tok_list
            if t.type not in (tokenize.ENCODING, tokenize.COMMENT)
        ]
        paren_depth = 0
        at_stmt_start = True
        total = len(filtered)
        idx = 0
        while idx < total:
            tok = filtered[idx]
            ttype = tok.type
            tstr = tok.string

            if ttype == tokenize.NL:
                idx += 1
                continue

            if ttype in (tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT):
                if paren_depth == 0:
                    at_stmt_start = True
                idx += 1
                continue

            if ttype == tokenize.OP:
                if tstr in ("(", "[", "{"):
                    paren_depth += 1
                    at_stmt_start = False
                elif tstr in (")", "]", "}"):
                    paren_depth = max(0, paren_depth - 1)
                    at_stmt_start = False
                elif paren_depth == 0 and tstr in (";", ":"):
                    at_stmt_start = True
                else:
                    at_stmt_start = False
                idx += 1
                continue

            if paren_depth == 0 and at_stmt_start and ttype == tokenize.STRING and _TRIPLE_QUOTE_RE.match(tstr):
                look = idx + 1
                while look < total and filtered[look].type == tokenize.NL:
                    look += 1
                next_tok = filtered[look] if look < total else None
                if next_tok is None or next_tok.type in (tokenize.NEWLINE, tokenize.ENDMARKER) or (
                    next_tok.type == tokenize.OP and next_tok.string == ";"
                ):
                    counts[_normalize_triple_literal(tstr)] += 1
                    at_stmt_start = False
                    idx = look
                    continue

            at_stmt_start = False
            idx += 1
    return counts


def extract_ast_docstrings(src: str, *, include_module: bool) -> tuple[bool, Counter[str]]:
    counts: Counter[str] = Counter()
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return False, counts

    if include_module:
        mod_doc = ast.get_docstring(tree, clean=False)
        if mod_doc is not None:
            counts[mod_doc.strip()] += 1

    for node in ast.walk(tree):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            doc = ast.get_docstring(node, clean=False)
            if doc is not None:
                counts[doc.strip()] += 1
    return True, counts


def scan_python_no_comments_or_docstrings(path: Path | str) -> list[str]:
    target = Path(path)
    src = target.read_text(encoding="utf-8", errors="replace")
    issues: list[str] = []
    if extract_comment_tokens(src):
        issues.append(f"{target}: hash comment found")
    parsed, ast_docs = extract_ast_docstrings(src, include_module=True)
    if not parsed:
        _, ast_docs = extract_ast_docstrings(textwrap.dedent(src), include_module=True)
    if ast_docs or extract_standalone_triple_docstrings(src):
        issues.append(f"{target}: docstring found")
    return issues


def _parse_tool_args(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        return raw_args
    if isinstance(raw_args, str):
        txt = raw_args.strip()
        if txt.startswith("{"):
            try:
                parsed = json.loads(txt)
                if isinstance(parsed, dict):
                    return parsed
            except Exception:
                return {}
    return {}


def _unwrap_string_arg(val: Any) -> str:
    if val is None:
        return ""
    s = str(val).strip()
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        try:
            inner = json.loads(s)
            if isinstance(inner, str):
                return inner.strip()
        except Exception:
            pass
    return s


def _resolve_workspace_root(payload: dict[str, Any]) -> Path:
    env_root = os.getenv("RADARTRADING_ROOT") or os.getenv("RADAR_WORKSPACE_DIR")
    if env_root:
        return Path(env_root).resolve()
    cwd_val = _unwrap_string_arg(payload.get("cwd"))
    if cwd_val:
        return Path(cwd_val).resolve()
    ws_paths = payload.get("workspacePaths")
    if isinstance(ws_paths, list) and ws_paths:
        first_ws = _unwrap_string_arg(ws_paths[0])
        if first_ws:
            return Path(first_ws).resolve()
    return DEFAULT_WORKSPACE_ROOT


def _resolve_target_file(raw_path: str, root_dir: Path) -> Path | None:
    if not raw_path:
        return None
    p = Path(raw_path)
    if p.is_absolute():
        return p
    return (root_dir / p).resolve()


def check_python_write_or_edit(tool_name: str, args: dict[str, Any], root_dir: Path) -> dict[str, Any]:
    raw_path = _unwrap_string_arg(args.get("Path") if "Path" in args else args.get("path"))
    if not raw_path.lower().endswith(".py"):
        return {"decision": "allow"}

    if tool_name == "write_file":
        raw_content = args.get("Content") if "Content" in args else args.get("content")
        content = "" if raw_content is None else str(raw_content)
        if extract_comment_tokens(content):
            return {"decision": "deny", "reason": DENY_COMMENT_OR_DOCSTRING_REASON}
        parsed, ast_docs = extract_ast_docstrings(content, include_module=True)
        if not parsed:
            _, ast_docs = extract_ast_docstrings(textwrap.dedent(content), include_module=True)
        if ast_docs or extract_standalone_triple_docstrings(content):
            return {"decision": "deny", "reason": DENY_COMMENT_OR_DOCSTRING_REASON}
        return {"decision": "allow"}

    if tool_name == "edit_file":
        edit_pairs: list[tuple[str, str]] = []
        raw_edits = args.get("Edits") if "Edits" in args else args.get("edits")
        if isinstance(raw_edits, list) and raw_edits:
            for item in raw_edits:
                if isinstance(item, dict):
                    tgt = str(item.get("Target") if "Target" in item else (item.get("target") or ""))
                    rep = str(item.get("Replacement") if "Replacement" in item else (item.get("replacement") or ""))
                    edit_pairs.append((tgt, rep))
        else:
            tgt = str(args.get("Target") if "Target" in args else (args.get("target") or ""))
            rep = str(args.get("Replacement") if "Replacement" in args else (args.get("replacement") or ""))
            edit_pairs.append((tgt, rep))

        for tgt, rep in edit_pairs:
            if extract_comment_tokens(rep) - extract_comment_tokens(tgt):
                return {"decision": "deny", "reason": DENY_COMMENT_OR_DOCSTRING_REASON}
            _, tgt_ast_docs = extract_ast_docstrings(textwrap.dedent(tgt), include_module=False)
            _, rep_ast_docs = extract_ast_docstrings(textwrap.dedent(rep), include_module=False)
            if rep_ast_docs - tgt_ast_docs:
                return {"decision": "deny", "reason": DENY_COMMENT_OR_DOCSTRING_REASON}
            if extract_standalone_triple_docstrings(rep) - extract_standalone_triple_docstrings(tgt):
                return {"decision": "deny", "reason": DENY_COMMENT_OR_DOCSTRING_REASON}

        target_file = _resolve_target_file(raw_path, root_dir)
        if target_file is not None and target_file.exists() and target_file.is_file():
            try:
                orig_src = target_file.read_text(encoding="utf-8")
                sim_src = orig_src
                applied_any = False
                for tgt, rep in edit_pairs:
                    if tgt and tgt in sim_src:
                        sim_src = sim_src.replace(tgt, rep)
                        applied_any = True
                if applied_any:
                    ok_before, docs_before = extract_ast_docstrings(orig_src, include_module=True)
                    ok_after, docs_after = extract_ast_docstrings(sim_src, include_module=True)
                    if ok_before and ok_after and (docs_after - docs_before):
                        return {"decision": "deny", "reason": DENY_COMMENT_OR_DOCSTRING_REASON}
            except OSError:
                pass

    return {"decision": "allow"}


def _is_direct_sqlite_config_write_command(cmd_line: str) -> bool:
    if not cmd_line:
        return False
    if _UNITTEST_CMD_RE.search(cmd_line):
        return False
    if _SAFE_MCP_UPDATE_RE.search(cmd_line):
        return False
    if _DIRECT_CONFIG_API_RE.search(cmd_line):
        return True
    if _SQL_WRITE_VERB_RE.search(cmd_line) and (
        _SQL_CONFIG_TABLE_RE.search(cmd_line) or _SQLITE_DB_TARGET_RE.search(cmd_line)
    ):
        return True
    return False


def count_open_positions_in_data_dir(root_dir: Path) -> int:
    data_dir = root_dir / "data"
    if not data_dir.exists() or not data_dir.is_dir():
        return 0

    total_open = 0
    boss_db = data_dir / "boss_paper.db"
    db_paths = ([boss_db] if boss_db.is_file() else []) + sorted(data_dir.glob("*.sqlite3"))
    for db_path in db_paths:
        if not db_path.is_file():
            continue
        uri = f"file:{quote(db_path.resolve().as_posix(), safe='/:')}?mode=ro"
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=1.5)
            tables = {
                str(r[0])
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            db_count = 0
            for tbl in ("paper_positions", "open_positions"):
                if tbl not in tables:
                    continue
                cols = {str(r[1]) for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
                if "origin" in cols:
                    row = conn.execute(
                        f"SELECT COUNT(*) FROM {tbl} WHERE LOWER(TRIM(COALESCE(origin, ''))) != 'manual'"
                    ).fetchone()
                elif "position_id" in cols and "paper_position_owners" in tables:
                    row = conn.execute(
                        f"SELECT COUNT(*) FROM {tbl} p LEFT JOIN paper_position_owners o "
                        f"ON p.position_id = o.position_id "
                        f"WHERE LOWER(TRIM(COALESCE(o.origin, ''))) != 'manual'"
                    ).fetchone()
                else:
                    row = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()
                if row and int(row[0]) > 0:
                    db_count = max(db_count, int(row[0]))
            total_open += db_count
        except sqlite3.Error:
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
    return total_open


def check_sqlite_command_guard(args: dict[str, Any], root_dir: Path) -> dict[str, Any]:
    cmd_line = _unwrap_string_arg(args.get("CommandLine") if "CommandLine" in args else args.get("command"))
    if not _is_direct_sqlite_config_write_command(cmd_line):
        return {"decision": "allow"}
    if count_open_positions_in_data_dir(root_dir) > 0:
        return {"decision": "deny", "reason": DENY_SQLITE_OPEN_POS_REASON}
    return {"decision": "allow"}


def _is_user_turn_boundary(entry: dict[str, Any]) -> bool:
    etype = str(entry.get("type") or "").strip().upper()
    if etype in ("USER_INPUT", "USER", "USER_MESSAGE"):
        return True
    esource = str(entry.get("source") or "").strip().upper()
    if esource == "USER_EXPLICIT" and etype not in ("GENERIC", "PLANNER_RESPONSE"):
        return True
    erole = str(entry.get("role") or "").strip().lower()
    if erole == "user":
        return True
    return False


def _extract_entry_tool_calls(entry: dict[str, Any]) -> list[dict[str, Any]]:
    status = str(entry.get("status") or "").strip().upper()
    if status in ("ERROR", "FAILED", "CANCELED", "CANCELLED") or entry.get("error"):
        return []

    out: list[dict[str, Any]] = []
    for list_key in ("tool_calls", "toolCalls"):
        items = entry.get(list_key)
        if isinstance(items, list):
            for it in items:
                if isinstance(it, dict):
                    out.append(it)
    for single_key in ("toolCall", "tool_call"):
        single = entry.get(single_key)
        if isinstance(single, dict):
            out.append(single)
    if not out and isinstance(entry.get("name"), str):
        out.append(entry)
    return out


def _normalize_repo_rel_match(raw_path: str, target_rel: str) -> bool:
    norm = raw_path.strip().strip('"').strip("'").replace("\\", "/").lower()
    while norm.startswith("./"):
        norm = norm[2:]
    want = target_rel.lower()
    return norm == want or norm.endswith("/" + want)


def _is_core_strategy_path(raw_path: str) -> bool:
    if any(_normalize_repo_rel_match(raw_path, rel) for rel in CORE_STRATEGY_RELPATHS):
        return True
    norm = raw_path.strip().strip('"').strip("'").replace("\\", "/").lower()
    while norm.startswith("./"):
        norm = norm[2:]
    for prefix in CORE_STRATEGY_REL_PREFIXES:
        want = prefix.lower().rstrip("/") + "/"
        if (norm.startswith(want) or ("/" + want) in norm) and norm.endswith(".py"):
            return True
    return False


def _is_workspace_scratch_path(raw_path: str, root_dir: Path) -> bool:
    norm = raw_path.strip().strip('"').strip("'").replace("\\", "/")
    if not norm:
        return False
    p = Path(norm)
    resolved = p.resolve() if p.is_absolute() else (root_dir / p).resolve()
    scratch_root = (root_dir / RESEARCH_SCRATCH_RELDIR).resolve()
    res_s = str(resolved).replace("\\", "/").lower()
    root_s = str(scratch_root).replace("\\", "/").lower().rstrip("/") + "/"
    return res_s.startswith(root_s)


def _split_unquoted_command_segments(cmd_line: str) -> list[str]:
    segments: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    n = len(cmd_line)
    i = 0
    while i < n:
        ch = cmd_line[i]
        if quote is None:
            if ch == "@" and i + 1 < n and cmd_line[i + 1] in ("'", '"'):
                quote = "@" + cmd_line[i + 1]
                buf.append(cmd_line[i : i + 2])
                i += 2
                continue
            if ch in ("'", '"'):
                quote = ch
                buf.append(ch)
                i += 1
                continue
            if ch in (";", "\r", "\n"):
                seg = "".join(buf).strip()
                if seg:
                    segments.append(seg)
                buf.clear()
                i += 1
                continue
            if i + 1 < n and cmd_line[i : i + 2] in ("&&", "||"):
                seg = "".join(buf).strip()
                if seg:
                    segments.append(seg)
                buf.clear()
                i += 2
                continue
            buf.append(ch)
            i += 1
            continue
        if quote in ("@'", '@"'):
            q_char = quote[1]
            if ch == q_char and i + 1 < n and cmd_line[i + 1] == "@":
                buf.append(cmd_line[i : i + 2])
                quote = None
                i += 2
                continue
            buf.append(ch)
            i += 1
            continue
        if quote == '"' and ch in ("\\", "`") and i + 1 < n:
            buf.append(cmd_line[i : i + 2])
            i += 2
            continue
        if quote == "'" and ch == "'" and i + 1 < n and cmd_line[i + 1] == "'":
            buf.append("''")
            i += 2
            continue
        buf.append(ch)
        if ch == quote:
            quote = None
        i += 1
    tail = "".join(buf).strip()
    if tail:
        segments.append(tail)
    return segments


def _is_research_journal_add_cmd(cmd_line: str) -> bool:
    if not cmd_line:
        return False
    for clean_seg in _split_unquoted_command_segments(cmd_line):
        if _NON_RESEARCH_CMD_PREFIX_RE.match(clean_seg):
            continue
        if _SHIFT_LEFT_CMD_RE.search(clean_seg):
            continue
        if _PYTHON_INLINE_C_RE.match(clean_seg):
            continue
        if _PYTHON_STDIN_PIPE_RE.search(clean_seg):
            continue
        if _UNITTEST_CMD_RE.search(clean_seg):
            continue
        if _RESEARCH_JOURNAL_ADD_RE.search(clean_seg):
            return True
    return False


def _is_research_execution_cmd(cmd_line: str) -> bool:
    if not cmd_line:
        return False
    for clean_seg in _split_unquoted_command_segments(cmd_line):
        if _NON_RESEARCH_CMD_PREFIX_RE.match(clean_seg):
            continue
        if _SHIFT_LEFT_CMD_RE.search(clean_seg):
            continue
        if _PYTHON_INLINE_C_RE.match(clean_seg):
            continue
        if _PYTHON_STDIN_PIPE_RE.search(clean_seg):
            continue
        if _UNITTEST_CMD_RE.search(clean_seg):
            continue
        if _RESEARCH_CMD_RE.search(clean_seg):
            return True
        if re.search(
            r"radartrading_mcp\.py\b.*--cli\s+(?:radartrading_run_backtest|radartrading_compare_manifests)\b",
            clean_seg,
            re.IGNORECASE,
        ):
            return True
    return False


def check_stop_parity_sync(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("continuationActive") is True:
        return {"decision": "allow"}
    if str(payload.get("terminationReason") or "") != "NO_TOOL_CALL":
        return {"decision": "allow"}

    transcript_raw = _unwrap_string_arg(payload.get("transcriptPath"))
    if not transcript_raw:
        return {"decision": "allow"}

    transcript_path = Path(transcript_raw)
    if not transcript_path.exists() or not transcript_path.is_file():
        return {"decision": "allow"}

    try:
        raw_lines = transcript_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return {"decision": "allow"}

    entries: list[dict[str, Any]] = []
    for line in raw_lines:
        txt = line.strip()
        if not txt:
            continue
        try:
            obj = json.loads(txt)
            if isinstance(obj, dict):
                entries.append(obj)
        except Exception:
            continue

    if not entries:
        return {"decision": "allow"}

    last_user_idx = -1
    for idx, entry in enumerate(entries):
        if _is_user_turn_boundary(entry):
            last_user_idx = idx

    turn_entries = entries[last_user_idx + 1 :] if last_user_idx >= 0 else entries

    touched_core_strategy = False
    touched_parity_backtest = False
    research_activity = False
    research_journal_logged = False
    root_dir = _resolve_workspace_root(payload)

    for entry in turn_entries:
        for tc in _extract_entry_tool_calls(entry):
            tc_name = str(tc.get("name") or tc.get("toolName") or "").strip()
            tc_args = _parse_tool_args(tc.get("args") if "args" in tc else tc.get("arguments"))
            if tc_name == "run_command":
                cmd_line = _unwrap_string_arg(
                    tc_args.get("CommandLine") if "CommandLine" in tc_args else tc_args.get("command")
                )
                if _is_research_journal_add_cmd(cmd_line):
                    research_journal_logged = True
                if _is_research_execution_cmd(cmd_line):
                    research_activity = True
                continue
            if _MCP_RESEARCH_TOOL_RE.search(tc_name):
                research_activity = True
                continue
            if tc_name not in ("write_file", "edit_file"):
                continue
            raw_p = _unwrap_string_arg(tc_args.get("Path") if "Path" in tc_args else tc_args.get("path"))
            if not raw_p:
                continue
            if _is_core_strategy_path(raw_p):
                touched_core_strategy = True
            if _normalize_repo_rel_match(raw_p, PARITY_BACKTEST_RELPATH):
                touched_parity_backtest = True
            if _is_workspace_scratch_path(raw_p, root_dir):
                research_activity = True

    reasons: list[str] = []
    if touched_core_strategy and not touched_parity_backtest:
        reasons.append(STOP_PARITY_REMINDER_REASON)
    if research_activity and not research_journal_logged:
        reasons.append(STOP_RESEARCH_JOURNAL_REMINDER_REASON)
    if reasons:
        return {"decision": "continue", "reason": " ".join(reasons)}
    return {"decision": "allow"}


def evaluate_hook_payload(payload: dict[str, Any]) -> dict[str, Any]:
    event_name = str(payload.get("hookEventName") or "").strip()
    if event_name == "PreToolUse":
        tool_call = payload.get("toolCall")
        if not isinstance(tool_call, dict):
            return {"decision": "allow"}
        tool_name = str(tool_call.get("name") or "").strip()
        args = _parse_tool_args(tool_call.get("args"))
        root_dir = _resolve_workspace_root(payload)
        if tool_name in ("write_file", "edit_file"):
            return check_python_write_or_edit(tool_name, args, root_dir)
        if tool_name == "run_command":
            return check_sqlite_command_guard(args, root_dir)
        return {"decision": "allow"}

    if event_name == "Stop":
        return check_stop_parity_sync(payload)

    return {"decision": "allow"}


def _read_stdin_text() -> str:
    if hasattr(sys.stdin, "buffer"):
        return sys.stdin.buffer.read().decode("utf-8", errors="replace")
    return sys.stdin.read()


def _write_stdout_json(result: dict[str, Any]) -> None:
    out_txt = json.dumps(result, ensure_ascii=False) + "\n"
    if hasattr(sys.stdout, "buffer"):
        sys.stdout.buffer.write(out_txt.encode("utf-8"))
        sys.stdout.buffer.flush()
    else:
        sys.stdout.write(out_txt)
        sys.stdout.flush()


def _record_hook_error(exc: BaseException, payload: dict[str, Any] | None = None) -> None:
    try:
        root_dir = _resolve_workspace_root(payload if isinstance(payload, dict) else {})
        if not root_dir.exists() or not root_dir.is_dir():
            return
        log_file = root_dir / "logs" / "agent_hooks_errors.log"
        log_file.parent.mkdir(parents=True, exist_ok=True)
        rec = {
            "ts_utc": datetime.now(timezone.utc).isoformat(),
            "event": (payload or {}).get("hookEventName") if isinstance(payload, dict) else None,
            "error": type(exc).__name__,
            "message": str(exc)[:500],
        }
        with log_file.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass


def main() -> int:
    payload: Any = None
    try:
        raw = _read_stdin_text().strip()
        payload = json.loads(raw) if raw else {}
        if not isinstance(payload, dict):
            result: dict[str, Any] = {"decision": "allow"}
        else:
            result = evaluate_hook_payload(payload)
    except Exception as exc:
        _record_hook_error(exc, payload if isinstance(payload, dict) else None)
        result = {"decision": "allow"}
    _write_stdout_json(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
