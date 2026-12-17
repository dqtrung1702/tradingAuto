from pathlib import Path

p = Path(r"C:\Users\trung\Desktop\tradingAuto\app\live_trading.py")
raw = p.read_bytes().decode("utf-8")
crlf = "\r\n" in raw
text = raw.replace("\r\n", "\n")


def sub(old, new):
    global text
    assert text.count(old) == 1, (text.count(old), old[:80])
    text = text.replace(old, new)


sub(
    """                            ext_ok, ext_sl, ext_tp, ext_note = check_momentum_tp_extension(
                                side=side,
                                entry=entry,
                                current_sl=current_sl,
                                current_tp=current_tp,
                                current_price=current_price,
                                frame_15m=frame_15m,
                                extension_count=ext_count,
                                initial_risk=tracked_meta.get("initial_risk"),
                                opposing_levels=opp_levels,
                            )
                            if ext_ok and ext_sl is not None and ext_tp is not None:
                                self._tp_ext_attempts[ticket] = now_msc
                                cur_vol = Decimal(str(p.volume))
                                part_vol = Decimal("0")
                                rem_vol = cur_vol
                                did_partial = False

""",
    """                            cur_vol = Decimal(str(p.volume))

                            def _partial_volume_spec(sym: str = p.symbol) -> tuple[Decimal, Decimal]:
                                try:
                                    spec_part = self._get_supported_spec(sym)
                                    return spec_part.volume_min, spec_part.volume_step
                                except Exception:
                                    return Decimal("0.01"), Decimal("0.01")

                            decision = decide_near_tp_action(
                                side=side,
                                entry=entry,
                                current_sl=current_sl,
                                current_tp=current_tp,
                                current_price=current_price,
                                frame_15m=frame_15m,
                                extension_count=ext_count,
                                initial_risk=tracked_meta.get("initial_risk"),
                                opposing_levels=opp_levels,
                                partial_done=bool(tracked_meta.get("partial_tp_done", False)),
                                defensive_locked=bool(tracked_meta.get("defensive_locked", False)),
                                current_volume=cur_vol,
                                volume_spec_provider=_partial_volume_spec,
                            )
                            if decision.action == ACTION_EXTEND and decision.new_sl is not None and decision.new_tp is not None:
                                ext_sl, ext_tp, ext_note = decision.new_sl, decision.new_tp, decision.note
                                self._tp_ext_attempts[ticket] = now_msc
                                part_vol = Decimal("0")
                                rem_vol = cur_vol
                                did_partial = False

""",
)

sub(
    """                                if ext_count == 0 and not tracked_meta.get("partial_tp_done", False):
                                    try:
                                        spec_part = self._get_supported_spec(p.symbol)
                                        vol_min, vol_step = spec_part.volume_min, spec_part.volume_step
                                    except Exception:
                                        vol_min, vol_step = Decimal("0.01"), Decimal("0.01")
                                    part_vol, rem_vol = compute_partial_close_volume(
                                        cur_vol, vol_min, vol_step
                                    )
                                    if part_vol > Decimal("0"):
""",
    """                                if decision.wants_partial:
                                    part_vol, rem_vol = decision.partial_volume, decision.remaining_volume
                                    if part_vol > Decimal("0"):
""",
)

sub(
    """                                            re_ok, re_sl, re_tp, re_note = check_momentum_tp_extension(
                                                side=side,
                                                entry=entry,
                                                current_sl=current_sl,
                                                current_tp=current_tp,
                                                current_price=current_price,
                                                frame_15m=frame_15m,
                                                extension_count=ext_count,
                                                initial_risk=tracked_meta.get("initial_risk"),
                                                opposing_levels=opp_levels,
                                                partial_closed=True,
                                            )
                                            if re_ok and re_sl is not None and re_tp is not None:
                                                ext_sl, ext_tp, ext_note = re_sl, re_tp, re_note
""",
    """                                            ext_sl, ext_tp, ext_note = decision.extension_levels(True)
""",
)

sub(
    """                            elif ext_count == 0 and not tracked_meta.get("defensive_locked", False):
""",
    """                            elif decision.action == ACTION_DEFENSIVE_LOCK:
""",
)

sub(
    """                                def_ok, def_sl, def_note = check_defensive_profit_lock(
                                    side=side,
                                    entry=entry,
                                    current_sl=current_sl,
                                    current_tp=current_tp,
                                    current_price=current_price,
                                    frame_15m=frame_15m,
                                )
                                if def_ok and def_sl is not None:
""",
    """                                def_sl, def_note = decision.new_sl, decision.note
                                if def_sl is not None:
""",
)

sub("from .parquet_store import ParquetTickStore\n", "from .lifecycle_contract import ACTION_DEFENSIVE_LOCK, ACTION_EXTEND, decide_near_tp_action\nfrom .parquet_store import ParquetTickStore\n")
sub("    check_defensive_profit_lock,\n    check_momentum_tp_extension,\n    compute_partial_close_volume,\n", "")
out = text.replace("\n", "\r\n") if crlf else text
p.write_bytes(out.encode("utf-8"))
print("ok", crlf)
