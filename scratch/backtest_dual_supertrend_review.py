import math
from dataclasses import dataclass
import numpy as np
import pandas as pd


@dataclass
class BacktestMetrics:
    label: str
    timeframe: str
    spread: float
    trades: int
    win_rate: float
    pf: float
    net_r: float
    avg_r: float
    max_dd_r: float
    net_pts: float
    h1_net_r: float
    h2_net_r: float


def compute_atr_rma(high: np.ndarray, low: np.ndarray, close: np.ndarray, period: int) -> np.ndarray:
    n = len(close)
    tr = np.empty(n, dtype=np.float64)
    tr[0] = high[0] - low[0]
    for i in range(1, n):
        hl = high[i] - low[i]
        hc = abs(high[i] - close[i - 1])
        lc = abs(low[i] - close[i - 1])
        tr[i] = max(hl, hc, lc)
    atr = np.full(n, np.nan, dtype=np.float64)
    if n < period:
        return atr
    atr[period - 1] = np.mean(tr[:period])
    alpha = 1.0 / period
    for i in range(period, n):
        atr[i] = atr[i - 1] * (1.0 - alpha) + tr[i] * alpha
    return atr


def compute_supertrend(
    high: np.ndarray,
    low: np.ndarray,
    close: np.ndarray,
    period: int,
    factor: float,
    use_close_src: bool = False,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n = len(close)
    atr = compute_atr_rma(high, low, close, period)
    src = close if use_close_src else (high + low) * 0.5
    upper = np.full(n, np.nan, dtype=np.float64)
    lower = np.full(n, np.nan, dtype=np.float64)
    st = np.full(n, np.nan, dtype=np.float64)
    direction = np.zeros(n, dtype=np.int8)

    start = period - 1
    if start >= n:
        return st, direction, atr

    upper[start] = src[start] + factor * atr[start]
    lower[start] = src[start] - factor * atr[start]
    direction[start] = 1
    st[start] = lower[start]

    for i in range(start + 1, n):
        basic_upper = src[i] + factor * atr[i]
        basic_lower = src[i] - factor * atr[i]

        prev_upper = upper[i - 1]
        prev_lower = lower[i - 1]
        prev_close = close[i - 1]

        upper[i] = basic_upper if (basic_upper < prev_upper or prev_close > prev_upper) else prev_upper
        lower[i] = basic_lower if (basic_lower > prev_lower or prev_close < prev_lower) else prev_lower

        prev_dir = direction[i - 1]
        if prev_dir == 1:
            if close[i] < lower[i]:
                direction[i] = -1
                st[i] = upper[i]
            else:
                direction[i] = 1
                st[i] = lower[i]
        else:
            if close[i] > upper[i]:
                direction[i] = 1
                st[i] = lower[i]
            else:
                direction[i] = -1
                st[i] = upper[i]

    return st, direction, atr


def summarize_trades(
    label: str,
    timeframe: str,
    spread: float,
    r_list: list[float],
    pts_list: list[float],
    entry_idx_list: list[int],
    mid_idx: int,
) -> BacktestMetrics:
    trades = len(r_list)
    if trades == 0:
        return BacktestMetrics(label, timeframe, spread, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    arr_r = np.asarray(r_list, dtype=np.float64)
    arr_pts = np.asarray(pts_list, dtype=np.float64)
    arr_idx = np.asarray(entry_idx_list, dtype=np.int64)

    wins = int(np.sum(arr_r > 0.0))
    win_rate = (wins / trades) * 100.0
    gross_win = float(np.sum(arr_r[arr_r > 0.0]))
    gross_loss = float(-np.sum(arr_r[arr_r < 0.0]))
    pf = gross_win / gross_loss if gross_loss > 1e-12 else (99.99 if gross_win > 0 else 0.0)
    net_r = float(np.sum(arr_r))
    avg_r = net_r / trades
    net_pts = float(np.sum(arr_pts))

    eq = np.cumsum(arr_r)
    peak = np.maximum.accumulate(np.concatenate(([0.0], eq)))[1:]
    dd = peak - eq
    max_dd_r = float(np.max(dd)) if len(dd) > 0 else 0.0

    h1_net_r = float(np.sum(arr_r[arr_idx < mid_idx]))
    h2_net_r = float(np.sum(arr_r[arr_idx >= mid_idx]))

    return BacktestMetrics(
        label=label,
        timeframe=timeframe,
        spread=spread,
        trades=trades,
        win_rate=win_rate,
        pf=pf,
        net_r=net_r,
        avg_r=avg_r,
        max_dd_r=max_dd_r,
        net_pts=net_pts,
        h1_net_r=h1_net_r,
        h2_net_r=h2_net_r,
    )


def run_flip_mode(
    open_: np.ndarray,
    slow_dir: np.ndarray,
    fast_dir: np.ndarray,
    atr: np.ndarray,
    trend_filtered: bool,
    spread: float,
    timeframe: str,
    label: str,
) -> BacktestMetrics:
    n = len(open_)
    mid_idx = n // 2
    pos = 0
    entry_price = 0.0
    entry_risk = 0.0
    entry_bar = 0
    r_list: list[float] = []
    pts_list: list[float] = []
    idx_list: list[int] = []

    for i in range(15, n - 1):
        flip_up = fast_dir[i] == 1 and fast_dir[i - 1] == -1
        flip_dn = fast_dir[i] == -1 and fast_dir[i - 1] == 1
        exec_price = open_[i + 1]

        if pos != 0:
            should_exit = False
            if pos == 1 and (flip_dn or (trend_filtered and slow_dir[i] == -1)):
                should_exit = True
            elif pos == -1 and (flip_up or (trend_filtered and slow_dir[i] == 1)):
                should_exit = True

            if should_exit:
                raw_pts = (exec_price - entry_price) * pos
                net_pts = raw_pts - spread
                r_val = net_pts / entry_risk
                r_list.append(r_val)
                pts_list.append(net_pts)
                idx_list.append(entry_bar)
                pos = 0

        if pos == 0:
            if flip_up and (not trend_filtered or slow_dir[i] == 1):
                risk = max(1.5 * atr[i], spread * 2.0, 0.1)
                if math.isfinite(risk):
                    pos = 1
                    entry_price = exec_price
                    entry_risk = risk
                    entry_bar = i + 1
            elif flip_dn and (not trend_filtered or slow_dir[i] == -1):
                risk = max(1.5 * atr[i], spread * 2.0, 0.1)
                if math.isfinite(risk):
                    pos = -1
                    entry_price = exec_price
                    entry_risk = risk
                    entry_bar = i + 1

    return summarize_trades(label, timeframe, spread, r_list, pts_list, idx_list, mid_idx)


def run_sl_tp_mode(
    open_: np.ndarray,
    high: np.ndarray,
    low: np.ndarray,
    slow_st: np.ndarray,
    slow_dir: np.ndarray,
    fast_dir: np.ndarray,
    rr: float | None,
    spread: float,
    timeframe: str,
    label: str,
) -> BacktestMetrics:
    n = len(open_)
    mid_idx = n // 2
    pos = 0
    entry_price = 0.0
    sl_price = 0.0
    tp_price = 0.0
    entry_risk = 0.0
    entry_bar = 0
    r_list: list[float] = []
    pts_list: list[float] = []
    idx_list: list[int] = []

    for i in range(15, n - 1):
        if pos != 0:
            if rr is None:
                if pos == 1 and slow_dir[i - 1] == 1 and slow_st[i - 1] > sl_price:
                    sl_price = slow_st[i - 1]
                elif pos == -1 and slow_dir[i - 1] == -1 and slow_st[i - 1] < sl_price:
                    sl_price = slow_st[i - 1]

            hit_sl = (low[i] <= sl_price) if pos == 1 else (high[i] >= sl_price)
            hit_tp = False
            if rr is not None:
                hit_tp = (high[i] >= tp_price) if pos == 1 else (low[i] <= tp_price)

            if hit_sl:
                raw_pts = (sl_price - entry_price) * pos
                net_pts = raw_pts - spread
                r_list.append(net_pts / entry_risk)
                pts_list.append(net_pts)
                idx_list.append(entry_bar)
                pos = 0
            elif hit_tp:
                raw_pts = (tp_price - entry_price) * pos
                net_pts = raw_pts - spread
                r_list.append(net_pts / entry_risk)
                pts_list.append(net_pts)
                idx_list.append(entry_bar)
                pos = 0

        if pos == 0:
            flip_up = fast_dir[i] == 1 and fast_dir[i - 1] == -1
            flip_dn = fast_dir[i] == -1 and fast_dir[i - 1] == 1
            exec_price = open_[i + 1]
            if flip_up and slow_dir[i] == 1:
                cand_sl = slow_st[i]
                risk = exec_price - cand_sl
                if math.isfinite(risk) and risk > spread * 1.5:
                    pos = 1
                    entry_price = exec_price
                    sl_price = cand_sl
                    entry_risk = risk
                    tp_price = exec_price + risk * rr if rr is not None else 0.0
                    entry_bar = i + 1
            elif flip_dn and slow_dir[i] == -1:
                cand_sl = slow_st[i]
                risk = cand_sl - exec_price
                if math.isfinite(risk) and risk > spread * 1.5:
                    pos = -1
                    entry_price = exec_price
                    sl_price = cand_sl
                    entry_risk = risk
                    tp_price = exec_price - risk * rr if rr is not None else 0.0
                    entry_bar = i + 1

    return summarize_trades(label, timeframe, spread, r_list, pts_list, idx_list, mid_idx)


def run_for_timeframe(tf_dir: str, tf_label: str) -> list[BacktestMetrics]:
    df = pd.read_parquet(f"data/ohlcv/{tf_dir}/XAUUSDC/data.parquet")
    open_ = df["open"].to_numpy(dtype=np.float64)
    high = df["high"].to_numpy(dtype=np.float64)
    low = df["low"].to_numpy(dtype=np.float64)
    close = df["close"].to_numpy(dtype=np.float64)

    slow_st, slow_dir, atr = compute_supertrend(high, low, close, 10, 4.0, use_close_src=False)
    _, fast_dir_hl2, _ = compute_supertrend(high, low, close, 10, 1.5, use_close_src=False)
    _, fast_dir_close, _ = compute_supertrend(high, low, close, 10, 1.5, use_close_src=True)

    results: list[BacktestMetrics] = []
    for spread in (0.0, 0.22):
        results.append(run_flip_mode(open_, slow_dir, fast_dir_hl2, atr, False, spread, tf_label, "A1_All_Signals_ST15"))
        results.append(run_flip_mode(open_, slow_dir, fast_dir_hl2, atr, True, spread, tf_label, "A2_With_Cloud10_4_ST15"))
        results.append(run_flip_mode(open_, slow_dir, fast_dir_close, atr, True, spread, tf_label, "A3_With_Cloud10_4_UTBot"))
        results.append(run_sl_tp_mode(open_, high, low, slow_st, slow_dir, fast_dir_hl2, 1.5, spread, tf_label, "B1_CloudSL_TP1.5R"))
        results.append(run_sl_tp_mode(open_, high, low, slow_st, slow_dir, fast_dir_hl2, 2.0, spread, tf_label, "B2_CloudSL_TP2.0R"))
        results.append(run_sl_tp_mode(open_, high, low, slow_st, slow_dir, fast_dir_hl2, None, spread, tf_label, "B3_CloudSL_Trailing"))
    return results


def main() -> None:
    all_results: list[BacktestMetrics] = []
    for tf_dir, tf_label in (("1min", "M1"), ("5min", "M5"), ("15min", "M15")):
        all_results.extend(run_for_timeframe(tf_dir, tf_label))

    header = (
        f"{'TF':<4} {'Spread':>6} {'Strategy':<25} {'Trades':>7} {'Win%':>6} "
        f"{'PF':>6} {'Net R':>9} {'Avg R':>7} {'MaxDD R':>8} {'H1 R':>8} {'H2 R':>8}"
    )
    print(header)
    print("-" * len(header))
    for r in all_results:
        print(
            f"{r.timeframe:<4} {r.spread:>6.2f} {r.label:<25} {r.trades:>7d} {r.win_rate:>6.2f} "
            f"{r.pf:>6.2f} {r.net_r:>9.1f} {r.avg_r:>7.4f} {r.max_dd_r:>8.1f} {r.h1_net_r:>8.1f} {r.h2_net_r:>8.1f}"
        )


if __name__ == "__main__":
    main()
