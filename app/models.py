from __future__ import annotations

from datetime import datetime
from typing import Dict, List, Optional

try:
    from pydantic import BaseModel, Field  # type: ignore
except Exception:  # pragma: no cover - optional
    BaseModel = object  # type: ignore
    Field = None  # type: ignore


class Candle(BaseModel):  # type: ignore[misc]
    datetime: datetime
    open: float
    high: float
    low: float
    close: float
    volume: Optional[float] = None
    tick_count: Optional[int] = None


class Zone(BaseModel):  # type: ignore[misc]
    lower: float
    upper: float
    kind: str = "liquidity"  # accumulation / sweep / pivot / fib
    bias: str = "neutral"
    trend: str = "neutral"
    timeframe: str = "45min"
    label: str = ""
    reason: str = ""
    strength: float = 1.0


class FibLevel(BaseModel):  # type: ignore[misc]
    label: str
    level: float
    price: float
    kind: str = "retracement"  # retracement / extension
    reason: str = ""


class SweepNote(BaseModel):  # type: ignore[misc]
    direction: str
    note: str


class ReversalSignal(BaseModel):  # type: ignore[misc]
    timeframe: str
    time: datetime
    price: float
    direction: str
    pattern: str
    note: str


class BreakoutSignal(BaseModel):  # type: ignore[misc]
    timeframe: str
    time: datetime
    price: float
    direction: str
    zone_bias: Optional[str] = None
    zone_label: str
    atr: float
    note: str


class PlanKey(BaseModel):  # type: ignore[misc]
    level: float
    note: str
    kind: Optional[str] = None  # buy/sell/avoid/neutral


class AnalysisSnapshot(BaseModel):  # type: ignore[misc]
    symbol: str
    bias: str
    trend_h4: str
    trend_h1: str
    last_price: Optional[float]
    timeframes: Dict[str, List[Candle]]
    zones: List[Zone]
    zones_by_tf: Dict[str, List[Zone]] = Field(default_factory=dict)
    order_blocks: List[Zone] = Field(default_factory=list)
    fib_levels: List[FibLevel]
    fib_levels_by_tf: Dict[str, List[FibLevel]] = Field(default_factory=dict)
    weekly_fib_levels: List[FibLevel] = Field(default_factory=list)
    strong_levels_by_tf: Dict[str, List["StrongLevel"]] = Field(default_factory=dict)
    annotations: List[str]
    annotations_by_tf: Dict[str, List[str]] = Field(default_factory=dict)
    last_reversals_by_tf: Dict[str, List["ReversalSignal"]] = Field(default_factory=dict)
    reaction_flags: Dict[str, bool] = Field(default_factory=dict)
    reaction_zone: Optional["ReactionInfo"] = None
    plan_alerts: List[str] = Field(default_factory=list)
    plan_alerts_all: List[str] = Field(default_factory=list)
    plan_keys: List[PlanKey] = Field(default_factory=list)
    sweep_note: Optional[SweepNote] = None
    last_reversals: List[ReversalSignal] = Field(default_factory=list)
    breakouts: List[BreakoutSignal] = Field(default_factory=list)
    breakouts_by_tf: Dict[str, List[BreakoutSignal]] = Field(default_factory=dict)
    strong_levels: List["StrongLevel"] = Field(default_factory=list)
    rsi_current: Optional[float] = None
    rsi_by_tf: Dict[str, float] = Field(default_factory=dict)
    market_regime: Optional[str] = None
    market_regime_by_tf: Dict[str, str] = Field(default_factory=dict)
    divergences: List["DivergenceSignal"] = Field(default_factory=list)
    divergences_by_tf: Dict[str, List["DivergenceSignal"]] = Field(default_factory=dict)


class DivergenceSignal(BaseModel):  # type: ignore[misc]
    time: datetime
    type: str  # regular_bearish, regular_bullish, hidden_bearish, hidden_bullish
    indicator: str  # rsi, macd, both
    price: float
    osc_value: float
    description: str
    direction: str  # sell, buy
    timeframe: Optional[str] = None


class StrongLevel(BaseModel):  # type: ignore[misc]
    direction: str  # support/resistance
    price: float
    label: str
    time: Optional[datetime] = None
    kind: Optional[str] = None


class ReactionInfo(BaseModel):  # type: ignore[misc]
    lower: float
    upper: float
    label: str
    bias: str
    timeframe: Optional[str] = None
    score_total: Optional[float] = None
    score_buy: Optional[float] = None
    score_sell: Optional[float] = None
    readiness_pct: Optional[float] = None
    entry_ready: Optional[bool] = None


class LiquidityPool(BaseModel):  # type: ignore[misc]
    lower: float
    upper: float
    kind: str
    bias: str
    label: str
    distance_abs: float
    distance_atr: Optional[float] = None
    in_range: bool = False
    hit_count: int = 0


class LiquidityState(BaseModel):  # type: ignore[misc]
    last_price: Optional[float]
    atr_current: Optional[float]
    atr_percentile: Optional[float] = None
    tick_vs_avg: Optional[float] = None
    structure: Optional[str] = None
    timeframe: str


try:  # Pydantic v2 forward ref resolution
    AnalysisSnapshot.model_rebuild()  # type: ignore[attr-defined]
except Exception:
    pass
