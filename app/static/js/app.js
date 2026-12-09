(() => {
  const SUPPORTED_SYMBOLS = ['XAUUSDc', 'BTCUSDc', 'GBPUSDc', 'EURUSDc', 'USDJPYc', 'USTECc', 'USOILc'];
  const DEFAULT_CANDLE_LIMIT = 100;
  const MAX_CANDLE_LIMIT = 1000000;
  const ANALYSIS_TIMEFRAMES = [
    '1min', '2min', '3min', '4min', '5min', '6min',
    '9min', '10min', '12min', '15min', '20min', '30min',
    '45min', '1h', '2h', '3h', '4h', '6h', '8h', '12h',
    '1d', '1w', '1M',
  ];
  const palette = { buy: '#34d399', sell: '#e04f65', neutral: '#c93352' };

  function resolveInitialSymbol() {
    try {
      const qs = new URLSearchParams(window.location.search).get('symbol');
      if (qs) {
        const matched = SUPPORTED_SYMBOLS.find(s => s.toLowerCase() === qs.trim().toLowerCase());
        if (matched) return matched;
      }
      const saved = localStorage.getItem('radar_active_symbol');
      if (saved && SUPPORTED_SYMBOLS.includes(saved)) return saved;
    } catch (_) {}
    return 'XAUUSDc';
  }

  function resolveInitialScreen() {
    try {
      const qs = new URLSearchParams(window.location.search).get('tab');
      if (qs === 'plan' || qs === 'analysis') return qs;
      const saved = localStorage.getItem('support_active_screen');
      if (saved === 'plan' || saved === 'analysis') return saved;
    } catch (_) {}
    return 'plan';
  }

  let activeSymbol = resolveInitialSymbol();
  let activeScreen = resolveInitialScreen();
  let selectionRevision = 0;

  let chart = null;
  let candleSeries = null;
  let priceLines = [];
  let fibLines = [];
  let strongLines = [];
  let trendSeries = {};
  let markers = [];

  let snapshot = null;
  let activeTf = null;
  let lastCandleTime = 0;
  let candleLimit = DEFAULT_CANDLE_LIMIT;
  let userRangeMain = null;
  let userAdjustedMain = false;
  let suppressRangeEventMain = false;
  let snapshotLoadedRevision = -1;

  let paperStatus = null;
  let symbolsList = [];
  let latestAutoStatus = null;

  let showFib = true;
  let showZones = true;
  let showTrendline = true;
  try {
    const storedFib = localStorage.getItem('showFibLines');
    if (storedFib !== null) showFib = storedFib === '1';
    const storedZones = localStorage.getItem('showZoneLines');
    if (storedZones !== null) showZones = storedZones === '1';
    const storedTl = localStorage.getItem('showTrendlines');
    if (storedTl !== null) showTrendline = storedTl === '1';
  } catch (_) {}

  function activeSymCode() {
    return activeSymbol || snapshot?.symbol || 'XAUUSDc';
  }

  function isSameSymbol(a, b) {
    return String(a || '').trim().toLowerCase() === String(b || '').trim().toLowerCase();
  }

  function symbolDigits(sym) {
    const s = String(sym || activeSymCode()).toUpperCase();
    if (s.includes('BTC') || s.includes('XAU') || s.includes('GOLD') || s.includes('USTEC') || s.includes('NAS100')) return 2;
    if (s.includes('JPY') || s.includes('USOIL') || s.includes('WTI')) return 3;
    return 5;
  }

  function fmtPrice(val, sym) {
    const n = Number(val);
    if (!Number.isFinite(n)) return '-';
    return n.toFixed(symbolDigits(sym));
  }

  function symbolEmoji(sym) {
    const s = String(sym || '').toLowerCase();
    if (s.includes('btc')) return '🟡';
    if (s.includes('gbp')) return '💷';
    if (s.includes('eurusd')) return '💶';
    if (s.includes('eurjpy')) return '💴';
    if (s.includes('usdjpy')) return '💵';
    if (s.includes('ustec') || s.includes('nas100')) return '📈';
    if (s.includes('usoil') || s.includes('wti')) return '🛢️';
    return '🪙';
  }

  function applySeriesPriceFormat(series, sym) {
    if (!series) return;
    const digits = symbolDigits(sym);
    const minMove = Number((10 ** (-digits)).toFixed(digits));
    try {
      series.applyOptions({ priceFormat: { type: 'price', precision: digits, minMove } });
    } catch (_) {}
  }

  function syncCandleInputs(val) {
    const el = document.getElementById('candleLimit');
    if (el) el.value = val === null ? '' : String(val);
  }

  function appendCell(row, value) {
    const cell = document.createElement('td');
    cell.textContent = value === null || value === undefined ? '-' : String(value);
    row.appendChild(cell);
    return cell;
  }

  async function apiRequest(url, options = {}) {
    const response = await fetch(url, options);
    if (!response.ok) {
      let detail = '';
      const body = await response.text();
      try {
        detail = JSON.parse(body).detail || '';
      } catch (_) {
        detail = body;
      }
      throw new Error(detail || `Yêu cầu thất bại (${response.status})`);
    }
    return response.json();
  }

  // =========================================================================
  // HEADER & CHỌN MÃ GIAO DỊCH ĐỘC LẬP PHÍA CLIENT
  // =========================================================================
  function updateSymbolTabsUI(targetSymbol) {
    document.querySelectorAll('#symbolSubNav .paper-subtab').forEach(btn => {
      const sym = btn.getAttribute('data-symbol');
      btn.classList.toggle('active', Boolean(sym && isSameSymbol(sym, targetSymbol)));
    });
    const symbolBadge = document.getElementById('activeSymbolBadge');
    if (symbolBadge && targetSymbol) {
      symbolBadge.textContent = `${symbolEmoji(targetSymbol)} Symbol: ${targetSymbol}`;
    }
  }

  function updateHeaderFromRealtime() {
    const sym = activeSymCode();
    const curSymInfo = (symbolsList || []).find(s => isSameSymbol(s.symbol, sym));
    let bid = null;
    let ask = null;
    if (paperStatus && isSameSymbol(paperStatus.selected_symbol, sym)) {
      bid = Number(paperStatus.bid);
      ask = Number(paperStatus.ask);
    } else if (curSymInfo) {
      bid = Number(curSymInfo.bid);
      ask = Number(curSymInfo.ask);
    }
    if (Number.isFinite(bid) && bid > 0) {
      const txt = Number.isFinite(ask) && ask > 0 ? `${fmtPrice(bid, sym)} / ${fmtPrice(ask, sym)}` : fmtPrice(bid, sym);
      const priceBadge = document.getElementById('priceBadge');
      if (priceBadge) priceBadge.textContent = `Giá hiện tại: ${txt}`;
    } else if (snapshot && snapshot.last_price) {
      const priceBadge = document.getElementById('priceBadge');
      if (priceBadge) priceBadge.textContent = `Giá hiện tại: ${fmtPrice(snapshot.last_price, sym)}`;
    }
    if (latestAutoStatus && isSameSymbol(latestAutoStatus.symbol || sym, sym)) {
      const bias = latestAutoStatus.bias || '-';
      const localBias = latestAutoStatus.local_bias || '-';
      const biasEl = document.getElementById('biasBadge');
      const trendEl = document.getElementById('trendBadge');
      if (biasEl) biasEl.textContent = `Xu hướng ưu tiên: ${bias}`;
      if (trendEl) trendEl.textContent = `Setup/Macro: ${localBias} / ${bias}`;
    }
  }

  function updateBadges(snap) {
    if (!snap) return;
    const sym = snap.symbol || activeSymCode();
    const liveBias = latestAutoStatus?.bias || snap.bias || '-';
    const symbolBadge = document.getElementById('activeSymbolBadge');
    if (symbolBadge) symbolBadge.textContent = `${symbolEmoji(sym)} Symbol: ${sym}`;
    const regimeTopBadge = document.getElementById('regimeBadge');
    if (regimeTopBadge) regimeTopBadge.textContent = `Trạng thái: ${snap.market_regime || '-'}`;
    const rsiTopBadge = document.getElementById('rsiBadge');
    if (rsiTopBadge) {
      const rsiVal = snap.rsi_current;
      rsiTopBadge.textContent = rsiVal !== null && rsiVal !== undefined ? `RSI(14): ${rsiVal}` : 'RSI(14): -';
    }
    const biasEl = document.getElementById('biasBadge');
    if (biasEl) biasEl.textContent = `Xu hướng ưu tiên: ${liveBias}`;
    if (!latestAutoStatus) {
      const trendEl = document.getElementById('trendBadge');
      if (trendEl) trendEl.textContent = `H4/H1: ${snap.trend_h4 || '-'} / ${snap.trend_h1 || '-'}`;
    }
    updateHeaderFromRealtime();
    const sweepEl = document.getElementById('sweepNote');
    if (sweepEl) {
      if (snap.sweep_note && snap.sweep_note.note) {
        sweepEl.style.display = 'block';
        sweepEl.textContent = snap.sweep_note.note;
      } else {
        sweepEl.style.display = 'none';
      }
    }
  }

  async function loadHeaderStatus() {
    const rev = selectionRevision;
    const sym = activeSymCode();
    const [symRes, stRes, autoRes] = await Promise.allSettled([
      apiRequest('/api/paper/symbols'),
      apiRequest('/api/paper/status'),
      apiRequest(`/api/paper/auto/status?symbol=${encodeURIComponent(sym)}`),
    ]);
    if (rev !== selectionRevision) return;
    if (symRes.status === 'fulfilled' && Array.isArray(symRes.value)) {
      symbolsList = symRes.value;
    }
    if (stRes.status === 'fulfilled') {
      paperStatus = stRes.value;
    }
    if (autoRes.status === 'fulfilled') {
      latestAutoStatus = autoRes.value;
    }
    updateHeaderFromRealtime();
  }

  async function switchSymbolTab(targetSymbol) {
    if (!SUPPORTED_SYMBOLS.includes(targetSymbol) || isSameSymbol(targetSymbol, activeSymbol)) {
      updateSymbolTabsUI(activeSymbol);
      return;
    }
    activeSymbol = targetSymbol;
    try {
      localStorage.setItem('radar_active_symbol', activeSymbol);
    } catch (_) {}
    selectionRevision += 1;
    latestAutoStatus = null;
    userRangeMain = null;
    userAdjustedMain = false;
    updateSymbolTabsUI(activeSymbol);
    clearAnalysisView();
    const tasks = [loadHeaderStatus()];
    if (activeScreen === 'plan') {
      tasks.push(loadPlanManager());
    } else if (activeScreen === 'analysis') {
      tasks.push(loadSnapshot());
    }
    await Promise.all(tasks);
  }

  // =========================================================================
  // BIỂU ĐỒ PHÂN TÍCH (SMC / FIBONACCI / TRENDLINE)
  // =========================================================================
  function initChart() {
    const chartEl = document.getElementById('chart');
    if (!chartEl || chart) return;
    chart = LightweightCharts.createChart(chartEl, {
      layout: { background: { color: 'transparent' }, textColor: '#dbe4f8', fontFamily: 'Be Vietnam Pro' },
      grid: { vertLines: { visible: false }, horzLines: { visible: false } },
      rightPriceScale: { borderColor: 'rgba(116,138,199,0.24)', scaleMargins: { top: 0.08, bottom: 0.08 } },
      timeScale: { borderColor: 'rgba(116,138,199,0.24)', timeVisible: true, secondsVisible: false, barSpacing: 14, rightOffset: 8 },
      crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
      handleScroll: { mouseWheel: false, pressedMouseMove: true },
      handleScale: { mouseWheel: false, pinch: false, axisPressedMouseMove: { price: true, time: true } },
    });
    candleSeries = chart.addCandlestickSeries({
      upColor: palette.buy,
      downColor: palette.sell,
      borderUpColor: palette.buy,
      borderDownColor: palette.sell,
      wickUpColor: palette.buy,
      wickDownColor: palette.sell,
    });
    chart.timeScale().subscribeVisibleLogicalRangeChange(range => {
      if (suppressRangeEventMain) return;
      userRangeMain = range;
      userAdjustedMain = true;
    });
  }

  function clearPriceLines() {
    if (!candleSeries) {
      priceLines = [];
      return;
    }
    priceLines.forEach(l => candleSeries.removePriceLine(l));
    priceLines = [];
  }

  function clearFibLines() {
    if (!candleSeries) {
      fibLines = [];
      return;
    }
    fibLines.forEach(l => candleSeries.removePriceLine(l));
    fibLines = [];
  }

  function clearStrongLines() {
    if (!candleSeries) {
      strongLines = [];
      return;
    }
    strongLines.forEach(l => candleSeries.removePriceLine(l));
    strongLines = [];
  }

  function clearAnalysisTrendlines() {
    if (!chart) {
      trendSeries = {};
      return;
    }
    const prevSuppress = suppressRangeEventMain;
    suppressRangeEventMain = true;
    try {
      Object.values(trendSeries || {}).forEach(series => {
        try {
          chart.removeSeries(series);
        } catch (e) {
          console.warn('Không thể gỡ trendline:', e);
        }
      });
    } finally {
      trendSeries = {};
      suppressRangeEventMain = prevSuppress;
    }
  }

  function normalizeCandlePoints(candles, valueSelector) {
    if (!Array.isArray(candles) || candles.length < 2) return [];
    const selector = typeof valueSelector === 'function' ? valueSelector : (c => Number(c.close));
    const byTime = new Map();
    candles.forEach(c => {
      const t = Math.floor(new Date(c.datetime).getTime() / 1000);
      const y = selector(c);
      if (Number.isFinite(t) && t > 0 && Number.isFinite(y)) {
        byTime.set(t, y);
      }
    });
    return Array.from(byTime.entries())
      .sort((a, b) => a[0] - b[0])
      .map(([t, y]) => ({ t, y }));
  }

  function computeTrendline(candles, opts = {}) {
    const points = normalizeCandlePoints(candles, opts.valueSelector);
    if (points.length < 2) return null;
    const startX = points[0].t;
    const endX = points[points.length - 1].t;
    if (!(endX > startX)) return null;

    const n = points.length;
    const meanX = points.reduce((s, p) => s + p.t, 0) / n;
    const meanY = points.reduce((s, p) => s + p.y, 0) / n;
    let denom = 0;
    let num = 0;
    points.forEach(p => {
      const dx = p.t - meanX;
      num += dx * (p.y - meanY);
      denom += dx * dx;
    });
    if (denom <= 0) return null;
    const slope = num / denom;
    const intercept = meanY - slope * meanX;
    const startVal = intercept + slope * startX;
    const endVal = intercept + slope * endX;
    return {
      slope,
      line: [
        { time: startX, value: startVal },
        { time: endX, value: endVal },
      ],
      anchors: [
        { time: startX, value: startVal },
        { time: endX, value: endVal },
      ],
    };
  }

  function computeConservativeTrendline(candles, side) {
    const selector = side === 'high' ? (c => Number(c.high)) : (c => Number(c.low));
    const base = computeTrendline(candles, { valueSelector: selector });
    if (!base || !base.line || base.line.length < 2) return base;
    const points = normalizeCandlePoints(candles, selector);
    if (points.length < 2) return base;
    const x1 = base.line[0].time;
    const x2 = base.line[base.line.length - 1].time;
    const y1 = base.line[0].value;
    const y2 = base.line[base.line.length - 1].value;
    const slope = (y2 - y1) / Math.max(x2 - x1, 1e-9);
    const intercept = y1 - slope * x1;
    if (side === 'high') {
      const maxResidual = Math.max(...points.map(p => p.y - (slope * p.t + intercept)), 0);
      if (maxResidual > 0) {
        base.line = base.line.map(pt => ({ ...pt, value: pt.value + maxResidual }));
        base.anchors = base.anchors.map(pt => ({ ...pt, value: pt.value + maxResidual }));
      }
    } else if (side === 'low') {
      const minResidual = Math.min(...points.map(p => p.y - (slope * p.t + intercept)), 0);
      if (minResidual < 0) {
        base.line = base.line.map(pt => ({ ...pt, value: pt.value + minResidual }));
        base.anchors = base.anchors.map(pt => ({ ...pt, value: pt.value + minResidual }));
      }
    }
    return base;
  }

  function trendColorForTf(tf) {
    const map = {
      '1w': '#22d3ee',
      '1d': '#f97316',
      '4h': '#38bdf8',
      '3h': '#38bdf8',
      '1h': '#84cc16',
      '45min': '#c084fc',
      '30min': '#a78bfa',
      '20min': '#eab308',
      '15min': '#60a5fa',
      '9min': '#14b8a6',
      '5min': '#34d399',
      '3min': '#f59e0b',
      '1min': '#cbd5e1',
    };
    return map[tf] || '#38bdf8';
  }

  function renderAnalysisTrendLegend(items, tf, slopeDirTxt = '') {
    const el = document.getElementById('analysisTrendLegend');
    if (!el) return;
    el.innerHTML = '';
    if (!showTrendline) {
      el.style.display = 'none';
      return;
    }
    el.style.display = 'flex';
    if (!items || !items.length) {
      el.textContent = `Trendline (${tf || '-'}): chưa đủ dữ liệu nến để tính.`;
      return;
    }
    const title = document.createElement('span');
    title.style.color = 'var(--gold-soft)';
    title.style.fontWeight = '600';
    title.textContent = `Trendline ${tf}${slopeDirTxt ? ` (${slopeDirTxt})` : ''}:`;
    el.appendChild(title);
    items.forEach(({ label, color, dashed }) => {
      const span = document.createElement('span');
      span.style.display = 'inline-flex';
      span.style.alignItems = 'center';
      span.style.gap = '6px';
      span.style.fontSize = '12px';
      span.style.color = 'var(--muted)';
      const swatch = document.createElement('span');
      swatch.style.width = '14px';
      swatch.style.height = '0px';
      swatch.style.borderTop = `${dashed ? '2px dashed' : '2px solid'} ${color}`;
      const txt = document.createElement('span');
      txt.textContent = label;
      span.append(swatch, txt);
      el.appendChild(span);
    });
  }

  function slicedCandlesForTf(tf) {
    const raw = snapshot?.timeframes?.[tf];
    if (!Array.isArray(raw) || !raw.length) return [];
    const effLimit = Number.isFinite(candleLimit)
      ? Math.max(10, Math.min(raw.length, candleLimit))
      : raw.length;
    return raw.slice(-effLimit);
  }

  function renderAnalysisTrendlines(tf, candlesOverride) {
    clearAnalysisTrendlines();
    const targetTf = tf || activeTf;
    if (!showTrendline) {
      renderAnalysisTrendLegend([], targetTf);
      return;
    }
    const candles = Array.isArray(candlesOverride) ? candlesOverride : slicedCandlesForTf(targetTf);
    if (!chart || !candles.length) {
      renderAnalysisTrendLegend([], targetTf);
      return;
    }

    const baseColor = trendColorForTf(targetTf);
    const axisTrend = computeTrendline(candles);
    const highTrend = computeConservativeTrendline(candles, 'high');
    const lowTrend = computeConservativeTrendline(candles, 'low');
    const legendItems = [];
    const sym = activeSymCode();

    const prevSuppress = suppressRangeEventMain;
    suppressRangeEventMain = true;
    try {
      const addSeries = (key, color, res, labelTxt, dashed = false) => {
        if (!res || !Array.isArray(res.line) || res.line.length < 2) return;
        const series = chart.addLineSeries({
          color,
          lineWidth: 2,
          priceLineVisible: false,
          lastValueVisible: true,
          crosshairMarkerVisible: false,
          autoscaleInfoProvider: () => null,
          lineStyle: dashed ? LightweightCharts.LineStyle.Dashed : LightweightCharts.LineStyle.Solid,
        });
        applySeriesPriceFormat(series, sym);
        series.setData(res.line);
        trendSeries[key] = series;
        legendItems.push({ label: labelTxt, color, dashed });
      };

      const tfShort = targetTf.endsWith('min') ? targetTf.replace('min', 'm') : targetTf;
      addSeries('axis', baseColor, axisTrend, `Trục ${tfShort}`, true);
      addSeries('ctl-high', '#fb7185', highTrend, 'CTL High (Kháng cự)', false);
      addSeries('ctl-low', '#22c55e', lowTrend, 'CTL Low (Hỗ trợ)', false);

      if (userAdjustedMain && userRangeMain) {
        chart.timeScale().setVisibleLogicalRange(userRangeMain);
      }
    } finally {
      suppressRangeEventMain = prevSuppress;
    }

    let slopeDirTxt = '';
    if (axisTrend && axisTrend.line.length === 2) {
      const delta = axisTrend.line[1].value - axisTrend.line[0].value;
      slopeDirTxt = delta > 0 ? '↗ Dốc lên' : delta < 0 ? '↘ Dốc xuống' : '→ Đi ngang';
    }
    renderAnalysisTrendLegend(legendItems, targetTf, slopeDirTxt);
  }

  function setCandles(candles) {
    if (!candles || !candles.length || !candleSeries || !chart) return [];
    applySeriesPriceFormat(candleSeries, activeSymCode());
    const effLimit = Number.isFinite(candleLimit)
      ? Math.max(10, Math.min(candles.length, candleLimit))
      : candles.length;
    const sliced = candles.slice(-effLimit);
    const dataMap = new Map();
    sliced.forEach(c => {
      const t = Math.floor(new Date(c.datetime).getTime() / 1000);
      if (!Number.isFinite(t) || t <= 0) return;
      dataMap.set(t, {
        time: t,
        open: Number(c.open),
        high: Number(c.high),
        low: Number(c.low),
        close: Number(c.close),
      });
    });
    const data = Array.from(dataMap.values()).sort((a, b) => a.time - b.time);
    suppressRangeEventMain = true;
    candleSeries.setData(data);
    suppressRangeEventMain = false;
    lastCandleTime = data.length ? data[data.length - 1].time : 0;
    chart.timeScale().applyOptions({ barSpacing: 14, rightOffset: 8 });
    if (userAdjustedMain && userRangeMain) {
      chart.timeScale().setVisibleLogicalRange(userRangeMain);
    } else {
      chart.timeScale().fitContent();
    }
    return sliced;
  }

  function tfToSeconds(tf) {
    const map = {
      '1min': 60, '2min': 120, '3min': 180, '4min': 240, '5min': 300, '6min': 360,
      '9min': 540, '10min': 600, '12min': 720, '15min': 900, '20min': 1200,
      '30min': 1800, '45min': 2700, '1h': 3600, '2h': 7200, '3h': 10800,
      '4h': 14400, '6h': 21600, '8h': 28800, '12h': 43200, '1d': 86400,
      '1w': 604800, '1M': 2592000,
    };
    return map[tf] || 3600;
  }

  function renderMarkers(reversals, breakouts, tf, divergences) {
    if (!candleSeries) return;
    let mapped = [];
    if (Array.isArray(reversals)) {
      mapped = mapped.concat(
        reversals.slice(0, 2).map(r => ({
          time: Math.floor(new Date(r.time).getTime() / 1000),
          position: r.direction === 'buy' ? 'belowBar' : 'aboveBar',
          color: r.direction === 'buy' ? palette.buy : palette.sell,
          shape: r.direction === 'buy' ? 'arrowUp' : 'arrowDown',
          text: `Đảo chiều ${r.direction === 'buy' ? 'tăng' : 'giảm'}: ${r.pattern}`,
          offsetY: 0,
        }))
      );
    }
    if (Array.isArray(breakouts)) {
      const tfSec = tfToSeconds(tf || activeTf || '45min');
      const cutoff = lastCandleTime ? lastCandleTime - tfSec : null;
      mapped = mapped.concat(
        breakouts
          .map(b => ({ ...b, _ts: Math.floor(new Date(b.time).getTime() / 1000) }))
          .filter(b => cutoff === null || b._ts >= cutoff)
          .slice(0, 2)
          .map(b => ({
            time: b._ts,
            position: b.direction === 'up' ? 'belowBar' : 'aboveBar',
            color: '#ffd166',
            shape: 'circle',
            text: `Break ${b.direction === 'up' ? 'lên' : 'xuống'} (OB ${b.zone_bias === 'sell' ? 'bán' : b.zone_bias === 'buy' ? 'mua' : ''}${b.zone_label ? ': ' + b.zone_label : ''})`,
            offsetY: 0,
          }))
      );
    }
    const divs = Array.isArray(divergences) ? divergences : (snapshot?.divergences_by_tf?.[tf] || snapshot?.divergences || []);
    if (Array.isArray(divs)) {
      mapped = mapped.concat(
        divs.slice(0, 4).map(d => {
          const isBuy = d.direction === 'buy';
          const indText = d.indicator === 'both' ? 'RSI & MACD' : d.indicator.toUpperCase();
          let label = `Phân kỳ [${indText}]`;
          if (d.type === 'regular_bearish') label = `🔻 Phân kỳ đỉnh [${indText}]: ĐẢO CHIỀU GIẢM ➔ Canh BÁN`;
          else if (d.type === 'hidden_bearish') label = `🔻 Phân kỳ ẩn giảm [${indText}]: TIẾP DIỄN GIẢM ➔ BÁN theo trend`;
          else if (d.type === 'regular_bullish') label = `🟢 Phân kỳ đáy [${indText}]: ĐẢO CHIỀU TĂNG ➔ Canh MUA`;
          else if (d.type === 'hidden_bullish') label = `🟢 Phân kỳ ẩn tăng [${indText}]: TIẾP DIỄN TĂNG ➔ MUA theo trend`;
          return {
            time: Math.floor(new Date(d.time).getTime() / 1000),
            position: isBuy ? 'belowBar' : 'aboveBar',
            color: isBuy ? '#22c55e' : '#ff2d55',
            shape: isBuy ? 'arrowUp' : 'arrowDown',
            text: label,
            offsetY: 0,
          };
        })
      );
    }
    mapped.sort((a, b) => a.time - b.time);
    markers = mapped;
    candleSeries.setMarkers(markers);
  }

  function renderZones(zones) {
    clearPriceLines();
    const listEl = document.getElementById('zoneList');
    if (listEl) listEl.innerHTML = '';
    if (!zones || !candleSeries) return;
    const sorted = [...zones].sort((a, b) => a.lower - b.lower);
    const kindColor = {
      accumulation: '#7ce7ac',
      distribution: '#ffb86c',
      sweep: '#ffd166',
      pivot: '#4da3ff',
      swing: '#4da3ff',
      fib: '#80ffdb',
      orderblock: '#9c6ff7',
      impulse: '#ff6b6b',
    };
    sorted.forEach(z => {
      if (z.kind === 'fib') return;
      if (z.kind === 'swing' || z.kind === 'pivot') return;
      const color = kindColor[z.kind] || palette[z.bias] || palette.neutral;
      if (showZones) {
        priceLines.push(candleSeries.createPriceLine({
          price: z.lower, color, lineStyle: LightweightCharts.LineStyle.Dotted, lineWidth: 1, title: `${z.label || z.kind} - đáy`,
        }));
        priceLines.push(candleSeries.createPriceLine({
          price: z.upper, color, lineStyle: LightweightCharts.LineStyle.Solid, lineWidth: 2, title: `${z.label || z.kind} - đỉnh`,
        }));
      }
      if (listEl) {
        const li = document.createElement('li');
        li.className = z.bias === 'buy' ? 'zone-buy' : z.bias === 'sell' ? 'zone-sell' : '';
        const biasText = z.bias === 'buy' ? 'mua' : z.bias === 'sell' ? 'bán' : 'trung lập';
        li.textContent = `${fmtPrice(z.lower)}–${fmtPrice(z.upper)} ${z.label || z.kind} [${z.kind}] (${biasText})`;
        listEl.appendChild(li);
      }
    });
  }

  function renderFibs(fibs, weeklyFibs) {
    clearFibLines();
    const ul = document.getElementById('fibList');
    const ulWeek = document.getElementById('weeklyFibList');
    if (ul) ul.innerHTML = '';
    if (ulWeek) ulWeek.innerHTML = '';
    if (!fibs && !weeklyFibs) return;
    const describe = (kind, price) => {
      if (kind === 'Hồi quy') return `Nếu đang MUA: chờ hồi về ${price} để gom; nếu đang BÁN: chờ hồi lên ${price} để bán.`;
      return `Mục tiêu chốt lời/mở rộng sóng quanh ${price}.`;
    };
    const addLines = (list, color, targetUl, width = 1, withLine = true) => {
      if (!list || !targetUl) return;
      list.forEach(f => {
        if (withLine && showFib && candleSeries) {
          fibLines.push(candleSeries.createPriceLine({
            price: f.price, color, lineStyle: LightweightCharts.LineStyle.Dashed, lineWidth: width,
          }));
        }
        const li = document.createElement('li');
        const ptxt = fmtPrice(f.price);
        const reason = f.reason || describe(f.kind, ptxt);
        li.textContent = `${f.label}: ${ptxt} (${f.kind}) – ${reason}`;
        targetUl.appendChild(li);
      });
    };
    addLines(fibs || [], 'rgba(77,163,255,0.7)', ul);
    addLines(weeklyFibs || [], 'rgba(255,184,108,0.9)', ulWeek, 1, false);
  }

  function renderStrongLevels(strongLevels) {
    clearStrongLines();
    const listEl = document.getElementById('strongLevelList');
    if (listEl) listEl.innerHTML = '';
    if (!Array.isArray(strongLevels) || !candleSeries) return;
    strongLevels.forEach(s => {
      const isSupport = s.direction === 'support';
      const color = isSupport ? '#22c55e' : '#ff2d55';
      if (showZones) {
        strongLines.push(candleSeries.createPriceLine({
          price: Number(s.price),
          color,
          lineWidth: 3,
          lineStyle: LightweightCharts.LineStyle.Dashed,
          title: `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${fmtPrice(s.price)}`,
        }));
      }
      if (listEl) {
        const li = document.createElement('li');
        li.style.color = color;
        li.style.padding = '6px 8px';
        li.style.border = `1px solid ${color}`;
        li.style.borderRadius = '8px';
        li.style.background = isSupport ? 'rgba(34,197,94,0.12)' : 'rgba(255,45,85,0.12)';
        li.textContent = `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${fmtPrice(s.price)} (${s.label || s.kind || ''})`;
        listEl.appendChild(li);
      }
    });
  }

  function renderAnnotations(annos) {
    const ul = document.getElementById('annoList');
    if (!ul) return;
    ul.innerHTML = '';
    if (!annos) return;
    annos.forEach(txt => {
      const li = document.createElement('li');
      li.textContent = txt;
      ul.appendChild(li);
    });
  }

  function renderReactions(flags) {
    const ul = document.getElementById('reactionList');
    if (!ul) return;
    ul.innerHTML = '';
    const f = flags || {};
    let biasTxt = null;
    if (snapshot && snapshot.reaction_zone) {
      const rz = snapshot.reaction_zone;
      const li = document.createElement('li');
      biasTxt = rz.bias === 'buy' ? 'mua' : rz.bias === 'sell' ? 'bán' : 'trung lập';
      const scoreParts = [];
      if (rz.score_total !== undefined && rz.score_total !== null) scoreParts.push(`Điểm: ${Number(rz.score_total).toFixed(1)}`);
      if (rz.score_buy !== undefined && rz.score_buy !== null && rz.bias === 'buy') scoreParts.push(`(mua ${Number(rz.score_buy).toFixed(1)})`);
      if (rz.score_sell !== undefined && rz.score_sell !== null && rz.bias === 'sell') scoreParts.push(`(bán ${Number(rz.score_sell).toFixed(1)})`);
      if (rz.readiness_pct !== undefined && rz.readiness_pct !== null) {
        scoreParts.push(`Ready: ${Number(rz.readiness_pct).toFixed(1)}%${rz.entry_ready ? ' ✅' : ''}`);
      }
      const scoreTxt = scoreParts.length ? ' • ' + scoreParts.join(' ') : '';
      li.textContent = `Quan sát vùng: ${fmtPrice(rz.lower)}–${fmtPrice(rz.upper)} (${rz.label || rz.bias} | bias ${biasTxt})${scoreTxt}`;
      li.style.color = '#7ce7ac';
      ul.appendChild(li);
    }
    const items = [
      { key: 'wick_touch', label: 'Nến râu dài: giá thử phá vùng nhưng bị từ chối (pinbar/hammer/shooting star)' },
      { key: 'structure_flip', label: 'Đổi cấu trúc khung nhỏ sau khi chạm vùng' },
      { key: 'sweep_reject', label: 'Quét xuyên nhưng đóng trong vùng' },
      { key: 'range_contraction', label: 'Đà suy yếu / biên độ co lại trong vùng' },
      { key: 'compression', label: 'Độ nén thấp, dễ nhảy mạnh (VAR)' },
      { key: 'volume_fade', label: 'Volume hạ nhiệt sau spike' },
      { key: 'structure_break', label: 'Phá đáy/đỉnh vi mô nhịp trước' },
      { key: 'volume_spike', label: 'Spike khối lượng/tick rồi lùi lại' },
      { key: 'volume_reject', label: 'Quét VAH/VAL rồi đóng trong value area' },
      { key: 'trend_align', label: 'Bias vùng trùng hướng EMA' },
      { key: 'trend_counter', label: 'Bias vùng ngược EMA' },
      { key: 'failed_break', label: 'Đóng cửa vượt vùng 1–2 nến (phản ứng thất bại)' },
      { key: 'reversal_signal', label: 'Nến đảo chiều/engulfing gần mép vùng' },
      { key: 'bos_volume', label: 'Break cấu trúc khung nhỏ kèm volume cao' },
      { key: 'time_in_zone', label: 'Giá nằm trong vùng lâu (>=4/10 bar)' },
      { key: 'confluence', label: 'Trùng Fib/Order Block' },
      { key: 'divergence_signal', label: 'Có phân kỳ RSI / MACD xác nhận hướng vùng' },
    ];
    const liRetest = document.createElement('li');
    if (f.retest_success) liRetest.textContent = '✅ Retest mép vùng thành công';
    else if (f.retest_fail) liRetest.textContent = '✅ Retest mép vùng thất bại';
    else liRetest.textContent = '❌ Chưa có retest mép vùng';
    ul.appendChild(liRetest);
    items.forEach(it => {
      const li = document.createElement('li');
      const ok = !!f[it.key];
      const biasHint = biasTxt ? ` (nghiêng ${biasTxt})` : '';
      li.textContent = `${ok ? '✅' : '❌'} ${it.label}${biasHint}`;
      ul.appendChild(li);
    });
  }

  function updateAnalysisIndicators(targetTf) {
    const rsiVal = snapshot?.rsi_by_tf?.[targetTf] ?? snapshot?.rsi_current;
    const regimeVal = snapshot?.market_regime_by_tf?.[targetTf] ?? snapshot?.market_regime;

    const rsiPill = document.getElementById('analysisRsiBadge');
    if (rsiPill) {
      if (rsiVal !== undefined && rsiVal !== null) {
        let rsiState = 'Trung lập';
        let rsiColor = '#ffd166';
        let rsiBg = 'rgba(255, 209, 102, 0.15)';
        if (rsiVal >= 70) {
          rsiState = 'Quá mua';
          rsiColor = '#ff7e67';
          rsiBg = 'rgba(255, 126, 103, 0.15)';
        } else if (rsiVal <= 30) {
          rsiState = 'Quá bán';
          rsiColor = '#7ce7ac';
          rsiBg = 'rgba(124, 231, 172, 0.15)';
        }
        rsiPill.textContent = `RSI(14): ${rsiVal} (${rsiState})`;
        rsiPill.style.color = rsiColor;
        rsiPill.style.borderColor = rsiColor;
        rsiPill.style.backgroundColor = rsiBg;
      } else {
        rsiPill.textContent = 'RSI(14): -';
      }
    }

    const regimePill = document.getElementById('analysisRegimeBadge');
    if (regimePill) {
      if (regimeVal) {
        regimePill.textContent = `Trạng thái: ${regimeVal}`;
        if (regimeVal.includes('Tích luỹ')) {
          regimePill.style.color = '#7ce7ac';
          regimePill.style.borderColor = '#10b981';
          regimePill.style.backgroundColor = 'rgba(16, 185, 129, 0.15)';
        } else if (regimeVal.includes('Phân phối')) {
          regimePill.style.color = '#ffb86c';
          regimePill.style.borderColor = '#f59e0b';
          regimePill.style.backgroundColor = 'rgba(245, 158, 11, 0.15)';
        } else if (regimeVal.includes('Sóng đẩy')) {
          const isUp = regimeVal.includes('tăng');
          regimePill.style.color = isUp ? '#34d399' : '#f87171';
          regimePill.style.borderColor = isUp ? '#10b981' : '#ef4444';
          regimePill.style.backgroundColor = isUp ? 'rgba(16, 185, 129, 0.18)' : 'rgba(239, 68, 68, 0.18)';
        } else {
          regimePill.style.color = '#4da3ff';
          regimePill.style.borderColor = '#3b82f6';
          regimePill.style.backgroundColor = 'rgba(59, 130, 246, 0.15)';
        }
      } else {
        regimePill.textContent = 'Trạng thái: -';
      }
    }

    const divPill = document.getElementById('analysisDivBadge');
    if (divPill) {
      const divs = snapshot?.divergences_by_tf?.[targetTf] || (targetTf === activeTf ? snapshot?.divergences : []);
      if (divs && divs.length > 0) {
        const firstDiv = divs[0];
        const isBuy = firstDiv.direction === 'buy';
        const indText = firstDiv.indicator === 'both' ? 'RSI & MACD' : firstDiv.indicator.toUpperCase();
        let divLabel = isBuy
          ? `🟢 Phân kỳ đáy [${indText}] ➔ ĐẢO CHIỀU TĂNG (Canh MUA)`
          : `🔻 Phân kỳ đỉnh [${indText}] ➔ ĐẢO CHIỀU GIẢM (Canh BÁN)`;
        if (firstDiv.type === 'hidden_bullish') divLabel = `🟢 Phân kỳ ẩn tăng [${indText}] ➔ TIẾP DIỄN TĂNG (MUA theo trend)`;
        else if (firstDiv.type === 'hidden_bearish') divLabel = `🔻 Phân kỳ ẩn giảm [${indText}] ➔ TIẾP DIỄN GIẢM (BÁN theo trend)`;
        divPill.textContent = divLabel;
        divPill.style.display = 'inline-block';
        divPill.style.color = isBuy ? '#22c55e' : '#ff2d55';
        divPill.style.borderColor = isBuy ? '#16a34a' : '#e11d48';
        divPill.style.backgroundColor = isBuy ? 'rgba(34, 197, 94, 0.15)' : 'rgba(255, 45, 85, 0.15)';
      } else {
        divPill.style.display = 'none';
      }
    }
  }

  function renderForTf(tf) {
    if (!snapshot || !snapshot.timeframes || !tf) return;
    const total = (snapshot.timeframes[tf] || []).length;
    if (!Number.isFinite(candleLimit) || candleLimit > total) {
      candleLimit = total;
      syncCandleInputs(candleLimit);
    }
    const sliced = setCandles(snapshot.timeframes[tf]);
    renderZones(snapshot?.zones_by_tf?.[tf] || snapshot?.zones);
    renderFibs(snapshot?.fib_levels_by_tf?.[tf] || snapshot?.fib_levels, snapshot?.weekly_fib_levels);
    renderStrongLevels(snapshot?.strong_levels_by_tf?.[tf] || snapshot?.strong_levels);
    renderAnalysisTrendlines(tf, sliced);
    renderAnnotations(snapshot?.annotations_by_tf?.[tf] || snapshot?.annotations);
    renderReactions(snapshot?.reaction_flags);
    renderMarkers(
      snapshot?.last_reversals_by_tf?.[tf] || snapshot?.last_reversals || [],
      snapshot?.breakouts_by_tf?.[tf] || snapshot?.breakouts || [],
      tf,
      snapshot?.divergences_by_tf?.[tf] || snapshot?.divergences || []
    );
    updateAnalysisIndicators(tf);
  }

  function buildTfSwitch(timeframes) {
    const tfSwitch = document.getElementById('tfSwitch');
    if (!tfSwitch) return;
    tfSwitch.innerHTML = '';
    const available = Object.keys(timeframes || {}).filter(tf => Array.isArray(timeframes[tf]) && timeframes[tf].length > 0);
    const tfs = [
      ...ANALYSIS_TIMEFRAMES.filter(tf => available.includes(tf)),
      ...available.filter(tf => !ANALYSIS_TIMEFRAMES.includes(tf)),
    ];
    if (tfs.length === 0) {
      tfSwitch.innerHTML = '<span style="color:#ff7e67;font-weight:600;">Không có dữ liệu timeframes</span>';
      if (candleSeries) {
        candleSeries.setData([]);
        candleSeries.setMarkers([]);
      }
      clearAnalysisTrendlines();
      return;
    }
    const selectedTf = (activeTf && tfs.includes(activeTf))
      ? activeTf
      : (tfs.includes('9min') ? '9min' : (tfs.includes('3min') ? '3min' : tfs[0]));

    tfs.forEach(tf => {
      const btn = document.createElement('button');
      btn.textContent = tf.endsWith('min') ? tf.replace('min', 'm') : tf;
      btn.dataset.tf = tf;
      btn.title = tf;
      btn.onclick = () => {
        activeTf = tf;
        document.querySelectorAll('#tfSwitch button').forEach(b => b.classList.toggle('active', b.dataset.tf === tf));
        renderForTf(tf);
      };
      tfSwitch.appendChild(btn);
    });
    activeTf = selectedTf;
    const btnDefault = [...tfSwitch.querySelectorAll('button')].find(b => b.dataset.tf === selectedTf);
    if (btnDefault) btnDefault.classList.add('active');
    renderForTf(selectedTf);
    syncCandleInputs(candleLimit);
  }

  function setupCandleLimitInput() {
    const el = document.getElementById('candleLimit');
    const applyBtn = document.getElementById('applyLimit');
    const apply = () => {
      if (!el) return;
      const val = parseInt(el.value, 10);
      if (Number.isFinite(val) && val >= 10 && val <= MAX_CANDLE_LIMIT) {
        candleLimit = val;
      } else if (el.value.trim() === '') {
        candleLimit = null;
      } else {
        return;
      }
      syncCandleInputs(candleLimit);
      if (snapshot && snapshot.timeframes) {
        const tfList = Object.keys(snapshot.timeframes);
        const tf = activeTf && snapshot.timeframes[activeTf] ? activeTf : tfList[0];
        if (tf) {
          activeTf = tf;
          const sliced = setCandles(snapshot.timeframes[tf]);
          renderAnalysisTrendlines(tf, sliced);
          renderMarkers(
            snapshot.last_reversals_by_tf?.[tf] || snapshot.last_reversals || [],
            snapshot.breakouts_by_tf?.[tf] || snapshot.breakouts || [],
            tf,
            snapshot?.divergences_by_tf?.[tf] || snapshot?.divergences || []
          );
        }
      }
    };
    if (el) {
      el.addEventListener('change', apply);
      el.addEventListener('keyup', e => {
        if (e.key === 'Enter') apply();
      });
    }
    if (applyBtn) applyBtn.addEventListener('click', apply);
    syncCandleInputs(candleLimit);
  }

  function setupToggleFibButton() {
    const btn = document.getElementById('toggleFibBtn');
    if (!btn) return;
    const updateBtn = () => {
      if (showFib) {
        btn.textContent = '📐 Ẩn đường Fib';
        btn.style.background = 'rgba(77, 163, 255, 0.18)';
        btn.style.borderColor = 'rgba(77, 163, 255, 0.4)';
        btn.style.color = '#4da3ff';
        btn.title = 'Bấm để ẩn các đường Fibonacci trên biểu đồ';
      } else {
        btn.textContent = '📐 Hiện đường Fib';
        btn.style.background = 'rgba(255, 255, 255, 0.05)';
        btn.style.borderColor = 'var(--border)';
        btn.style.color = 'var(--muted)';
        btn.title = 'Bấm để hiển thị các đường Fibonacci trên biểu đồ';
      }
    };
    updateBtn();
    btn.addEventListener('click', () => {
      showFib = !showFib;
      try { localStorage.setItem('showFibLines', showFib ? '1' : '0'); } catch (_) {}
      updateBtn();
      if (!showFib) {
        clearFibLines();
      } else if (snapshot) {
        const currentTf = activeTf || '9min';
        const fibs = snapshot?.fib_levels_by_tf?.[currentTf] || snapshot?.fib_levels;
        renderFibs(fibs, snapshot?.weekly_fib_levels);
      }
    });
  }

  function setupToggleZonesButton() {
    const btn = document.getElementById('toggleZonesBtn');
    if (!btn) return;
    const updateBtn = () => {
      if (showZones) {
        btn.textContent = '🧱 Ẩn vùng giá';
        btn.style.background = 'rgba(156, 111, 247, 0.18)';
        btn.style.borderColor = 'rgba(156, 111, 247, 0.45)';
        btn.style.color = '#c4b5fd';
        btn.title = 'Bấm để ẩn các đường vùng giá trên biểu đồ';
      } else {
        btn.textContent = '🧱 Hiện vùng giá';
        btn.style.background = 'rgba(255, 255, 255, 0.05)';
        btn.style.borderColor = 'var(--border)';
        btn.style.color = 'var(--muted)';
        btn.title = 'Bấm để hiển thị các đường vùng giá trên biểu đồ';
      }
    };
    updateBtn();
    btn.addEventListener('click', () => {
      showZones = !showZones;
      try { localStorage.setItem('showZoneLines', showZones ? '1' : '0'); } catch (_) {}
      updateBtn();
      if (!showZones) {
        clearPriceLines();
        clearStrongLines();
      } else if (snapshot) {
        const currentTf = activeTf || '9min';
        renderZones(snapshot?.zones_by_tf?.[currentTf] || snapshot?.zones);
        renderStrongLevels(snapshot?.strong_levels_by_tf?.[currentTf] || snapshot?.strong_levels);
      }
    });
  }

  function setupToggleTrendlineButton() {
    const btn = document.getElementById('toggleTrendlineBtn');
    if (!btn) return;
    const updateBtn = () => {
      if (showTrendline) {
        btn.textContent = '📈 Ẩn Trendline';
        btn.style.background = 'rgba(34, 197, 94, 0.18)';
        btn.style.borderColor = 'rgba(34, 197, 94, 0.45)';
        btn.style.color = '#4ade80';
        btn.title = 'Bấm để ẩn các đường Trendline trên biểu đồ';
      } else {
        btn.textContent = '📈 Hiện Trendline';
        btn.style.background = 'rgba(255, 255, 255, 0.05)';
        btn.style.borderColor = 'var(--border)';
        btn.style.color = 'var(--muted)';
        btn.title = 'Bấm để hiển thị các đường Trendline trên biểu đồ';
      }
    };
    updateBtn();
    btn.addEventListener('click', () => {
      showTrendline = !showTrendline;
      try { localStorage.setItem('showTrendlines', showTrendline ? '1' : '0'); } catch (_) {}
      updateBtn();
      if (!showTrendline) {
        clearAnalysisTrendlines();
        renderAnalysisTrendLegend([], activeTf);
      } else if (snapshot && activeTf) {
        renderAnalysisTrendlines(activeTf);
      }
    });
  }

  function clearAnalysisView() {
    snapshot = null;
    snapshotLoadedRevision = -1;
    if (candleSeries) {
      candleSeries.setData([]);
      candleSeries.setMarkers([]);
    }
    clearPriceLines();
    clearFibLines();
    clearStrongLines();
    clearAnalysisTrendlines();
    renderAnalysisTrendLegend([], activeTf);
    renderZones([]);
    renderFibs([], []);
    renderStrongLevels([]);
    renderAnnotations([]);
    renderReactions({});
    renderMarkers([], [], activeTf);
  }

  async function loadSnapshot() {
    const revision = selectionRevision;
    const sym = activeSymCode();
    try {
      const snap = await apiRequest(`/api/snapshot?symbol=${encodeURIComponent(sym)}`);
      if (revision !== selectionRevision) return;
      snapshot = snap;
      snapshotLoadedRevision = revision;
      if (activeScreen === 'analysis') {
        if (!chart) initChart();
        const chartEl = document.getElementById('chart');
        if (chart && chartEl && chartEl.clientWidth > 0) {
          chart.applyOptions({ width: chartEl.clientWidth });
        }
        buildTfSwitch(snap.timeframes);
      }
      updateBadges(snap);
      const errBox = document.getElementById('errorBox');
      if (errBox) {
        errBox.style.display = 'none';
        errBox.textContent = '';
      }
    } catch (e) {
      if (revision !== selectionRevision) return;
      console.error('Không tải được snapshot', e);
      clearAnalysisView();
      const errBox = document.getElementById('errorBox');
      if (errBox) {
        errBox.style.display = 'block';
        errBox.textContent = 'Không tải được snapshot: ' + (e?.message || e);
      }
    }
  }

  // =========================================================================
  // BẢNG QUẢN LÝ & CHỈNH SỬA PLAN THANH KHOẢN + KHIÊN TIN ĐỎ (TAB PLAN)
  // =========================================================================
  function currentPlanSymbol() {
    return activeSymCode();
  }

  function flashPlanMsg(msg, isErr = false) {
    const box = document.getElementById('planFeedbackMsg');
    if (!box) return;
    box.style.color = isErr ? '#ff7e67' : '#7ce7ac';
    box.textContent = msg;
    if (!isErr) {
      setTimeout(() => {
        if (box.textContent === msg) box.textContent = '';
      }, 4500);
    }
  }

  function renderPlanData(data) {
    if (!data) return;
    const sym = data.symbol || currentPlanSymbol();
    const titleEl = document.getElementById('planSymbolLevelsTitle');
    if (titleEl) titleEl.textContent = `🎯 Mốc Key Liquidity của ${sym} (${(data.symbol_plan?.key_levels || []).length} mốc)`;

    const metaEl = document.getElementById('planMetaSummary');
    if (metaEl) {
      const genTxt = data.generated_at ? new Date(data.generated_at).toLocaleString('vi-VN') : 'Chưa tạo';
      metaEl.textContent = `Cập nhật gần nhất: ${genTxt} • ${data.macro_summary || ''}`;
    }

    const restoreBtn = document.getElementById('planRestoreHiddenBtn');
    if (restoreBtn) {
      if ((data.hidden_count || 0) > 0) {
        restoreBtn.style.display = 'inline-flex';
        restoreBtn.textContent = `♻️ Khôi phục ${data.hidden_count} mốc Auto đã ẩn`;
      } else {
        restoreBtn.style.display = 'none';
      }
    }

    const drBar = document.getElementById('planDealingRangeBar');
    const dr = data.symbol_plan?.dealing_range_4h || {};
    const minPoolSc = data.symbol_plan?.base_min_pool_score ?? 2.5;
    const mLbl = (dr.macro_tf || '4h').toUpperCase();
    const sLbl = (dr.setup_tf || '1h').toUpperCase();
    if (drBar) {
      drBar.innerHTML = dr.high
        ? `📐 <b>Dealing Range ${mLbl} (${sym}):</b> Đáy <code>${dr.low}</code> — Cân bằng (EQ) <code>${dr.equilibrium}</code> — Đỉnh <code>${dr.high}</code> &nbsp;|&nbsp; Bias ${mLbl}: <b>${dr.bias_4h || 'neutral'}</b> / ${sLbl}: <b>${dr.bias_1h || 'neutral'}</b> &nbsp;|&nbsp; 🎯 Ngưỡng L2 cơ sở: <b>&ge; ${minPoolSc}đ</b>`
        : `📐 <b>${sym}:</b> Bấm <i>"🔄 Tự tính lại Plan 7 mã"</i> để nạp Dealing Range &amp; các mốc D1/W1/M1 chuyên biệt mới nhất.`;
    }

    const lvBody = document.getElementById('planLevelsBody');
    if (lvBody) {
      lvBody.replaceChildren();
      const kls = data.symbol_plan?.key_levels || [];
      if (kls.length === 0) {
        const tr = document.createElement('tr');
        const td = document.createElement('td');
        td.colSpan = 6;
        td.className = 'muted';
        td.textContent = 'Chưa có mốc Key Liquidity nào cho mã này.';
        tr.appendChild(td);
        lvBody.appendChild(tr);
      }
      const KIND_LABELS = {
        weekly_sr_anchor: '🎯 Điểm Tựa Tuần',
        daily_sr_anchor: '🎯 Điểm Tựa Ngày',
        climax_high: '💥 Râu Thanh Lý Đỉnh H1',
        climax_low: '💥 Râu Thanh Lý Đáy H1',
        pmh: 'Đỉnh Tháng Trước (PMH)',
        pml: 'Đáy Tháng Trước (PML)',
        pwh: 'Đỉnh Tuần Trước (PWH)',
        pwl: 'Đáy Tuần Trước (PWL)',
        pdh: 'Đỉnh Ngày Trước (PDH)',
        pdl: 'Đáy Ngày Trước (PDL)',
        asia_high: 'Đỉnh Phiên Á / Tokyo',
        asia_low: 'Đáy Phiên Á / Tokyo',
        london_high: 'Đỉnh Phiên Âu / London',
        london_low: 'Đáy Phiên Âu / London',
        ny_high: 'Đỉnh Phiên Mỹ / ETF',
        ny_low: 'Đáy Phiên Mỹ / ETF',
        custom_key: '📌 Cản Tùy Chỉnh',
      };
      const pxInputEl = document.getElementById('planNewPrice');
      if (pxInputEl && data.symbol_plan?.last_price) {
        pxInputEl.placeholder = `VD: ${fmtPrice(data.symbol_plan.last_price, sym)}`;
      }
      kls.forEach((kl, idx) => {
        const enabled = kl.enabled !== false;
        const tr = document.createElement('tr');
        if (!enabled) tr.style.opacity = '0.45';

        const isPers = Boolean(kl.persistent_sr) || kl.kind === 'weekly_sr_anchor';
        const isDailyAnchor = kl.kind === 'daily_sr_anchor';
        const srcLabel = kl.manual
          ? (isPers ? '📌🎯 Ghim Vòng lặp' : '📌 Thủ công')
          : (isPers ? '🎯🔄 Điểm Tựa Tuần' : (isDailyAnchor ? '🎯⚡ Điểm Tựa Ngày' : '🤖 Auto'));
        const srcCell = appendCell(tr, srcLabel);
        if (isPers) {
          srcCell.style.color = '#fbbf24';
          srcCell.style.fontWeight = '600';
        } else if (isDailyAnchor) {
          srcCell.style.color = '#38bdf8';
          srcCell.style.fontWeight = '600';
        }
        const sideCell = appendCell(tr, kl.side === 'sell' ? '🔴 BSL (Đỉnh)' : '🟢 SSL (Đáy)');
        sideCell.style.color = kl.side === 'sell' ? '#ff7e67' : '#7ce7ac';
        sideCell.style.fontWeight = '600';

        const pxCell = appendCell(tr, fmtPrice(kl.price, sym));
        pxCell.style.fontFamily = 'monospace';
        pxCell.style.fontWeight = '700';

        const niceLbl = kl.label || KIND_LABELS[kl.kind] || kl.kind;
        appendCell(tr, `${niceLbl} [${kl.source_tf || '1d'}]`);
        appendCell(tr, `${kl.base_score ?? 3.2}đ`);

        const actTd = document.createElement('td');
        actTd.style.display = 'flex';
        actTd.style.gap = '4px';

        const editBtn = document.createElement('button');
        editBtn.type = 'button';
        editBtn.className = 'paper-button';
        editBtn.style.padding = '3px 7px';
        editBtn.style.fontSize = '11.5px';
        editBtn.textContent = '✏️ Sửa';
        editBtn.addEventListener('click', async () => {
          const newPx = prompt(`Nhập mức giá mới cho "${niceLbl}":`, String(kl.price));
          if (newPx === null) return;
          const parsed = parseFloat(newPx);
          if (!Number.isFinite(parsed) || parsed <= 0) return alert('Mức giá không hợp lệ!');
          const newLbl = prompt('Nhãn ghi chú:', kl.label || '') ?? (kl.label || '');
          try {
            const updated = await apiRequest('/api/plan/key-level', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({
                symbol: sym,
                index: idx,
                kind: kl.kind || 'custom_key',
                side: kl.side,
                price: parsed,
                base_score: Number(kl.base_score || 3.3),
                label: newLbl,
                enabled,
                persistent_sr: isPers,
                touch_count: Number(kl.touch_count || (isPers ? 2 : 1)),
              }),
            });
            renderPlanData(updated);
            flashPlanMsg(`✓ Đã cập nhật & ghim mốc ${fmtPrice(parsed, sym)} cho ${sym}!`);
          } catch (e) {
            flashPlanMsg(e.message, true);
          }
        });

        const toggleBtn = document.createElement('button');
        toggleBtn.type = 'button';
        toggleBtn.className = 'paper-button';
        toggleBtn.style.padding = '3px 7px';
        toggleBtn.style.fontSize = '11.5px';
        toggleBtn.textContent = enabled ? '⏸ Tắt' : '▶ Bật';
        toggleBtn.addEventListener('click', async () => {
          try {
            const updated = await apiRequest('/api/plan/key-level/toggle', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ symbol: sym, index: idx }),
            });
            renderPlanData(updated);
          } catch (e) {
            flashPlanMsg(e.message, true);
          }
        });

        const delBtn = document.createElement('button');
        delBtn.type = 'button';
        delBtn.className = 'paper-button danger';
        delBtn.style.padding = '3px 7px';
        delBtn.style.fontSize = '11.5px';
        delBtn.textContent = '✕';
        delBtn.addEventListener('click', async () => {
          try {
            const updated = await apiRequest('/api/plan/key-level/delete', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ symbol: sym, index: idx }),
            });
            renderPlanData(updated);
            flashPlanMsg(`Đã xóa mốc ${kl.price}.`);
          } catch (e) {
            flashPlanMsg(e.message, true);
          }
        });

        actTd.append(editBtn, toggleBtn, delBtn);
        tr.appendChild(actTd);
        lvBody.appendChild(tr);
      });
    }

    const azBox = document.getElementById('planAvoidZonesList');
    if (azBox) {
      const azs = data.symbol_plan?.avoid_zones || [];
      azBox.replaceChildren();
      if (azs.length === 0) {
        azBox.textContent = 'Không có vùng Avoid Zone nào trên mã này.';
      } else {
        azs.forEach((az, idx) => {
          const item = document.createElement('div');
          item.style.cssText = 'display:flex; justify-content:space-between; align-items:center; padding:6px 8px; border:1px solid var(--border); border-radius:6px; margin-bottom:5px;';
          const tag = az.manual ? '📌' : '🤖';
          const txt = document.createElement('span');
          txt.textContent = `${tag} [${az.lower} – ${az.upper}] (Điểm >= ${az.min_pool_score}đ) • ${az.reason || ''}`;
          const rm = document.createElement('button');
          rm.type = 'button';
          rm.className = 'paper-button danger';
          rm.style.padding = '2px 7px';
          rm.textContent = 'Xóa';
          rm.addEventListener('click', async () => {
            try {
              const updated = await apiRequest('/api/plan/avoid-zone/delete', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ symbol: sym, index: idx }),
              });
              renderPlanData(updated);
            } catch (e) {
              flashPlanMsg(e.message, true);
            }
          });
          item.append(txt, rm);
          azBox.appendChild(item);
        });
      }
    }

    const nwBody = document.getElementById('planNewsBody');
    if (nwBody) {
      nwBody.replaceChildren();
      const wins = [
        ...(data.news_blackout_windows || []).map(w => ({ ...w, _wtype: 'news' })),
        ...(data.thin_liquidity_windows || []).map(w => ({ ...w, _wtype: 'thin' })),
      ];
      if (wins.length === 0) {
        const tr = document.createElement('tr');
        const td = document.createElement('td');
        td.colSpan = 6;
        td.className = 'muted';
        td.textContent = 'Hiện không có lịch khóa tin đỏ nào đang chờ.';
        tr.appendChild(td);
        nwBody.appendChild(tr);
      }
      wins.forEach(w => {
        const tr = document.createElement('tr');
        appendCell(tr, w.manual ? '📌 Thủ công' : '🤖 Auto');
        appendCell(tr, w._wtype === 'thin' ? `🏖️ ${w.title}` : w.title);
        appendCell(tr, (w.currencies || []).join(', '));
        appendCell(tr, `${w.start_vn} → ${w.end_vn}`);
        const stCell = appendCell(tr, w.active_now ? '🔴 ĐANG KHÓA' : '⏳ Đã lên lịch');
        stCell.style.color = w.active_now ? '#ff7e67' : '#fbbf24';
        stCell.style.fontWeight = '600';

        const delTd = document.createElement('td');
        const dBtn = document.createElement('button');
        dBtn.type = 'button';
        dBtn.className = 'paper-button danger';
        dBtn.style.padding = '3px 7px';
        dBtn.textContent = '✕';
        dBtn.addEventListener('click', async () => {
          try {
            const updated = await apiRequest(`/api/plan/news-blackout/delete?symbol=${encodeURIComponent(sym)}`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ window_type: w._wtype, index: w._index }),
            });
            renderPlanData(updated);
            flashPlanMsg('Đã gỡ cửa sổ khóa tin.');
          } catch (e) {
            flashPlanMsg(e.message, true);
          }
        });
        delTd.appendChild(dBtn);
        tr.appendChild(delTd);
        nwBody.appendChild(tr);
      });
    }
  }

  async function loadPlanManager() {
    const rev = selectionRevision;
    try {
      const sym = currentPlanSymbol();
      const data = await apiRequest(`/api/plan?symbol=${encodeURIComponent(sym)}`);
      if (rev !== selectionRevision) return;
      renderPlanData(data);
    } catch (e) {
      if (rev !== selectionRevision) return;
      flashPlanMsg(`Không tải được Plan: ${e.message}`, true);
    }
  }

  function bindPlanEvents() {
    const planAddLevelBtn = document.getElementById('planAddLevelBtn');
    if (planAddLevelBtn) {
      planAddLevelBtn.addEventListener('click', async () => {
        const sym = currentPlanSymbol();
        const side = document.getElementById('planNewSide').value;
        const kindEl = document.getElementById('planNewKind');
        const kind = kindEl ? kindEl.value : 'custom_key';
        const isPers = kind === 'weekly_sr_anchor';
        const price = parseFloat(document.getElementById('planNewPrice').value);
        const score = parseFloat(document.getElementById('planNewScore').value) || (isPers ? 3.8 : 3.4);
        const label = document.getElementById('planNewLabel').value.trim();
        if (!Number.isFinite(price) || price <= 0) {
          return flashPlanMsg('Vui lòng nhập mức giá hợp lệ (> 0).', true);
        }
        try {
          const updated = await apiRequest('/api/plan/key-level', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              symbol: sym,
              kind,
              side,
              price,
              base_score: score,
              label,
              persistent_sr: isPers,
              touch_count: isPers ? 2 : 1,
            }),
          });
          document.getElementById('planNewPrice').value = '';
          document.getElementById('planNewLabel').value = '';
          renderPlanData(updated);
          flashPlanMsg(`✓ Đã thêm & ghim mốc ${fmtPrice(price, sym)} cho ${sym} (Engine nhận nóng ngay lập tức)!`);
        } catch (e) {
          flashPlanMsg(e.message, true);
        }
      });
    }

    const planAddAzBtn = document.getElementById('planAddAzBtn');
    if (planAddAzBtn) {
      planAddAzBtn.addEventListener('click', async () => {
        const sym = currentPlanSymbol();
        const lower = parseFloat(document.getElementById('planAzLower').value);
        const upper = parseFloat(document.getElementById('planAzUpper').value);
        const minScore = parseFloat(document.getElementById('planAzScore').value) || 3.5;
        const reason = document.getElementById('planAzReason').value.trim();
        if (!Number.isFinite(lower) || !Number.isFinite(upper) || upper <= lower) {
          return flashPlanMsg('Vui lòng nhập Giá dưới < Giá trên.', true);
        }
        try {
          const updated = await apiRequest('/api/plan/avoid-zone', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ symbol: sym, lower, upper, min_pool_score: minScore, reason }),
          });
          document.getElementById('planAzLower').value = '';
          document.getElementById('planAzUpper').value = '';
          renderPlanData(updated);
          flashPlanMsg(`✓ Đã ghim vùng Avoid Zone [${lower} – ${upper}] cho ${sym}!`);
        } catch (e) {
          flashPlanMsg(e.message, true);
        }
      });
    }

    document.querySelectorAll('[data-quick-lock]').forEach(btn => {
      btn.addEventListener('click', async () => {
        const mins = parseInt(btn.getAttribute('data-quick-lock'), 10);
        const ccyVal = document.getElementById('planQuickNewsCcy').value;
        const ccys = ccyVal === 'USD' ? ['USD', 'XAU'] : [ccyVal];
        const sym = currentPlanSymbol();
        try {
          const updated = await apiRequest(`/api/plan/news-blackout?symbol=${encodeURIComponent(sym)}`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              title: `⚡ Khóa Khẩn Cấp ${mins}p (${ccys.join(',')})`,
              currencies: ccys,
              duration_minutes: mins,
            }),
          });
          renderPlanData(updated);
          flashPlanMsg(`🛡️ ĐÃ BẬT KHIÊN TIN ĐỎ KHẨN CẤP (${ccys.join(', ')}) TRONG ${mins} PHÚT!`);
        } catch (e) {
          flashPlanMsg(e.message, true);
        }
      });
    });

    const planAddNewsBtn = document.getElementById('planAddNewsBtn');
    if (planAddNewsBtn) {
      planAddNewsBtn.addEventListener('click', async () => {
        const sym = currentPlanSymbol();
        const title = document.getElementById('planNewsTitle').value.trim() || '📌 Khóa Tin Hẹn Giờ';
        const ccys = document.getElementById('planNewsCcys').value.split(',').map(s => s.trim()).filter(Boolean);
        const startVn = document.getElementById('planNewsStart').value;
        const endVn = document.getElementById('planNewsEnd').value;
        if (!startVn || !endVn) {
          return flashPlanMsg('Vui lòng chọn đủ Giờ bắt đầu và Giờ kết thúc (GMT+7).', true);
        }
        try {
          const updated = await apiRequest(`/api/plan/news-blackout?symbol=${encodeURIComponent(sym)}`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ title, currencies: ccys, start_vn: startVn, end_vn: endVn }),
          });
          renderPlanData(updated);
          flashPlanMsg(`✓ Đã hẹn giờ khóa tin "${title}" thành công!`);
        } catch (e) {
          flashPlanMsg(e.message, true);
        }
      });
    }

    const planRebuildAutoBtn = document.getElementById('planRebuildAutoBtn');
    if (planRebuildAutoBtn) {
      planRebuildAutoBtn.addEventListener('click', async () => {
        const orig = planRebuildAutoBtn.textContent;
        planRebuildAutoBtn.disabled = true;
        planRebuildAutoBtn.textContent = '⏳ Đang tính lại 7 mã & quét lịch tin...';
        try {
          const sym = currentPlanSymbol();
          const updated = await apiRequest(`/api/plan/rebuild?symbol=${encodeURIComponent(sym)}`, { method: 'POST' });
          renderPlanData(updated);
          flashPlanMsg('✓ Đã làm mới toàn bộ mốc Auto 7 mã (giữ nguyên 100% mốc Ghim 📌 của bạn)!');
        } catch (e) {
          flashPlanMsg(e.message, true);
        } finally {
          planRebuildAutoBtn.disabled = false;
          planRebuildAutoBtn.textContent = orig;
        }
      });
    }

    const planRestoreHiddenBtn = document.getElementById('planRestoreHiddenBtn');
    if (planRestoreHiddenBtn) {
      planRestoreHiddenBtn.addEventListener('click', async () => {
        try {
          const sym = currentPlanSymbol();
          const updated = await apiRequest(`/api/plan/restore-hidden?symbol=${encodeURIComponent(sym)}`, { method: 'POST' });
          renderPlanData(updated);
          flashPlanMsg(`✓ Đã khôi phục các mốc Auto đã ẩn cho ${sym}!`);
        } catch (e) {
          flashPlanMsg(e.message, true);
        }
      });
    }
  }

  // =========================================================================
  // CHUYỂN TAB & VÒNG ĐỜI KHỞI TẠO TRANG SUPPORT
  // =========================================================================
  async function switchScreen(screen) {
    activeScreen = screen === 'analysis' ? 'analysis' : 'plan';
    try { localStorage.setItem('support_active_screen', activeScreen); } catch (_) {}
    document.querySelectorAll('#screenNav .screen-tab').forEach(btn => {
      btn.classList.toggle('active', btn.dataset.screen === activeScreen);
    });
    document.querySelectorAll('.screen-panel').forEach(panel => {
      panel.classList.toggle('active', panel.dataset.screen === activeScreen);
    });
    if (activeScreen === 'analysis') {
      if (!chart) initChart();
      const chartEl = document.getElementById('chart');
      if (chart && chartEl && chartEl.clientWidth > 0) {
        chart.applyOptions({ width: chartEl.clientWidth });
      }
      if (snapshotLoadedRevision !== selectionRevision || !snapshot) {
        await loadSnapshot();
      } else {
        buildTfSwitch(snapshot.timeframes);
      }
    } else {
      await loadPlanManager();
    }
  }

  function bindUiEvents() {
    document.querySelectorAll('#screenNav .screen-tab').forEach(btn => {
      btn.addEventListener('click', () => {
        if (btn.dataset.screen) switchScreen(btn.dataset.screen);
      });
    });
    document.querySelectorAll('#symbolSubNav .paper-subtab').forEach(btn => {
      btn.addEventListener('click', () => {
        const sym = btn.getAttribute('data-symbol');
        if (sym) switchSymbolTab(sym);
      });
    });
    const refreshSnapshotBtn = document.getElementById('refreshSnapshotBtn');
    if (refreshSnapshotBtn) {
      refreshSnapshotBtn.addEventListener('click', () => loadSnapshot());
    }
    window.addEventListener('resize', () => {
      const chartEl = document.getElementById('chart');
      if (chart && chartEl && chartEl.clientWidth > 0 && activeScreen === 'analysis') {
        chart.applyOptions({ width: chartEl.clientWidth });
      }
    });
    setupCandleLimitInput();
    setupToggleFibButton();
    setupToggleZonesButton();
    setupToggleTrendlineButton();
    bindPlanEvents();
  }

  async function initializeSupportPage() {
    updateSymbolTabsUI(activeSymbol);
    bindUiEvents();
    await Promise.all([loadHeaderStatus(), switchScreen(activeScreen)]);
  }

  initializeSupportPage();

  setInterval(() => {
    if (document.hidden) return;
    loadHeaderStatus();
    if (activeScreen === 'plan') loadPlanManager();
    else if (activeScreen === 'analysis') loadSnapshot();
  }, 15000);

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) return;
    loadHeaderStatus();
    if (activeScreen === 'plan') loadPlanManager();
    else if (activeScreen === 'analysis') loadSnapshot();
  });
})();
