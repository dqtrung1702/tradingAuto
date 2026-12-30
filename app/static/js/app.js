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
  const VN_TIME_ZONE = 'Asia/Ho_Chi_Minh';

  function parseUtcDate(val) {
    if (val == null || val === '') return null;
    if (val instanceof Date) return Number.isNaN(val.getTime()) ? null : val;
    if (typeof val === 'number') {
      if (!Number.isFinite(val) || val <= 0) return null;
      const ms = val < 1e11 ? val * 1000 : val;
      const d = new Date(ms);
      return Number.isNaN(d.getTime()) ? null : d;
    }
    const raw = String(val).trim();
    if (!raw) return null;
    if (/^\d+(\.\d+)?$/.test(raw)) {
      const n = Number(raw);
      if (!Number.isFinite(n) || n <= 0) return null;
      const ms = n < 1e11 ? n * 1000 : n;
      const d = new Date(ms);
      return Number.isNaN(d.getTime()) ? null : d;
    }
    let normalized = raw.includes('T') ? raw : raw.replace(' ', 'T');
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(normalized) && !/(?:Z|[+-]\d{2}:?\d{2})$/i.test(normalized)) {
      normalized += 'Z';
    }
    const d = new Date(normalized);
    return Number.isNaN(d.getTime()) ? null : d;
  }

  function getVnDateParts(val) {
    const d = parseUtcDate(val);
    if (!d) return null;
    const parts = new Intl.DateTimeFormat('en-GB', {
      timeZone: VN_TIME_ZONE,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    }).formatToParts(d).reduce((acc, p) => {
      acc[p.type] = p.value;
      return acc;
    }, {});
    if (parts.hour === '24') parts.hour = '00';
    return parts;
  }

  function fmtDateTimeVn(val, includeSeconds = true) {
    const p = getVnDateParts(val);
    if (!p) return '-';
    return includeSeconds
      ? `${p.day}/${p.month}/${p.year} ${p.hour}:${p.minute}:${p.second}`
      : `${p.day}/${p.month}/${p.year} ${p.hour}:${p.minute}`;
  }

  function toUtcEpochSec(val) {
    const d = parseUtcDate(val);
    if (!d) return NaN;
    return Math.floor(d.getTime() / 1000);
  }

  function formatChartCrosshairTimeVn(time) {
    if (typeof time === 'number') {
      return fmtDateTimeVn(time, false);
    }
    if (time && typeof time === 'object' && 'year' in time && 'month' in time && 'day' in time) {
      const dd = String(time.day).padStart(2, '0');
      const mm = String(time.month).padStart(2, '0');
      return `${dd}/${mm}/${time.year}`;
    }
    return String(time ?? '');
  }

  function formatChartTickMarkVn(time, tickMarkType) {
    if (typeof time === 'number') {
      const p = getVnDateParts(time);
      if (!p) return '';
      if (tickMarkType === 0) return p.year;
      if (tickMarkType === 1) return `${p.month}/${p.year}`;
      if (tickMarkType === 2) return `${p.day}/${p.month}`;
      if (tickMarkType === 4) return `${p.hour}:${p.minute}:${p.second}`;
      return `${p.hour}:${p.minute}`;
    }
    if (time && typeof time === 'object' && 'year' in time && 'month' in time && 'day' in time) {
      const dd = String(time.day).padStart(2, '0');
      const mm = String(time.month).padStart(2, '0');
      if (tickMarkType === 0) return String(time.year);
      if (tickMarkType === 1) return `${mm}/${time.year}`;
      return `${dd}/${mm}`;
    }
    return String(time ?? '');
  }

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
      if (qs === 'plan' || qs === 'analysis' || qs === 'report') return qs;
      const saved = localStorage.getItem('support_active_screen');
      if (saved === 'plan' || saved === 'analysis' || saved === 'report') return saved;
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
  let showChartText = true;
  try {
    const storedFib = localStorage.getItem('showFibLines');
    if (storedFib !== null) showFib = storedFib === '1';
    const storedZones = localStorage.getItem('showZoneLines');
    if (storedZones !== null) showZones = storedZones === '1';
    const storedTl = localStorage.getItem('showTrendlines');
    if (storedTl !== null) showTrendline = storedTl === '1';
    const storedTxt = localStorage.getItem('showChartText');
    if (storedTxt !== null) showChartText = storedTxt === '1';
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

  function escHtml(v) {
    return String(v ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  async function apiRequest(url, options = {}) {
    const { timeoutMs = 12000, ...fetchOptions } = options;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const response = await fetch(url, { ...fetchOptions, signal: ctrl.signal });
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
    } catch (err) {
      if (err && err.name === 'AbortError') {
        throw new Error(`Yêu cầu quá thời gian chờ (${Math.round(timeoutMs / 1000)}s)`);
      }
      throw err;
    } finally {
      clearTimeout(timer);
    }
  }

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
    } else if (activeScreen === 'report') {
      tasks.push(loadTradingReport());
    }
    await Promise.all(tasks);
  }

  function initChart() {
    const chartEl = document.getElementById('chart');
    if (!chartEl || chart) return;
    chart = LightweightCharts.createChart(chartEl, {
      layout: { background: { color: 'transparent' }, textColor: '#dbe4f8', fontFamily: 'Be Vietnam Pro' },
      grid: { vertLines: { visible: false }, horzLines: { visible: false } },
      rightPriceScale: { borderColor: 'rgba(52,211,153,0.36)', scaleMargins: { top: 0.08, bottom: 0.08 } },
      localization: { locale: 'vi-VN', timeFormatter: formatChartCrosshairTimeVn },
      timeScale: { borderColor: 'rgba(52,211,153,0.36)', timeVisible: true, secondsVisible: false, barSpacing: 14, rightOffset: 8, tickMarkFormatter: formatChartTickMarkVn },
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
      const t = toUtcEpochSec(c.datetime);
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
      const t = toUtcEpochSec(c.datetime);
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
          time: toUtcEpochSec(r.time),
          position: r.direction === 'buy' ? 'belowBar' : 'aboveBar',
          color: r.direction === 'buy' ? palette.buy : palette.sell,
          shape: r.direction === 'buy' ? 'arrowUp' : 'arrowDown',
          text: showChartText ? `Đảo chiều ${r.direction === 'buy' ? 'tăng' : 'giảm'}: ${r.pattern}` : '',
          offsetY: 0,
        }))
      );
    }
    if (Array.isArray(breakouts)) {
      const tfSec = tfToSeconds(tf || activeTf || '45min');
      const cutoff = lastCandleTime ? lastCandleTime - tfSec : null;
      mapped = mapped.concat(
        breakouts
          .map(b => ({ ...b, _ts: toUtcEpochSec(b.time) }))
          .filter(b => cutoff === null || b._ts >= cutoff)
          .slice(0, 2)
          .map(b => ({
            time: b._ts,
            position: b.direction === 'up' ? 'belowBar' : 'aboveBar',
            color: '#ffd166',
            shape: 'circle',
            text: showChartText ? `Break ${b.direction === 'up' ? 'lên' : 'xuống'} (OB ${b.zone_bias === 'sell' ? 'bán' : b.zone_bias === 'buy' ? 'mua' : ''}${b.zone_label ? ': ' + b.zone_label : ''})` : '',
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
            time: toUtcEpochSec(d.time),
            position: isBuy ? 'belowBar' : 'aboveBar',
            color: isBuy ? '#22c55e' : '#ff2d55',
            shape: isBuy ? 'arrowUp' : 'arrowDown',
            text: showChartText ? label : '',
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
          price: z.lower, color, lineStyle: LightweightCharts.LineStyle.Dotted, lineWidth: 1, title: showChartText ? `${z.label || z.kind} - đáy` : '',
        }));
        priceLines.push(candleSeries.createPriceLine({
          price: z.upper, color, lineStyle: LightweightCharts.LineStyle.Solid, lineWidth: 2, title: showChartText ? `${z.label || z.kind} - đỉnh` : '',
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

  function renderFibs(fibs, weeklyFibs, currentPrice = null) {
    clearFibLines();
    const ul = document.getElementById('fibList');
    const ulWeek = document.getElementById('weeklyFibList');
    if (ul) ul.innerHTML = '';
    if (ulWeek) ulWeek.innerHTML = '';
    if (!fibs && !weeklyFibs) return;
    let curPx = Number(currentPrice);
    if (!Number.isFinite(curPx) || curPx <= 0) {
      const tfCandles = snapshot?.timeframes?.[activeTf] || Object.values(snapshot?.timeframes || {})[0];
      if (Array.isArray(tfCandles) && tfCandles.length) {
        curPx = Number(tfCandles[tfCandles.length - 1]?.close);
      }
    }
    const describe = (kind, price) => {
      if (kind === 'Hồi quy') return `Nếu đang MUA: chờ hồi về ${price} để gom; nếu đang BÁN: chờ hồi lên ${price} để bán.`;
      return `Mục tiêu chốt lời/mở rộng sóng quanh ${price}.`;
    };
    const makeCurrentPriceLi = () => {
      const li = document.createElement('li');
      li.style.fontWeight = '700';
      li.style.color = '#f5c542';
      li.style.padding = '5px 8px';
      li.style.margin = '4px 0';
      li.style.borderRadius = '6px';
      li.style.border = '1px solid rgba(245, 197, 66, 0.55)';
      li.style.background = 'rgba(245, 197, 66, 0.14)';
      li.textContent = `📍 Giá hiện tại: ${fmtPrice(curPx)}`;
      return li;
    };
    const addLines = (list, color, targetUl, width = 1, withLine = true) => {
      if (!list || !targetUl) return;
      const items = [...list].sort((a, b) => Number(a.price) - Number(b.price));
      const hasCur = Number.isFinite(curPx) && curPx > 0;
      let curInserted = false;
      items.forEach(f => {
        if (withLine && showFib && candleSeries) {
          fibLines.push(candleSeries.createPriceLine({
            price: f.price, color, lineStyle: LightweightCharts.LineStyle.Dashed, lineWidth: width,
          }));
        }
        if (hasCur && !curInserted && curPx <= Number(f.price)) {
          targetUl.appendChild(makeCurrentPriceLi());
          curInserted = true;
        }
        const li = document.createElement('li');
        const ptxt = fmtPrice(f.price);
        const reason = f.reason || describe(f.kind, ptxt);
        li.textContent = `${f.label}: ${ptxt} (${f.kind}) – ${reason}`;
        targetUl.appendChild(li);
      });
      if (hasCur && !curInserted && items.length > 0) {
        targetUl.appendChild(makeCurrentPriceLi());
      }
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
          title: showChartText ? `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${fmtPrice(s.price)}` : '',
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
    const curClose = Array.isArray(sliced) && sliced.length ? Number(sliced[sliced.length - 1]?.close) : null;
    renderFibs(snapshot?.fib_levels_by_tf?.[tf] || snapshot?.fib_levels, snapshot?.weekly_fib_levels, curClose);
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

  function setupToggleTextButton() {
    const btn = document.getElementById('toggleTextBtn');
    if (!btn) return;
    const updateBtn = () => {
      if (showChartText) {
        btn.textContent = '🏷️ Ẩn chữ';
        btn.style.background = 'rgba(251, 191, 36, 0.18)';
        btn.style.borderColor = 'rgba(251, 191, 36, 0.45)';
        btn.style.color = '#fbbf24';
        btn.title = 'Bấm để ẩn toàn bộ chữ và nhãn trên biểu đồ';
      } else {
        btn.textContent = '🏷️ Hiện chữ';
        btn.style.background = 'rgba(255, 255, 255, 0.05)';
        btn.style.borderColor = 'var(--border)';
        btn.style.color = 'var(--muted)';
        btn.title = 'Bấm để hiển thị lại chữ và nhãn trên biểu đồ';
      }
    };
    updateBtn();
    btn.addEventListener('click', () => {
      showChartText = !showChartText;
      try { localStorage.setItem('showChartText', showChartText ? '1' : '0'); } catch (_) {}
      updateBtn();
      if (!snapshot) return;
      const currentTf = activeTf || '9min';
      renderZones(snapshot?.zones_by_tf?.[currentTf] || snapshot?.zones);
      renderStrongLevels(snapshot?.strong_levels_by_tf?.[currentTf] || snapshot?.strong_levels);
      renderMarkers(
        snapshot?.last_reversals_by_tf?.[currentTf] || snapshot?.last_reversals || [],
        snapshot?.breakouts_by_tf?.[currentTf] || snapshot?.breakouts || [],
        currentTf,
        snapshot?.divergences_by_tf?.[currentTf] || snapshot?.divergences || []
      );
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
      const genTxt = data.generated_at ? fmtDateTimeVn(data.generated_at) : 'Chưa tạo';
      metaEl.textContent = `Cập nhật gần nhất (UTC+7): ${genTxt} • ${data.macro_summary || ''}`;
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
        ? `📐 <b>Dealing Range ${escHtml(mLbl)} (${escHtml(sym)}):</b> Đáy <code>${escHtml(dr.low)}</code> — Cân bằng (EQ) <code>${escHtml(dr.equilibrium)}</code> — Đỉnh <code>${escHtml(dr.high)}</code> &nbsp;|&nbsp; Bias ${escHtml(mLbl)}: <b>${escHtml(dr.bias_4h || 'neutral')}</b> / ${escHtml(sLbl)}: <b>${escHtml(dr.bias_1h || 'neutral')}</b> &nbsp;|&nbsp; 🎯 Ngưỡng SFP cơ sở: <b>&ge; ${escHtml(minPoolSc)}đ</b>`
        : `📐 <b>${escHtml(sym)}:</b> Bấm <i>"🔄 Tự tính lại Plan 7 mã"</i> để nạp Dealing Range &amp; các mốc D1/W1/M1 chuyên biệt mới nhất.`;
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
          const updated = await apiRequest(`/api/plan/rebuild?symbol=${encodeURIComponent(sym)}`, { method: 'POST', timeoutMs: 30000 });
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

  let rptPeriod = '30d';
  let rptMode = 'all';
  let rptOrigin = 'all';
  let lastReportData = null;

  function fmtSignedPnl(val) {
    const n = Number(val) || 0;
    const cls = n > 0.005 ? 'rpt-pos' : (n < -0.005 ? 'rpt-neg' : '');
    const sign = n > 0 ? '+' : '';
    return `<span class="${cls}">${sign}${n.toFixed(2)}</span>`;
  }

  function fmtDurationMin(mins) {
    const m = Number(mins) || 0;
    if (m < 1) return '<1p';
    if (m < 60) return `${Math.round(m)}p`;
    const h = Math.floor(m / 60);
    const rem = Math.round(m % 60);
    return rem > 0 ? `${h}g ${rem}p` : `${h}g`;
  }

  function outcomeBadgeHtml(oc) {
    const u = String(oc || '').toUpperCase();
    if (u === 'TP') return '<span class="rpt-badge buy">🎯 TP</span>';
    if (u === 'TRAIL') return '<span class="rpt-badge buy">🛡️ TRAIL+</span>';
    if (u === 'SL') return '<span class="rpt-badge sell">🛑 SL</span>';
    if (u === 'BE') return '<span class="rpt-badge">⚖️ BE</span>';
    return `<span class="rpt-badge">✋ ${escHtml(u || 'MANUAL')}</span>`;
  }

  async function loadTradingReport() {
    const sym = activeSymCode();
    const rev = selectionRevision;
    document.querySelectorAll('.rpt-sym-inline').forEach(el => { el.textContent = sym; });
    const titleEl = document.getElementById('rptSymbolTitle');
    if (titleEl) titleEl.textContent = `${symbolEmoji(sym)} ${sym}`;
    try {
      const url = `/api/support/trading-report?symbol=${encodeURIComponent(sym)}&period=${encodeURIComponent(rptPeriod)}&mode=${encodeURIComponent(rptMode)}&origin=${encodeURIComponent(rptOrigin)}`;
      const data = await apiRequest(url, { cache: 'no-store' });
      if (rev !== selectionRevision) return;
      renderTradingReport(data);
    } catch (_) {}
  }

  function renderTradingReport(data) {
    if (!data) return;
    const sym = data.symbol || activeSymCode();
    const updEl = document.getElementById('rptUpdatedAt');
    if (updEl) updEl.textContent = data.generated_at_vn || '-';

    const lv = data.live_summary || {};
    const pp = data.paper_summary || {};
    const fl = data.filtered_summary || {};

    const kpiEl = document.getElementById('rptKpiGrid');
    if (kpiEl) {
      if (rptMode === 'all') {
        kpiEl.innerHTML = `
          <div class="rpt-kpi live-box">
            <div class="rpt-kpi-lbl">🔴 Live MT5 · Số lệnh</div>
            <div class="rpt-kpi-val">${Number(lv.count || 0)} <span style="font-size:13px; color:var(--muted);">(${Number(lv.wins || 0)}W / ${Number(lv.losses || 0)}L)</span></div>
            <div class="rpt-kpi-sub">Win Rate: <strong>${Number(lv.win_rate || 0).toFixed(1)}%</strong> · PF: <strong>${Number(lv.profit_factor || 0).toFixed(2)}</strong></div>
          </div>
          <div class="rpt-kpi live-box">
            <div class="rpt-kpi-lbl">🔴 Live MT5 · Net PnL (USD)</div>
            <div class="rpt-kpi-val">${fmtSignedPnl(lv.net_pnl)}</div>
            <div class="rpt-kpi-sub">MaxDD: ${Number(lv.max_dd_pnl || 0).toFixed(2)} · AvgW/L: +${Number(lv.avg_win || 0).toFixed(2)} / ${Number(lv.avg_loss || 0).toFixed(2)}</div>
          </div>
          <div class="rpt-kpi paper-box">
            <div class="rpt-kpi-lbl">🧪 Paper Đối chứng · Số lệnh</div>
            <div class="rpt-kpi-val">${Number(pp.count || 0)} <span style="font-size:13px; color:var(--muted);">(${Number(pp.wins || 0)}W / ${Number(pp.losses || 0)}L)</span></div>
            <div class="rpt-kpi-sub">Win Rate: <strong>${Number(pp.win_rate || 0).toFixed(1)}%</strong> · PF: <strong>${Number(pp.profit_factor || 0).toFixed(2)}</strong></div>
          </div>
          <div class="rpt-kpi paper-box">
            <div class="rpt-kpi-lbl">🧪 Paper Đối chứng · Net PnL (USD)</div>
            <div class="rpt-kpi-val">${fmtSignedPnl(pp.net_pnl)}</div>
            <div class="rpt-kpi-sub">MaxDD: ${Number(pp.max_dd_pnl || 0).toFixed(2)} · AvgW/L: +${Number(pp.avg_win || 0).toFixed(2)} / ${Number(pp.avg_loss || 0).toFixed(2)}</div>
          </div>
        `;
      } else {
        const tag = rptMode === 'live' ? '🔴 Live MT5' : '🧪 Paper';
        const boxCls = rptMode === 'live' ? 'live-box' : 'paper-box';
        kpiEl.innerHTML = `
          <div class="rpt-kpi ${boxCls}">
            <div class="rpt-kpi-lbl">${tag} · Tổng lệnh đã đóng</div>
            <div class="rpt-kpi-val">${Number(fl.count || 0)}</div>
            <div class="rpt-kpi-sub">${Number(fl.wins || 0)} Thắng · ${Number(fl.losses || 0)} Thua · ${Number(fl.be || 0)} Hòa</div>
          </div>
          <div class="rpt-kpi ${boxCls}">
            <div class="rpt-kpi-lbl">${tag} · Win Rate &amp; PF</div>
            <div class="rpt-kpi-val">${Number(fl.win_rate || 0).toFixed(1)}% <span style="font-size:14px; color:var(--gold-soft);">PF ${Number(fl.profit_factor || 0).toFixed(2)}</span></div>
            <div class="rpt-kpi-sub">Gross: +${Number(fl.gross_profit || 0).toFixed(2)} / -${Number(fl.gross_loss || 0).toFixed(2)}</div>
          </div>
          <div class="rpt-kpi ${boxCls}">
            <div class="rpt-kpi-lbl">${tag} · Net Realized PnL (USD)</div>
            <div class="rpt-kpi-val">${fmtSignedPnl(fl.net_pnl)}</div>
            <div class="rpt-kpi-sub">Max Drawdown: ${Number(fl.max_dd_pnl || 0).toFixed(2)} USD</div>
          </div>
          <div class="rpt-kpi ${boxCls}">
            <div class="rpt-kpi-lbl">${tag} · Trung bình Thắng / Thua (USD)</div>
            <div class="rpt-kpi-val">+${Number(fl.avg_win || 0).toFixed(2)} <span style="font-size:13px; color:var(--muted);">/ ${Number(fl.avg_loss || 0).toFixed(2)}</span></div>
            <div class="rpt-kpi-sub">Đang mở: ${(data.open_positions || []).length} vị thế</div>
          </div>
        `;
      }
    }

    const bdEl = document.getElementById('rptBreakdownBox');
    if (bdEl) {
      const oc = fl.outcomes || {};
      const buyCnt = Number(fl.buy_count || 0);
      const buyWins = Number(fl.buy_wins || 0);
      const sellCnt = Number(fl.sell_count || 0);
      const sellWins = Number(fl.sell_wins || 0);
      const buyWr = buyCnt ? ((100 * buyWins) / buyCnt).toFixed(1) : '0.0';
      const sellWr = sellCnt ? ((100 * sellWins) / sellCnt).toFixed(1) : '0.0';
      bdEl.innerHTML = `
        <div style="display:grid; grid-template-columns:1fr 1fr; gap:10px; margin-bottom:12px;">
          <div style="padding:10px 12px; border-radius:6px; background:rgba(16,185,129,0.08); border:1px solid rgba(52,211,153,0.28);">
            <div style="font-size:12px; color:#a7f3d0; font-weight:700;">📈 Chiều BUY (${buyCnt} lệnh)</div>
            <div style="margin-top:4px; font-size:13px;">Win: <strong>${buyWins}/${buyCnt}</strong> (${buyWr}%) · PnL: ${fmtSignedPnl(fl.buy_pnl)}</div>
          </div>
          <div style="padding:10px 12px; border-radius:6px; background:rgba(244,63,94,0.08); border:1px solid rgba(251,113,133,0.28);">
            <div style="font-size:12px; color:#fecdd3; font-weight:700;">📉 Chiều SELL (${sellCnt} lệnh)</div>
            <div style="margin-top:4px; font-size:13px;">Win: <strong>${sellWins}/${sellCnt}</strong> (${sellWr}%) · PnL: ${fmtSignedPnl(fl.sell_pnl)}</div>
          </div>
        </div>
        <div style="display:flex; flex-wrap:wrap; gap:8px; font-size:12.5px;">
          <span class="pill">🎯 Chạm TP: <strong>${Number(oc.TP || 0)}</strong></span>
          <span class="pill">🛡️ Trailing / Lock lời: <strong>${Number(oc.TRAIL || 0)}</strong></span>
          <span class="pill">⚖️ Hòa vốn (BE): <strong>${Number(oc.BE || 0)}</strong></span>
          <span class="pill">🛑 Chạm SL: <strong>${Number(oc.SL || 0)}</strong></span>
          <span class="pill">✋ Đóng tay: <strong>${Number(oc.MANUAL || 0)}</strong></span>
        </div>
      `;
    }

    const dayEl = document.getElementById('rptDailyBox');
    if (dayEl) {
      const days = data.by_day || [];
      if (!days.length) {
        dayEl.innerHTML = '<div class="muted" style="font-size:12.5px;">Chưa có lệnh đã đóng trong kỳ này.</div>';
      } else {
        const maxMag = Math.max(1, ...days.map(d => Math.abs((rptMode === 'paper' ? Number(d.paper_pnl || 0) : Number(d.live_pnl || 0)) || (Number(d.live_pnl || 0) + Number(d.paper_pnl || 0)))));
        dayEl.innerHTML = days.map(d => {
          const dLive = Number(d.live_pnl || 0);
          const dPaper = Number(d.paper_pnl || 0);
          const primaryPnl = rptMode === 'paper' ? dPaper : (rptMode === 'live' ? dLive : (dLive !== 0 ? dLive : dPaper));
          const pct = Math.min(100, Math.max(6, Math.round((Math.abs(primaryPnl) / maxMag) * 100)));
          const barColor = primaryPnl >= 0 ? '#34d399' : '#fb7185';
          const pnlLabel = rptMode === 'all'
            ? `L:${dLive >= 0 ? '+' : ''}${dLive.toFixed(1)} · P:${dPaper >= 0 ? '+' : ''}${dPaper.toFixed(0)}`
            : `${primaryPnl >= 0 ? '+' : ''}${primaryPnl.toFixed(2)}`;
          return `
            <div class="rpt-day-row">
              <span style="font-family:var(--font-mono); color:var(--gold-soft);">${escHtml(d.day)}</span>
              <span class="muted">${Number(d.count || 0)}L (${Number(d.wins || 0)}W/${Number(d.losses || 0)}L)</span>
              <div class="rpt-bar-track"><div class="rpt-bar-fill" style="width:${pct}%; background:${barColor};"></div></div>
              <span style="text-align:right; font-family:var(--font-mono); font-size:11.5px;">${escHtml(pnlLabel)}</span>
            </div>
          `;
        }).join('');
      }
    }

    const flowBody = document.getElementById('rptFlowBody');
    if (flowBody) {
      const flows = data.by_flow || [];
      if (!flows.length) {
        flowBody.innerHTML = '<tr><td colspan="11" class="muted" style="text-align:center;">Không có luồng nào khớp bộ lọc.</td></tr>';
      } else {
        flowBody.innerHTML = flows.map(f => {
          const oc = f.outcomes || {};
          const fCnt = Number(f.count || 0);
          const fOpen = Number(f.open_count || 0);
          const modeBadge = f.mode === 'live'
            ? '<span class="rpt-badge live">LIVE MT5</span>'
            : '<span class="rpt-badge paper">PAPER</span>';
          const legacyTag = f.flow_id === 'BOSS'
            ? ' <span class="muted" style="font-size:10.5px;">(AI)</span>'
            : (f.active_roster ? '' : ' <span class="muted" style="font-size:10.5px;">(cũ/tay)</span>');
          return `
            <tr>
              <td><strong>${escHtml(f.flow_id)}</strong>${legacyTag}</td>
              <td>${modeBadge}</td>
              <td style="font-size:12px;">${escHtml(f.strategy)} <span class="muted">(${escHtml(f.tf)})</span></td>
              <td>${fOpen > 0 ? `<span class="rpt-pos">${fOpen} mở</span>` : '<span class="muted">0</span>'}</td>
              <td><strong>${fCnt}</strong></td>
              <td>${Number(f.wins || 0)}W / ${Number(f.losses || 0)}L</td>
              <td>${fCnt ? `${Number(f.win_rate || 0).toFixed(1)}%` : '-'}</td>
              <td>${fCnt ? Number(f.profit_factor || 0).toFixed(2) : '-'}</td>
              <td style="font-family:var(--font-mono); font-size:11.5px;">${Number(oc.TP || 0)} / ${Number(oc.TRAIL || 0)} / ${Number(oc.BE || 0)} / ${Number(oc.SL || 0)}</td>
              <td>${fCnt ? Number(f.max_dd_pnl || 0).toFixed(2) : '-'}</td>
              <td style="font-family:var(--font-mono);">${fCnt ? fmtSignedPnl(f.net_pnl) : '<span class="muted">0.00</span>'}</td>
            </tr>
          `;
        }).join('');
      }
    }

    const openCard = document.getElementById('rptOpenCard');
    const openBody = document.getElementById('rptOpenBody');
    const openCnt = document.getElementById('rptOpenCount');
    const evalAllOpenBtn = document.getElementById('rptEvalAllOpenBtn');
    const evalFb = document.getElementById('rptCloseEvalFeedback');
    const opens = data.open_positions || [];
    if (openCnt) openCnt.textContent = String(opens.length);
    if (evalAllOpenBtn) {
      evalAllOpenBtn.onclick = async () => {
        evalAllOpenBtn.disabled = true;
        try {
          const body = await apiRequest('/api/positions/evaluate-close-all', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ symbol: sym }),
          });
          if (evalFb) evalFb.innerHTML = `<span style="color:#4ade80;">🤖 Đã gửi ${Number(body.total_open_matched || 0)} vị thế ${escHtml(sym)} sang agy CLI để đánh giá đóng lệnh.</span>`;
        } catch (err) {
          if (evalFb) evalFb.innerHTML = `<span style="color:#f87171;">⚠️ ${escHtml(err.message || err)}</span>`;
        } finally {
          evalAllOpenBtn.disabled = false;
        }
      };
    }
    if (openCard && openBody) {
      if (!opens.length) {
        openCard.style.display = 'none';
        openBody.innerHTML = '';
      } else {
        openCard.style.display = 'block';
        openBody.innerHTML = opens.map(o => `
          <tr>
            <td style="font-family:var(--font-mono);">${escHtml(o.opened_vn)}</td>
            <td><strong>${escHtml(o.flow_id)}</strong></td>
            <td>${o.mode === 'live' ? '<span class="rpt-badge live">LIVE</span>' : '<span class="rpt-badge paper">PAPER</span>'}</td>
            <td><span class="rpt-badge ${o.side === 'buy' ? 'buy' : 'sell'}">${escHtml(String(o.side).toUpperCase())}</span></td>
            <td>${Number(o.volume || 0).toFixed(2)}</td>
            <td style="font-family:var(--font-mono);">${fmtPrice(o.entry_price, sym)}</td>
            <td style="font-family:var(--font-mono);">${o.stop_loss ? fmtPrice(o.stop_loss, sym) : '-'}</td>
            <td style="font-family:var(--font-mono);">${o.take_profit ? fmtPrice(o.take_profit, sym) : '-'}</td>
            <td><button type="button" class="paper-button rpt-ai-eval-btn" style="padding:3px 8px;font-size:11.5px;" data-pid="${escHtml(o.position_id)}" data-fid="${escHtml(o.flow_id)}" data-mode="${escHtml(o.mode)}">🤖 AI Đánh giá đóng</button></td>
          </tr>
        `).join('');
        openBody.querySelectorAll('.rpt-ai-eval-btn').forEach(btn => {
          btn.addEventListener('click', async () => {
            btn.disabled = true;
            try {
              await apiRequest('/api/positions/evaluate-close', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                  position_id: btn.dataset.pid,
                  flow_id: btn.dataset.fid,
                  mode: btn.dataset.mode,
                }),
              });
              if (evalFb) evalFb.innerHTML = `<span style="color:#4ade80;">🤖 Đã gửi ${escHtml(btn.dataset.fid)} #${escHtml(btn.dataset.pid)} sang agy CLI để đánh giá đóng lệnh.</span>`;
            } catch (err) {
              if (evalFb) evalFb.innerHTML = `<span style="color:#f87171;">⚠️ ${escHtml(err.message || err)}</span>`;
            } finally {
              btn.disabled = false;
            }
          });
        });
      }
    }

    const trBody = document.getElementById('rptTradesBody');
    const trCnt = document.getElementById('rptTradeCount');
    const trades = data.recent_trades || [];
    if (trCnt) trCnt.textContent = String(trades.length);
    if (trBody) {
      if (!trades.length) {
        trBody.innerHTML = '<tr><td colspan="9" class="muted" style="text-align:center;">Chưa có giao dịch đã đóng cho mã này trong kỳ đã chọn.</td></tr>';
      } else {
        trBody.innerHTML = trades.map(t => {
          const rTxt = t.r_est !== null && t.r_est !== undefined
            ? ` <span class="muted" style="font-size:11px;">(${t.r_est >= 0 ? '+' : ''}${Number(t.r_est).toFixed(2)}R)</span>`
            : '';
          const closeNoteHtml = t.close_note
            ? `<div style="font-size:11.5px;margin-top:3px;color:${t.close_source === 'agy_ai' ? '#ddd6fe' : 'var(--muted)'};max-width:300px;line-height:1.35;">${t.close_source === 'agy_ai' ? `<strong>🤖 AGY${t.ai_close_score != null ? ` (${Number(t.ai_close_score).toFixed(0)}đ)` : ''}:</strong> ` : ''}${escHtml(t.close_note)}</div>`
            : '';
          return `
            <tr>
              <td style="font-family:var(--font-mono); font-size:11.5px;">${escHtml(t.opened_vn)} → ${escHtml(t.closed_vn)}</td>
              <td><strong>${escHtml(t.flow_id)}</strong></td>
              <td>${t.mode === 'live' ? '<span class="rpt-badge live">LIVE</span>' : '<span class="rpt-badge paper">PAPER</span>'}</td>
              <td><span class="rpt-badge ${t.side === 'buy' ? 'buy' : 'sell'}">${escHtml(String(t.side).toUpperCase())}</span></td>
              <td>${Number(t.volume || 0).toFixed(2)}</td>
              <td style="font-family:var(--font-mono); font-size:12px;">${fmtPrice(t.entry_price, sym)} → ${fmtPrice(t.exit_price, sym)}</td>
              <td>${outcomeBadgeHtml(t.outcome)}${closeNoteHtml}</td>
              <td class="muted">${fmtDurationMin(t.duration_min)}</td>
              <td style="font-family:var(--font-mono);">${fmtSignedPnl(t.realized_pnl)}${rTxt}</td>
            </tr>
          `;
        }).join('');
      }
    }

    lastReportData = data;
    requestAnimationFrame(() => renderReportCharts(data));
  }

  function setupReportCanvas(id) {
    const canvas = document.getElementById(id);
    if (!canvas) return null;
    const rect = canvas.getBoundingClientRect();
    const w = Math.max(260, Math.floor(rect.width || canvas.parentElement?.clientWidth || 380));
    const h = Math.max(180, Math.floor(rect.height || canvas.parentElement?.clientHeight || 240));
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    const ctx = canvas.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    return { ctx, w, h };
  }

  function drawEmptyChart(ctx, w, h, msg) {
    ctx.fillStyle = '#a8b2d8';
    ctx.font = '500 12.5px "Be Vietnam Pro", sans-serif';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.fillText(msg, w / 2, h / 2);
  }

  function drawEquityChart(data) {
    const sc = setupReportCanvas('rptChartEquity');
    if (!sc) return;
    const { ctx, w, h } = sc;
    const metaEl = document.getElementById('rptEquityMeta');

    let pts = Array.isArray(data.equity_curve) ? data.equity_curve : null;
    if (!pts) {
      const rev = [...(data.recent_trades || [])].reverse();
      let acc = 0;
      let peak = 0;
      pts = rev.map(t => {
        acc += Number(t.realized_pnl || 0);
        if (acc > peak) peak = acc;
        return { eq: acc, dd: acc - peak, time_vn: t.closed_vn || '' };
      });
    }

    if (pts.length === 0) {
      if (metaEl) metaEl.textContent = '0 lệnh';
      drawEmptyChart(ctx, w, h, 'Chưa có dữ liệu đường cong vốn.');
      return;
    }

    const eqVals = [0, ...pts.map(p => Number(p.eq || 0))];
    const minY = Math.min(...eqVals);
    const maxY = Math.max(...eqVals);
    const spanY = Math.max(1e-6, maxY - minY);
    const padL = 52;
    const padR = 14;
    const padT = 18;
    const padB = 26;
    const cw = w - padL - padR;
    const ch = h - padT - padB;
    const toX = (i) => padL + (pts.length === 1 ? cw / 2 : (i / (pts.length - 1)) * cw);
    const toY = (v) => padT + ((maxY - v) / spanY) * ch;

    ctx.strokeStyle = 'rgba(129, 140, 248, 0.16)';
    ctx.lineWidth = 1;
    for (let g = 0; g <= 4; g++) {
      const gy = padT + (g / 4) * ch;
      ctx.beginPath();
      ctx.moveTo(padL, gy);
      ctx.lineTo(w - padR, gy);
      ctx.stroke();
      const val = maxY - (g / 4) * spanY;
      ctx.fillStyle = '#a8b2d8';
      ctx.font = '500 10.5px "JetBrains Mono", monospace';
      ctx.textAlign = 'right';
      ctx.textBaseline = 'middle';
      ctx.fillText(val.toFixed(1), padL - 6, gy);
    }

    const zeroY = toY(0);
    ctx.strokeStyle = 'rgba(221, 214, 254, 0.40)';
    ctx.setLineDash([4, 4]);
    ctx.beginPath();
    ctx.moveTo(padL, zeroY);
    ctx.lineTo(w - padR, zeroY);
    ctx.stroke();
    ctx.setLineDash([]);

    const lastEq = Number(pts[pts.length - 1].eq || 0);
    const lineColor = lastEq >= 0 ? '#34d399' : '#fb7185';
    const grad = ctx.createLinearGradient(0, padT, 0, h - padB);
    grad.addColorStop(0, lastEq >= 0 ? 'rgba(52, 211, 153, 0.32)' : 'rgba(251, 113, 133, 0.28)');
    grad.addColorStop(1, 'rgba(11, 16, 38, 0.02)');

    ctx.beginPath();
    ctx.moveTo(toX(0), zeroY);
    pts.forEach((p, i) => ctx.lineTo(toX(i), toY(Number(p.eq || 0))));
    ctx.lineTo(toX(pts.length - 1), zeroY);
    ctx.closePath();
    ctx.fillStyle = grad;
    ctx.fill();

    ctx.beginPath();
    pts.forEach((p, i) => {
      const px = toX(i);
      const py = toY(Number(p.eq || 0));
      if (i === 0) ctx.moveTo(px, py);
      else ctx.lineTo(px, py);
    });
    ctx.strokeStyle = lineColor;
    ctx.lineWidth = 2.2;
    ctx.stroke();

    const lastX = toX(pts.length - 1);
    const lastY = toY(lastEq);
    ctx.beginPath();
    ctx.arc(lastX, lastY, 4, 0, Math.PI * 2);
    ctx.fillStyle = '#ffffff';
    ctx.fill();
    ctx.strokeStyle = lineColor;
    ctx.lineWidth = 2;
    ctx.stroke();

    ctx.fillStyle = '#a8b2d8';
    ctx.font = '500 10.5px "Be Vietnam Pro", sans-serif';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'top';
    ctx.fillText(pts[0].time_vn || '#1', padL, h - padB + 8);
    ctx.textAlign = 'right';
    ctx.fillText(pts[pts.length - 1].time_vn || `#${pts.length}`, w - padR, h - padB + 8);

    const minDd = Math.min(0, ...pts.map(p => Number(p.dd || 0)));
    if (metaEl) {
      metaEl.textContent = `Net: ${lastEq >= 0 ? '+' : ''}${lastEq.toFixed(2)} USD · MaxDD: ${Math.abs(minDd).toFixed(2)} USD`;
    }
  }

  function drawDailyPnlChart(data) {
    const sc = setupReportCanvas('rptChartDaily');
    if (!sc) return;
    const { ctx, w, h } = sc;
    const metaEl = document.getElementById('rptDailyMeta');
    const days = [...(data.by_day || [])].reverse();

    if (days.length === 0) {
      if (metaEl) metaEl.textContent = '0 ngày';
      drawEmptyChart(ctx, w, h, 'Chưa có dữ liệu PnL theo ngày.');
      return;
    }

    const vals = days.map(d => (rptMode === 'paper' ? Number(d.paper_pnl || 0) : (rptMode === 'live' ? Number(d.live_pnl || 0) : Number(d.live_pnl || 0) + Number(d.paper_pnl || 0))));
    const minY = Math.min(0, ...vals);
    const maxY = Math.max(0, ...vals);
    const spanY = Math.max(1e-6, maxY - minY);
    const padL = 46;
    const padR = 12;
    const padT = 20;
    const padB = 26;
    const cw = w - padL - padR;
    const ch = h - padT - padB;
    const zeroY = padT + (maxY / spanY) * ch;

    ctx.strokeStyle = 'rgba(129, 140, 248, 0.16)';
    ctx.lineWidth = 1;
    for (let g = 0; g <= 3; g++) {
      const gy = padT + (g / 3) * ch;
      ctx.beginPath();
      ctx.moveTo(padL, gy);
      ctx.lineTo(w - padR, gy);
      ctx.stroke();
      const val = maxY - (g / 3) * spanY;
      ctx.fillStyle = '#a8b2d8';
      ctx.font = '500 10px "JetBrains Mono", monospace';
      ctx.textAlign = 'right';
      ctx.textBaseline = 'middle';
      ctx.fillText(val.toFixed(1), padL - 5, gy);
    }

    ctx.strokeStyle = 'rgba(221, 214, 254, 0.45)';
    ctx.beginPath();
    ctx.moveTo(padL, zeroY);
    ctx.lineTo(w - padR, zeroY);
    ctx.stroke();

    const slotW = cw / days.length;
    const barW = Math.max(8, Math.min(28, slotW * 0.62));
    days.forEach((d, i) => {
      const v = vals[i];
      const bx = padL + i * slotW + (slotW - barW) / 2;
      const vy = padT + ((maxY - v) / spanY) * ch;
      const bh = Math.max(2, Math.abs(vy - zeroY));
      const by = v >= 0 ? vy : zeroY;

      ctx.fillStyle = v >= 0 ? '#34d399' : '#fb7185';
      ctx.beginPath();
      ctx.roundRect ? ctx.roundRect(bx, by, barW, bh, 3) : ctx.rect(bx, by, barW, bh);
      ctx.fill();

      if (days.length <= 10 || Math.abs(v) > 0.01) {
        ctx.fillStyle = v >= 0 ? '#a7f3d0' : '#fecdd3';
        ctx.font = '600 9.5px "JetBrains Mono", monospace';
        ctx.textAlign = 'center';
        ctx.textBaseline = v >= 0 ? 'bottom' : 'top';
        ctx.fillText((v >= 0 ? '+' : '') + v.toFixed(1), bx + barW / 2, v >= 0 ? by - 2 : by + bh + 2);
      }

      ctx.fillStyle = '#a8b2d8';
      ctx.font = '500 9.5px "JetBrains Mono", monospace';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'top';
      ctx.fillText(String(d.day || '').slice(5), bx + barW / 2, h - padB + 8);
    });

    const total = vals.reduce((a, b) => a + b, 0);
    if (metaEl) {
      metaEl.textContent = `${days.length} ngày · Tổng: ${total >= 0 ? '+' : ''}${total.toFixed(2)}`;
    }
  }

  function drawOutcomeDonutChart(data) {
    const sc = setupReportCanvas('rptChartOutcome');
    if (!sc) return;
    const { ctx, w, h } = sc;
    const metaEl = document.getElementById('rptOutcomeMeta');
    const fl = data.filtered_summary || {};
    const oc = fl.outcomes || {};
    const items = [
      { key: 'TP', label: 'TP (Chốt lời)', val: Number(oc.TP || 0), color: '#34d399' },
      { key: 'TRAIL', label: 'Trailing Win', val: Number(oc.TRAIL || 0), color: '#60a5fa' },
      { key: 'BE', label: 'Hòa vốn (BE)', val: Number(oc.BE || 0), color: '#fbbf24' },
      { key: 'SL', label: 'Cắt lỗ (SL)', val: Number(oc.SL || 0), color: '#fb7185' },
      { key: 'MANUAL', label: 'Đóng tay / Khác', val: Number(oc.MANUAL || 0), color: '#c084fc' },
    ].filter(x => x.val > 0);

    const total = items.reduce((s, x) => s + x.val, 0);
    if (total === 0) {
      if (metaEl) metaEl.textContent = '0 lệnh';
      drawEmptyChart(ctx, w, h, 'Chưa có lệnh đóng để phân bổ.');
      return;
    }

    const cx = Math.min(w * 0.30, 115);
    const cy = h / 2;
    const rOut = Math.min(cx - 14, h / 2 - 14, 82);
    const rIn = rOut * 0.58;
    let angle = -Math.PI / 2;

    items.forEach(item => {
      const slice = (item.val / total) * Math.PI * 2;
      ctx.beginPath();
      ctx.moveTo(cx, cy);
      ctx.arc(cx, cy, rOut, angle, angle + slice);
      ctx.closePath();
      ctx.fillStyle = item.color;
      ctx.fill();
      angle += slice;
    });

    ctx.beginPath();
    ctx.arc(cx, cy, rIn, 0, Math.PI * 2);
    ctx.fillStyle = '#0d122b';
    ctx.fill();

    ctx.fillStyle = '#f1f5ff';
    ctx.font = '700 18px "JetBrains Mono", monospace';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.fillText(String(total), cx, cy - 8);
    ctx.fillStyle = '#a8b2d8';
    ctx.font = '600 10.5px "Be Vietnam Pro", sans-serif';
    ctx.fillText(`Win ${(fl.win_rate || 0).toFixed(1)}%`, cx, cy + 12);

    const legX = cx + rOut + 24;
    const rowH = Math.min(34, (h - 24) / Math.max(1, items.length));
    const startY = cy - ((items.length - 1) * rowH) / 2;
    items.forEach((item, idx) => {
      const ry = startY + idx * rowH;
      const pct = ((item.val / total) * 100).toFixed(1);
      ctx.fillStyle = item.color;
      ctx.fillRect(legX, ry - 5, 10, 10);
      ctx.fillStyle = '#f1f5ff';
      ctx.font = '600 11.5px "Be Vietnam Pro", sans-serif';
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillText(item.label, legX + 16, ry);
      ctx.fillStyle = '#a8b2d8';
      ctx.font = '600 11px "JetBrains Mono", monospace';
      ctx.textAlign = 'right';
      ctx.fillText(`${item.val} (${pct}%)`, w - 12, ry);
    });

    if (metaEl) metaEl.textContent = `${total} lệnh · PF ${(fl.profit_factor || 0).toFixed(2)}`;
  }

  function drawFlowBarChart(data) {
    const sc = setupReportCanvas('rptChartFlow');
    if (!sc) return;
    const { ctx, w, h } = sc;
    const metaEl = document.getElementById('rptFlowMeta');
    const mergedMap = new Map();
    (data.by_flow || []).forEach(f => {
      const cnt = Number(f.count || 0);
      if (cnt <= 0) return;
      const fid = String(f.flow_id || '-');
      const cur = mergedMap.get(fid) || { flow_id: fid, count: 0, wins: 0, net_pnl: 0 };
      cur.count += cnt;
      cur.wins += Number(f.wins || 0);
      cur.net_pnl += Number(f.net_pnl || 0);
      mergedMap.set(fid, cur);
    });
    const traded = Array.from(mergedMap.values())
      .map(f => ({ ...f, win_rate: f.count > 0 ? (f.wins / f.count) * 100 : 0 }))
      .sort((a, b) => b.net_pnl - a.net_pnl)
      .slice(0, 10);

    if (traded.length === 0) {
      if (metaEl) metaEl.textContent = '0 luồng có lệnh';
      drawEmptyChart(ctx, w, h, 'Chưa có luồng nào phát sinh lệnh đóng.');
      return;
    }

    const maxAbs = Math.max(1, ...traded.map(f => Math.abs(Number(f.net_pnl || 0))));
    const padL = 74;
    const padR = 86;
    const padT = 12;
    const padB = 12;
    const cw = w - padL - padR;
    const zeroX = padL + cw / 2;
    const rowH = Math.min(30, (h - padT - padB) / traded.length);
    const barH = Math.max(10, rowH * 0.56);

    ctx.strokeStyle = 'rgba(221, 214, 254, 0.35)';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(zeroX, padT);
    ctx.lineTo(zeroX, h - padB);
    ctx.stroke();

    traded.forEach((f, i) => {
      const cy = padT + i * rowH + rowH / 2;
      const pnl = Number(f.net_pnl || 0);
      const bw = Math.max(3, (Math.abs(pnl) / maxAbs) * (cw / 2 - 6));
      const bx = pnl >= 0 ? zeroX : zeroX - bw;

      ctx.fillStyle = '#e0e7ff';
      ctx.font = '700 11px "JetBrains Mono", monospace';
      ctx.textAlign = 'right';
      ctx.textBaseline = 'middle';
      ctx.fillText(f.flow_id, padL - 8, cy);

      ctx.fillStyle = pnl >= 0 ? '#34d399' : '#fb7185';
      ctx.beginPath();
      ctx.roundRect ? ctx.roundRect(bx, cy - barH / 2, bw, barH, 3) : ctx.rect(bx, cy - barH / 2, bw, barH);
      ctx.fill();

      ctx.fillStyle = pnl >= 0 ? '#a7f3d0' : '#fecdd3';
      ctx.font = '600 10.5px "JetBrains Mono", monospace';
      ctx.textAlign = 'left';
      ctx.fillText(`${pnl >= 0 ? '+' : ''}${pnl.toFixed(1)} (${(f.win_rate || 0).toFixed(0)}%)`, w - padR + 8, cy);
    });

    if (metaEl) metaEl.textContent = `${traded.length} luồng có lệnh`;
  }

  function renderReportCharts(data) {
    if (!data) return;
    drawEquityChart(data);
    drawDailyPnlChart(data);
    drawOutcomeDonutChart(data);
    drawFlowBarChart(data);
  }

  function bindReportEvents() {
    document.querySelectorAll('#rptPeriodBar .rpt-chip').forEach(btn => {
      btn.addEventListener('click', () => {
        const p = btn.getAttribute('data-period');
        if (!p) return;
        rptPeriod = p;
        document.querySelectorAll('#rptPeriodBar .rpt-chip').forEach(b => b.classList.toggle('active', b === btn));
        loadTradingReport();
      });
    });
    document.querySelectorAll('#rptModeBar .rpt-chip').forEach(btn => {
      btn.addEventListener('click', () => {
        const m = btn.getAttribute('data-mode');
        if (!m) return;
        rptMode = m;
        document.querySelectorAll('#rptModeBar .rpt-chip').forEach(b => b.classList.toggle('active', b === btn));
        loadTradingReport();
      });
    });
    document.querySelectorAll('#rptOriginBar .rpt-chip').forEach(btn => {
      btn.addEventListener('click', () => {
        const o = btn.getAttribute('data-origin');
        if (!o) return;
        rptOrigin = o;
        document.querySelectorAll('#rptOriginBar .rpt-chip').forEach(b => b.classList.toggle('active', b === btn));
        loadTradingReport();
      });
    });
    const refreshBtn = document.getElementById('refreshReportBtn');
    if (refreshBtn) {
      refreshBtn.addEventListener('click', () => loadTradingReport());
    }
    window.addEventListener('resize', () => {
      if (activeScreen === 'report' && lastReportData) {
        renderReportCharts(lastReportData);
      }
    }, { passive: true });
  }

  async function switchScreen(screen) {
    activeScreen = (screen === 'analysis' || screen === 'report') ? screen : 'plan';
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
    } else if (activeScreen === 'report') {
      await loadTradingReport();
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
    setupToggleTextButton();
    bindPlanEvents();
    bindReportEvents();
  }

  async function initializeSupportPage() {
    updateSymbolTabsUI(activeSymbol);
    bindUiEvents();
    await Promise.all([loadHeaderStatus(), switchScreen(activeScreen)]);
  }

  let isPolling = false;

  async function pollSupportPage() {
    if (document.hidden || isPolling) return;
    isPolling = true;
    try {
      const tasks = [loadHeaderStatus()];
      if (activeScreen === 'plan') tasks.push(loadPlanManager());
      else if (activeScreen === 'analysis') tasks.push(loadSnapshot());
      else if (activeScreen === 'report') tasks.push(loadTradingReport());
      await Promise.allSettled(tasks);
    } finally {
      isPolling = false;
    }
  }

  initializeSupportPage();

  setInterval(pollSupportPage, 15000);

  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) pollSupportPage();
  });
})();
