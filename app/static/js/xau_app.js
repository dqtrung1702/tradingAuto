(() => {
  const SUPPORTED_SYMBOLS = ['XAUUSDc', 'BTCUSDc', 'GBPUSDc', 'EURUSDc', 'USDJPYc', 'USTECc', 'USOILc', 'BOSS'];
  let activeSymbol = localStorage.getItem('radar_active_symbol') || 'XAUUSDc';
  if (!SUPPORTED_SYMBOLS.includes(activeSymbol)) activeSymbol = 'XAUUSDc';
  const PRESET_MAP = {
    '30m_1h_4h': ['30min', '1h', '4h'],
    '15m_1h_4h': ['15min', '1h', '4h'],
    '15m_1h_2h': ['15min', '1h', '2h'],
    '9m_45m_3h': ['9min', '45min', '3h'],
    '5m_15m_1h': ['5min', '15min', '1h'],
    '5m_15m_4h': ['5min', '15min', '4h'],
    '5m_1h_4h': ['5min', '1h', '4h'],
    '3m_9m_1h': ['3min', '9min', '1h'],
    '3m_9m_45m': ['3min', '9min', '45min'],
    '1m_5m_15m': ['1min', '5min', '15min'],
    '9m_20m_4h': ['9min', '20min', '4h'],
    '1h_4h_1d': ['1h', '4h', '1d'],
  };
  const ALL_TFS = ['1min', '2min', '3min', '4min', '5min', '6min', '9min', '10min', '12min', '15min', '20min', '30min', '45min', '1h', '2h', '3h', '4h', '6h', '8h', '12h', '1d', '1w', '1M'];

  const ALL_FLOW_IDS = [
    'X1', 'X2', 'X3', 'X4', 'X5', 'X6', 'X7', 'X8', 'X9', 'X10', 'X11',
    'B1', 'B2', 'B3', 'B4', 'B5', 'B6', 'B7', 'B8', 'B9', 'B10', 'B11', 'B12',
    'G1', 'G2', 'G4',
    'E1', 'E2', 'E3',
    'J1',
    'T1',
    'O1', 'O2', 'O3',
  ];
  let activeFlow = localStorage.getItem('xau_active_flow') || 'X1';
  if (!ALL_FLOW_IDS.includes(activeFlow)) activeFlow = 'X1';

  function modeWord(em) {
    return ({ LIVE: 'MT5 Thật', PAPER: 'Mô phỏng', BLOCKED: 'Bị chặn', OFF: 'Tạm tắt' })[String(em || 'PAPER').toUpperCase()] || 'Mô phỏng';
  }

  function modeTag(em, reason) {
    const m = String(em || '').toUpperCase();
    if (m === 'LIVE') return '<span class="tag-live">THẬT</span>';
    if (m === 'PAPER') return '<span style="font-size:10px;font-weight:700;color:#94a3b8;">MÔ PHỎNG</span>';
    if (m === 'BLOCKED') return `<span title="${esc(reason || '')}" style="font-size:10px;font-weight:700;color:#f87171;">BỊ CHẶN</span>`;
    return '';
  }

  function poiKindLabel(kind) {
    const map = {
      smc_poi_stack: 'Strong OB / POI',
      strong_ob: 'OB mạnh',
      ob_only: 'OB mạnh',
      ob_fvg: 'OB/FVG',
      ob_and_fvg: 'OB/FVG',
      breaker_ob: 'Breaker OB',
      key_liquidity_sfp: 'Key Liquidity SFP',
      sfp_sweep: 'Quét SFP',
      ema_pullback: 'Hồi EMA21',
      range_breakout: 'Phá vùng giá',
      v_reversal_breakout: 'Đảo chiều V',
      swing_sweep_div: 'Phân kỳ RSI',
      range_mean_reversion: 'Hồi quy biên',
      liq_breakout: 'Phá thanh khoản',
      liq_flip_retest: 'Đảo cực S/R',
      ict_unicorn: 'Unicorn ICT',
      ict_2022: 'ICT 2022',
      silver_bullet: 'Silver Bullet',
      ote_confluence: 'OTE + POI',
      unicorn: 'Unicorn ICT',
    };
    const key = String(kind || '').trim().toLowerCase();
    return map[key] || kind || '-';
  }

  function sideLabel(side) {
    const s = String(side || '').trim().toUpperCase();
    if (s === 'BUY') return 'MUA';
    if (s === 'SELL') return 'BÁN';
    return s || '-';
  }

  function decisionLabel(dec) {
    const d = String(dec || '').trim().toUpperCase();
    const map = {
      ENTER_NOW: 'VÀO NGAY',
      WAIT_SETUP: 'CHỜ ĐIỂM VÀO',
      NO_SETUP: 'KHÔNG CÓ SETUP',
      CLOSE_NOW: 'ĐÓNG NGAY',
      HOLD_POSITION: 'GIỮ LỆNH',
      SKIPPED_ALREADY_CLOSED: 'ĐÃ ĐÓNG TRƯỚC',
      SKIP: 'BỎ QUA',
      NO_TRADE: 'KHÔNG VÀO',
      ERROR: 'LỖI',
    };
    return map[d] || dec || '-';
  }

  function formatCloseReasonHtml(row) {
    const rawReason = String(row?.reason || '-');
    const note = String(row?.close_note || '').trim();
    const src = String(row?.close_source || '').trim().toLowerCase();
    const code = String(row?.close_reason_code || '').trim();
    const score = row?.ai_close_score;
    if (src === 'agy_ai' || (note && code)) {
      const scorePart = score != null && Number.isFinite(Number(score)) ? ` · ${Number(score).toFixed(0)}đ` : '';
      const codePart = code ? ` [${esc(code)}]` : '';
      return `<div><span class="pill" style="padding:1px 7px;font-size:11px;border-color:rgba(167,139,250,0.65);color:#ddd6fe;">🤖 AGY${scorePart}</span>${codePart}</div>` +
        (note ? `<div style="font-size:11.5px;color:#e2e8f0;margin-top:3px;max-width:340px;line-height:1.35;">${esc(note)}</div>` : '');
    }
    if (note) {
      return `<div>${esc(rawReason)}</div><div class="muted" style="font-size:11.5px;margin-top:2px;max-width:320px;">${esc(note)}</div>`;
    }
    return esc(rawReason);
  }

  function fmtBalanceEquity(balance, equity, currency, isPaper) {
    if (!isPaper && (balance == null || equity == null)) return 'Không đọc được tài khoản MT5';
    const ccy = isPaper ? `${currency || 'USC'} (Paper)` : (currency || 'USC');
    return `${fmtNum(balance, 2)} / ${fmtNum(equity, 2)} ${esc(ccy)}`;
  }

  function priceDecimalsForSymbol(sym) {
    const u = String(sym || activeSymbol || '').toUpperCase();
    if (u.includes('XAU') || u.includes('GOLD') || u.includes('BTC') || u.includes('USTEC') || u.includes('NAS100')) return 2;
    if (u.includes('JPY') || u.includes('USOIL') || u.includes('WTI')) return 3;
    if (u.includes('EUR') || u.includes('GBP') || u.includes('AUD') || u.includes('NZD') || u.includes('CHF') || u.includes('CAD')) return 5;
    return 4;
  }

  function flowsForSymbol(sym) {
    const u = String(sym).toUpperCase();
    if (u === 'XAUUSDC') return ['X1', 'X2', 'X3', 'X4', 'X5', 'X6', 'X7', 'X8', 'X9', 'X10', 'X11'];
    if (u === 'BTCUSDC') return ['B1', 'B2', 'B3', 'B4', 'B5', 'B6', 'B7', 'B8', 'B9', 'B10', 'B11', 'B12'];
    if (u === 'USDJPYC') return ['J1'];
    if (u === 'EURUSDC') return ['E1', 'E2', 'E3'];
    if (u === 'GBPUSDC') return ['G1', 'G2', 'G4'];
    if (u === 'USTECC') return ['T1'];
    if (u === 'USOILC') return ['O1', 'O2', 'O3'];
    return ['X1'];
  }

  const BOSS_JOURNAL_DEFAULT_LIMIT = 5;

  const state = {
    paperStatus: null,
    symbols: [],
    expFlows: [],
    mapPlan: null,
    bossStatus: null,
    bossFetchedAtMs: 0,
    bossReviewsInitialized: false,
    seenBossReviewKeys: new Set(),
    bossCloseReviewsInitialized: false,
    seenBossCloseReviewKeys: new Set(),
    bossCloseReviewsCollapsed: localStorage.getItem('boss_close_reviews_collapsed') === 'true',
    bossCloseReviewsExpanded: localStorage.getItem('boss_close_reviews_expanded') === 'true',
    bossReviewsCollapsed: localStorage.getItem('boss_reviews_collapsed') === 'true',
    bossReviewsExpanded: localStorage.getItem('boss_reviews_expanded') === 'true',
    lastConfigRenderedFlow: null,
    feedback: { text: '', err: false, showBossJump: false },
  };

  async function apiJson(url, options = {}) {
    const { timeoutMs = 10000, ...fetchOptions } = options;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const res = await fetch(url, { ...fetchOptions, signal: ctrl.signal });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.detail || `HTTP ${res.status}`);
      }
      return data;
    } catch (err) {
      if (err && err.name === 'AbortError') {
        throw new Error(`Yêu cầu quá thời gian chờ (${Math.round(timeoutMs / 1000)}s).`);
      }
      throw err;
    } finally {
      clearTimeout(timer);
    }
  }

  function esc(val) {
    return String(val ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function fmtNum(v, dec = 2) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return '-';
    return Number(v).toFixed(dec);
  }

  function pnlClass(v) {
    const n = Number(v);
    if (!Number.isFinite(n) || n === 0) return 'muted';
    return n > 0 ? 'pos' : 'neg';
  }

  function isActiveSym(sym) {
    return String(sym || '').trim().toUpperCase() === activeSymbol.toUpperCase();
  }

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

  function fmtTimeVn(val) {
    const p = getVnDateParts(val);
    if (!p) return '-';
    return `${p.day}/${p.month} ${p.hour}:${p.minute}`;
  }

  function fmtDateTimeVn(val, includeSeconds = true) {
    const p = getVnDateParts(val);
    if (!p) return '-';
    return includeSeconds
      ? `${p.day}/${p.month}/${p.year} ${p.hour}:${p.minute}:${p.second}`
      : `${p.day}/${p.month}/${p.year} ${p.hour}:${p.minute}`;
  }

  function utcHourToVn(hr) {
    const n = Number(hr);
    if (!Number.isFinite(n)) return '';
    return ((Math.trunc(n) + 7) % 24 + 24) % 24;
  }

  function vnHourToUtc(hr) {
    if (hr == null || hr === '') return null;
    const n = Number(hr);
    if (!Number.isFinite(n)) return null;
    return ((Math.trunc(n) - 7) % 24 + 24) % 24;
  }

  function fmtUtcHourRangeToVn(rangeStr) {
    const raw = String(rangeStr || '').trim();
    if (!raw) return '-';
    return raw.replace(/(\d{1,2}):(\d{2})\s*[-–]\s*(\d{1,2}):(\d{2})\s*UTC/gi, (_, sh, sm, eh, em) => {
      const sVn = String(utcHourToVn(sh)).padStart(2, '0');
      const eVn = String(utcHourToVn(eh)).padStart(2, '0');
      return `${sVn}:${sm}–${eVn}:${em} VN (UTC+7)`;
    });
  }

  function fmtSessionWindowLabelVn(label) {
    const raw = String(label || '').trim();
    if (!raw) return '';
    const cleaned = raw
      .replace(/\(\d{1,2}:\d{2}\s*[-–]\s*\d{1,2}:\d{2}\s*UTC\)\s*\((\d{1,2}:\d{2}\s*[-–]\s*\d{1,2}:\d{2}\s*VN)\)/gi, '($1, UTC+7)')
      .replace(/^\d{1,2}:\d{2}\s*[-–]\s*\d{1,2}:\d{2}\s*UTC\s*\((\d{1,2}:\d{2}\s*[-–]\s*\d{1,2}:\d{2}\s*VN)\)$/gi, '$1 (UTC+7)');
    return fmtUtcHourRangeToVn(cleaned).replace(/\s*\(UTC\+7\)\)/g, ', UTC+7)');
  }

  function optNumField(elId) {
    const el = document.getElementById(elId);
    const raw = el ? String(el.value || '').trim() : '';
    if (raw === '') return { val: null, clear: true };
    return { val: Number(raw), clear: false };
  }

  function optTriBoolField(elId) {
    const el = document.getElementById(elId);
    const raw = el ? String(el.value || 'default') : 'default';
    if (raw === 'default') return { val: null, clear: true };
    return { val: raw === 'true', clear: false };
  }

  function triBoolOptionsHtml(rawVal, defaultLbl, trueLbl, falseLbl) {
    const cur = rawVal === true ? 'true' : (rawVal === false ? 'false' : 'default');
    return `<option value="default" ${cur === 'default' ? 'selected' : ''}>${esc(defaultLbl)}</option>` +
      `<option value="true" ${cur === 'true' ? 'selected' : ''}>${esc(trueLbl)}</option>` +
      `<option value="false" ${cur === 'false' ? 'selected' : ''}>${esc(falseLbl)}</option>`;
  }

  function openBossReviewsTab() {
    activeSymbol = 'BOSS';
    localStorage.setItem('radar_active_symbol', 'BOSS');
    if (state.bossReviewsCollapsed) {
      state.bossReviewsCollapsed = false;
      localStorage.setItem('boss_reviews_collapsed', 'false');
    }
    state.lastConfigRenderedFlow = null;
    renderActiveStage(true);
    fetchAll(false);
    const revEl = document.getElementById('bossReviewsBody');
    if (revEl && typeof revEl.scrollIntoView === 'function') {
      revEl.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    }
  }

  function setFeedback(text, isErr = false, showBossJump = false) {
    state.feedback = { text, err: isErr, showBossJump: Boolean(showBossJump) };
    const el = document.getElementById('stageFeedback');
    if (!el) return;
    el.className = isErr ? 'msg-err' : 'msg-ok';
    if (!text) {
      el.textContent = '';
      return;
    }
    if (showBossJump) {
      el.innerHTML = `${esc(text)} <button type="button" class="btn boss" id="fbJumpBossBtn" style="padding:3px 9px;font-size:11.5px;margin-left:8px;">👑 Xem tiến trình trên Boss →</button>`;
      const jumpBtn = document.getElementById('fbJumpBossBtn');
      if (jumpBtn) jumpBtn.addEventListener('click', openBossReviewsTab);
    } else {
      el.textContent = text;
    }
  }

  function fmtBiasVal(b) {
    const v = String(b || '').toUpperCase();
    if (v === 'BUY') return '<span style="color:var(--green);font-weight:700;">BUY</span>';
    if (v === 'SELL') return '<span style="color:var(--red);font-weight:700;">SELL</span>';
    return '<span style="color:var(--muted);">-</span>';
  }

  function setStageBiasPill(trigTf, trigB, setupTf, setupB, macroTf, macroB) {
    const el = document.getElementById('stageBiasPill');
    if (!el) return;
    el.innerHTML =
      `Xu hướng 3 khung: ` +
      `${esc(trigTf || 'Kích hoạt')} ${fmtBiasVal(trigB)} · ` +
      `${esc(setupTf || 'Cấu trúc')} ${fmtBiasVal(setupB)} · ` +
      `${esc(macroTf || 'Vĩ mô')} ${fmtBiasVal(macroB)}`;
  }

  function fmtBiasText(trigTf, trigB, setupTf, setupB, macroTf, macroB) {
    const u = (b) => String(b || '-').toUpperCase();
    return `${trigTf || 'Trig'}: ${u(trigB)} | ${setupTf || 'Setup'}: ${u(setupB)} | ${macroTf || 'Macro'}: ${u(macroB)}`;
  }

  function tfOptionsHtml(selected) {
    return ALL_TFS.map(tf => `<option value="${tf}" ${tf === selected ? 'selected' : ''}>${tf}</option>`).join('');
  }

  function presetOptionsHtml(selected) {
    const labels = {
      '30m_1h_4h': '30m / 1h / 4h (Swing Sniper)',
      '9m_45m_3h': '9m / 45m / 3h (Intraday)',
      '15m_1h_4h': '15m / 1h / 4h (Swing)',
      '15m_1h_2h': '15m / 1h / 2h (GBP Breakout)',
      '1h_4h_1d': '1h / 4h / 1d (Macro Swing)',
      '5m_15m_1h': '5m / 15m / 1h (Smart Scalp)',
      '5m_15m_4h': '5m / 15m / 4h (Standard)',
      '5m_1h_4h': '5m / 1h / 4h (BTC Fast Retest)',
      '3m_9m_1h': '3m / 9m / 1h (Medium Scalp)',
      '3m_9m_45m': '3m / 9m / 45m (XAU Fast SFP)',
      '1m_5m_15m': '1m / 5m / 15m (Fast Scalp)',
      '9m_20m_4h': '9m / 20m / 4h (Swing Scalp)',
      custom: 'Tùy chỉnh (Custom)',
    };
    const cur = Object.prototype.hasOwnProperty.call(labels, selected) ? selected : 'custom';
    return Object.entries(labels)
      .map(([k, lbl]) => `<option value="${k}" ${k === cur ? 'selected' : ''}>${lbl}</option>`)
      .join('');
  }

  function renderHeader() {
    const ps = state.paperStatus || {};
    const curSym = (state.symbols || []).find(s => isActiveSym(s.symbol));
    const bid = isActiveSym(ps.selected_symbol) ? ps.bid : curSym?.bid;
    const ask = isActiveSym(ps.selected_symbol) ? ps.ask : curSym?.ask;
    const isBossActive = activeSymbol === 'BOSS';
    const brandTitle = document.getElementById('brandTitle');
    if (brandTitle) brandTitle.textContent = isBossActive ? 'RadarTrading · Luồng Boss' : `RadarTrading · ${activeSymbol}`;
    const brandTag = document.getElementById('brandTag');
    if (brandTag) brandTag.textContent = isBossActive ? 'AI Đánh giá Độc lập' : `${flowsForSymbol(activeSymbol).length} Luồng Độc Lập`;
    document.querySelectorAll('.active-sym-lbl').forEach(el => { el.textContent = activeSymbol; });
    document.querySelectorAll('.sym-tab').forEach(btn => {
      const sym = btn.dataset.symbol || '';
      btn.classList.toggle('active', sym === activeSymbol);
      if (sym === 'BOSS') return;
      const countSpan = btn.querySelector('.muted');
      if (countSpan && sym) {
        const fls = [...flowsForSymbol(sym)];
        fls.sort((a, b) => (parseInt(a.replace(/\D+/g, ''), 10) || 0) - (parseInt(b.replace(/\D+/g, ''), 10) || 0));
        const nums = fls.map(x => parseInt(x.replace(/\D+/g, ''), 10)).filter(n => !Number.isNaN(n));
        const isContiguous = nums.length > 1 && nums.every((n, i) => i === 0 || n === nums[i - 1] + 1);
        const rangeStr = fls.length === 1 ? fls[0] : (isContiguous ? `${fls[0]}–${fls[fls.length - 1]}` : fls.join(', '));
        countSpan.textContent = `(${fls.length} luồng ${rangeStr})`;
      }
    });
    const priceEl = document.getElementById('hdrPrice');
    if (priceEl) {
      if (isBossActive) {
        priceEl.textContent = 'Boss AI: 7 mã';
      } else {
        priceEl.textContent = bid != null && ask != null ? `${activeSymbol}: ${bid} / ${ask}` : `${activeSymbol}: -`;
      }
    }
    const mt5El = document.getElementById('hdrMt5');
    if (mt5El) {
      const age = ps.quote_age_seconds != null ? ` (${Number(ps.quote_age_seconds).toFixed(1)}s)` : '';
      mt5El.textContent = ps.connected ? `MT5: Kết nối${age}` : 'MT5: Mất kết nối';
    }
    const liveEl = document.getElementById('hdrLiveAcct');
    if (liveEl) {
      const mt5LiveOk = Boolean(ps.live_ready) && ps.account_equity != null;
      const login = ps.account_login ? `#${ps.account_login} ` : '';
      const eq = ps.account_equity != null ? `${fmtNum(ps.account_equity, 2)} ${ps.account_currency || 'USC'}` : '-';
      liveEl.textContent = mt5LiveOk
        ? `MT5 Thật ${login}: ${eq}`
        : '⚠️ MT5 Thật chưa sẵn sàng — các luồng Mô phỏng vẫn chạy độc lập';
      liveEl.style.color = mt5LiveOk ? '' : '#fbbf24';
    }
    const orEl = document.getElementById('hdrOpenRisk');
    if (orEl) {
      const orisk = ps.open_risk || null;
      if (orisk) {
        const atRiskCnt = Number(orisk.at_risk_positions_count || 0);
        const beCnt = Number(orisk.protected_be_or_profit_count || 0);
        const noSlCnt = Number(orisk.unprotected_no_sl_count || 0);
        const pctVal = orisk.at_risk_pct_equity != null ? `${fmtNum(orisk.at_risk_pct_equity, 2)}% vốn` : `${fmtNum(orisk.at_risk_account ?? orisk.at_risk_usd ?? 0, 2)} ${orisk.account_currency || 'USD'}`;
        const extras = [];
        if (beCnt > 0) extras.push(`${beCnt} BE`);
        if (noSlCnt > 0) extras.push(`⚠️ ${noSlCnt} KHÔNG SL`);
        const suffix = extras.length ? `, ${extras.join(', ')}` : '';
        orEl.textContent = `Rủi ro mở: ${pctVal} (${atRiskCnt} lệnh${suffix})`;
        const isHighRisk = noSlCnt > 0 || Number(orisk.at_risk_pct_equity || 0) >= 8.0;
        orEl.style.color = isHighRisk ? '#fda4af' : '';
        orEl.style.borderColor = isHighRisk ? 'rgba(224,79,101,0.65)' : '';
        orEl.style.background = isHighRisk ? 'rgba(139,26,50,0.34)' : '';
      } else {
        orEl.textContent = 'Rủi ro mở: -';
        orEl.style.color = '';
        orEl.style.borderColor = '';
        orEl.style.background = '';
      }
    }
    const activeFlowsEl = document.getElementById('hdrActiveFlows');
    if (activeFlowsEl) {
      if (isBossActive) {
        let onCnt = 0;
        let liveCnt = 0;
        for (const f of state.expFlows || []) {
          if (f.enabled) {
            onCnt += 1;
            if (f.effective_mode === 'LIVE') liveCnt += 1;
          }
        }
        const totalCnt = (state.expFlows || []).length || ALL_FLOW_IDS.length;
        activeFlowsEl.textContent = `Toàn danh mục: ${onCnt}/${totalCnt} luồng (${liveCnt} THẬT)`;
      } else {
        const allowed = flowsForSymbol(activeSymbol);
        let onCnt = 0;
        let liveCnt = 0;
        for (const f of state.expFlows || []) {
          if (allowed.includes(f.flow_id) && f.enabled) {
            onCnt += 1;
            if (f.effective_mode === 'LIVE') liveCnt += 1;
          }
        }
        activeFlowsEl.textContent = `${activeSymbol}: ${onCnt}/${allowed.length} luồng đang chạy (${liveCnt} THẬT)`;
      }
    }
  }

  function renderInfoGroups(groups) {
    const html = groups.map(g => `
      <div class="info-box">
        <div class="info-box-title">${esc(g.title)}</div>
        <div class="kv-list">
          ${g.rows.map(([k, v]) => `
            <div class="kv-row">
              <span class="kv-key">${esc(k)}</span>
              <span class="kv-val">${esc(v)}</span>
            </div>
          `).join('')}
        </div>
      </div>
    `).join('');
    document.getElementById('stageDetailsArea').innerHTML = `<div class="info-groups">${html}</div>`;
  }

  function renderLiveSwitchHtml(id, isOn, labelOn = 'MT5 THẬT: BẬT', labelOff = 'MT5 THẬT: TẮT (Mô phỏng)') {
    return `
      <label class="live-switch ${isOn ? 'is-live' : ''}" for="${esc(id)}" title="Bật để gửi lệnh thật lên MT5 cho luồng này">
        <input type="checkbox" id="${esc(id)}" ${isOn ? 'checked' : ''} />
        <span class="live-track"><span class="live-thumb"></span></span>
        <span>${isOn ? '🔴 ' + esc(labelOn) : '🧪 ' + esc(labelOff)}</span>
      </label>
    `;
  }

  function updateStageActions(sig, force, html, bindFn) {
    const el = document.getElementById('stageActions');
    if (!el) return;
    if (!force && el.dataset.sig === sig) return;
    el.dataset.sig = sig;
    el.innerHTML = html;
    bindFn();
  }

  function getBossDeltaSec() {
    if (!state.bossFetchedAtMs) return 0;
    return Math.max(0, Math.floor((Date.now() - state.bossFetchedAtMs) / 1000));
  }

  function getActiveBossJobs(bs) {
    if (!bs) return [];
    if (Array.isArray(bs.active_jobs) && bs.active_jobs.length > 0) return bs.active_jobs.filter(Boolean);
    return bs.active_job ? [bs.active_job] : [];
  }

  function getInflightBossJobForFlow(flowId) {
    const bs = state.bossStatus;
    if (!bs || !flowId) return null;
    const target = String(flowId).trim().toUpperCase();
    const delta = getBossDeltaSec();
    const actList = getActiveBossJobs(bs);
    for (const act of actList) {
      if (act && act.job_kind !== 'close_review' && String(act.origin_flow_id || '').toUpperCase() === target) {
        return {
          ...act,
          state: 'running',
          live_seconds: Math.max(0, Number(act.elapsed_seconds || 0) + delta),
        };
      }
    }
    const pending = Array.isArray(bs.pending_jobs) ? bs.pending_jobs : [];
    for (const p of pending) {
      if (p && p.job_kind !== 'close_review' && String(p.origin_flow_id || '').toUpperCase() === target) {
        return {
          ...p,
          state: 'queued',
          live_seconds: Math.max(0, Number(p.wait_seconds || 0) + delta),
        };
      }
    }
    return null;
  }

  function getInflightCloseJobForPosition(flowId, positionId) {
    const bs = state.bossStatus;
    if (!bs || !positionId) return null;
    const pid = String(positionId).trim();
    const fid = flowId ? String(flowId).trim().toUpperCase() : '';
    const delta = getBossDeltaSec();
    const actList = getActiveBossJobs(bs);
    for (const act of actList) {
      if (
        act &&
        act.job_kind === 'close_review' &&
        String(act.position_id || '') === pid &&
        (!fid || String(act.origin_flow_id || '').toUpperCase() === fid)
      ) {
        return {
          ...act,
          state: 'running',
          live_seconds: Math.max(0, Number(act.elapsed_seconds || 0) + delta),
        };
      }
    }
    const pending = Array.isArray(bs.pending_jobs) ? bs.pending_jobs : [];
    for (const p of pending) {
      if (
        p &&
        p.job_kind === 'close_review' &&
        String(p.position_id || '') === pid &&
        (!fid || String(p.origin_flow_id || '').toUpperCase() === fid)
      ) {
        return {
          ...p,
          state: 'queued',
          live_seconds: Math.max(0, Number(p.wait_seconds || 0) + delta),
        };
      }
    }
    return null;
  }

  async function triggerPositionCloseEvaluation(flowId, positionId, modeHint = null, btnEl = null) {
    const existing = getInflightCloseJobForPosition(flowId, positionId);
    if (existing) {
      const msg = existing.state === 'running'
        ? `⏳ AI đang đánh giá đóng lệnh ${flowId} #${positionId} (${existing.live_seconds}s)...`
        : `🕒 Lệnh ${flowId} #${positionId} đã nằm ở vị trí #${existing.position} trong hàng đợi AI (${existing.live_seconds}s).`;
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#fde68a;">${esc(msg)}</span>`;
      } else {
        setFeedback(msg, false, true);
      }
      return;
    }
    if (btnEl) {
      btnEl.disabled = true;
      btnEl.textContent = '⏳ Đang gửi agy...';
    }
    try {
      const url = String(flowId || '').toUpperCase() === 'BOSS'
        ? `/api/boss/positions/${encodeURIComponent(positionId)}/evaluate-close`
        : `/api/flows/${encodeURIComponent(flowId)}/positions/${encodeURIComponent(positionId)}/evaluate-close`;
      const res = await apiJson(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(modeHint ? { mode: modeHint } : {}),
      });
      const msg = res.status === 'already_inflight'
        ? `⏳ Lệnh ${flowId} #${positionId} đang được agy đánh giá đóng lệnh.`
        : `🤖 Đã gửi lệnh ${flowId} #${positionId} (${res.symbol || activeSymbol}) sang agy CLI để đánh giá đóng lệnh.`;
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#4ade80;">${esc(msg)}</span>`;
      } else {
        setFeedback(msg, false, true);
      }
      await fetchBossStatusOnly();
      await fetchAll(false);
    } catch (err) {
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#f87171;">⚠️ ${esc(err.message || err)}</span>`;
      } else {
        setFeedback(err.message, true);
      }
    } finally {
      if (btnEl) btnEl.disabled = false;
    }
  }

  async function triggerBatchCloseEvaluation(filterPayload = {}, btnEl = null) {
    if (btnEl) {
      btnEl.disabled = true;
      btnEl.textContent = '⏳ Đang xếp hàng agy...';
    }
    try {
      const res = await apiJson('/api/positions/evaluate-close-all', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(filterPayload || {}),
      });
      const total = Number(res.total_open_matched || 0);
      const msg = total > 0
        ? `🤖 Đã gửi ${total} vị thế đang mở sang agy CLI để AI đánh giá giữ/đóng lệnh.`
        : 'ℹ️ Hiện không có vị thế đang mở nào khớp điều kiện để đánh giá.';
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#4ade80;">${esc(msg)}</span>`;
      } else {
        setFeedback(msg, false, total > 0);
      }
      await fetchBossStatusOnly();
      await fetchAll(false);
    } catch (err) {
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#f87171;">⚠️ ${esc(err.message || err)}</span>`;
      } else {
        setFeedback(err.message, true);
      }
    } finally {
      if (btnEl) btnEl.disabled = false;
    }
  }

  async function executeConfirmedAiClose(reviewId, btnEl = null) {
    if (!reviewId) return;
    if (btnEl) {
      btnEl.disabled = true;
      btnEl.textContent = '⏳ Đang đóng...';
    }
    try {
      const res = await apiJson(`/api/boss/close-reviews/${encodeURIComponent(reviewId)}/execute`, {
        method: 'POST',
      });
      const ex = res.execution || {};
      const fb = document.getElementById('bossFeedback');
      const msg = `✅ Đã đóng ${ex.flow_id || ''} #${ex.position_id || ''} theo đề xuất AI & ghi nhận lý do vào sổ nhật ký.`;
      if (activeSymbol === 'BOSS' && fb) {
        fb.innerHTML = `<span style="color:#4ade80;">${esc(msg)}</span>`;
      } else {
        setFeedback(msg);
      }
      await fetchAll(true);
    } catch (err) {
      const fb = document.getElementById('bossFeedback');
      if (activeSymbol === 'BOSS' && fb) {
        fb.innerHTML = `<span style="color:#f87171;">⚠️ ${esc(err.message || err)}</span>`;
      } else {
        setFeedback(err.message, true);
      }
    } finally {
      if (btnEl) btnEl.disabled = false;
    }
  }

  async function cancelBossQueuedJob(jobId, flowLabel = '') {
    if (!jobId) return;
    try {
      await apiJson(`/api/boss/queue/${encodeURIComponent(jobId)}/cancel`, { method: 'POST' });
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#4ade80;">✅ Đã hủy mục chờ ${esc(flowLabel || jobId)} khỏi hàng đợi Boss.</span>`;
      } else {
        setFeedback(`✅ Đã hủy yêu cầu chấm Boss đang chờ của ${flowLabel || jobId}.`);
      }
      await fetchBossStatusOnly();
    } catch (err) {
      if (activeSymbol === 'BOSS') {
        const fb = document.getElementById('bossFeedback');
        if (fb) fb.innerHTML = `<span style="color:#f87171;">⚠️ ${esc(err.message || err)}</span>`;
      } else {
        setFeedback(err.message, true);
      }
      await fetchBossStatusOnly();
    }
  }

  function syncFlowBossActionButtons(flowId, btnId) {
    const btn = document.getElementById(btnId);
    if (!btn || btn.dataset.submitting === '1') return;
    const wrapId = `${btnId}-aux`;
    let auxWrap = document.getElementById(wrapId);
    const job = getInflightBossJobForFlow(flowId);
    if (!job) {
      btn.className = 'btn boss';
      btn.textContent = '👑 Kích hoạt Boss';
      btn.dataset.inflightState = '';
      if (auxWrap) auxWrap.remove();
      return;
    }
    if (!auxWrap && btn.parentElement) {
      auxWrap = document.createElement('span');
      auxWrap.id = wrapId;
      auxWrap.style.display = 'inline-flex';
      auxWrap.style.gap = '6px';
      auxWrap.style.alignItems = 'center';
      btn.insertAdjacentElement('afterend', auxWrap);
    }
    if (job.state === 'running') {
      btn.className = 'btn boss is-running';
      btn.dataset.inflightState = 'running';
      btn.textContent = `⏳ Boss đang chấm ${flowId} (${job.live_seconds}s)...`;
      if (auxWrap && auxWrap.dataset.renderedFor !== `run:${job.job_id}`) {
        auxWrap.dataset.renderedFor = `run:${job.job_id}`;
        auxWrap.innerHTML = `<button type="button" class="btn" data-role="jump-boss">👁️ Xem Boss</button>`;
        const jBtn = auxWrap.querySelector('[data-role="jump-boss"]');
        if (jBtn) jBtn.addEventListener('click', openBossReviewsTab);
      }
    } else {
      btn.className = 'btn boss is-queued';
      btn.dataset.inflightState = 'queued';
      btn.textContent = `🕒 ${flowId} chờ Boss (#${job.position} • ${job.live_seconds}s)`;
      if (auxWrap && auxWrap.dataset.renderedFor !== `q:${job.job_id}:${job.position}`) {
        auxWrap.dataset.renderedFor = `q:${job.job_id}:${job.position}`;
        auxWrap.innerHTML =
          `<button type="button" class="btn danger" data-role="cancel-boss">✖ Hủy chờ</button>` +
          `<button type="button" class="btn" data-role="jump-boss">👁️ Xem Boss</button>`;
        const cBtn = auxWrap.querySelector('[data-role="cancel-boss"]');
        if (cBtn) cBtn.addEventListener('click', () => cancelBossQueuedJob(job.job_id, job.flow_id || flowId));
        const jBtn = auxWrap.querySelector('[data-role="jump-boss"]');
        if (jBtn) jBtn.addEventListener('click', openBossReviewsTab);
      }
    }
  }

  async function triggerBossManually(flowId, btnEl) {
    const existing = getInflightBossJobForFlow(flowId);
    if (existing && String(existing.trigger_source || 'auto') === 'manual') {
      if (existing.state === 'running') {
        setFeedback(
          `⏳ Luồng ${flowId} đang được AI Boss phân tích trực tiếp (đã chạy ${existing.live_seconds}s) — không cần bấm lại.`,
          false,
          true
        );
      } else {
        setFeedback(
          `🕒 Luồng ${flowId} đã nằm ở vị trí #${existing.position} trong hàng đợi Boss (đã chờ ${existing.live_seconds}s, sẽ tự lấy giá mới nhất khi tới lượt).`,
          false,
          true
        );
      }
      return;
    }
    if (btnEl) {
      btnEl.disabled = true;
      btnEl.dataset.submitting = '1';
      btnEl.textContent = '⏳ Đang gửi Boss...';
    }
    try {
      const res = await apiJson(`/api/flows/${encodeURIComponent(flowId)}/trigger-boss`, {
        method: 'POST',
      });
      const tfs = res.timeframes || {};
      const tfLabel = [tfs.ltf, tfs.mtf, tfs.htf].filter(Boolean).join('/');
      if (res.status === 'already_inflight') {
        const j = res.job || {};
        const msg = res.inflight_state === 'running'
          ? `⏳ ${res.flow_id || flowId} đang được Boss AI chấm điểm (${j.elapsed_seconds || 0}s) — đã chống xếp trùng để tiết kiệm thời gian & token.`
          : `🕒 ${res.flow_id || flowId} đã nằm sẵn ở vị trí #${j.position || 1} trong hàng đợi Boss (${j.wait_seconds || 0}s).`;
        setFeedback(msg, false, true);
      } else {
        const j = res.job || {};
        const stateNote = j.state === 'running' || !j.position
          ? 'AI đang bắt đầu phân tích ngay (~1.5–2.5 phút)'
          : `xếp vị trí #${j.position} trong hàng đợi (tự lấy giá mới nhất khi tới lượt)`;
        setFeedback(
          `👑 Đã gửi ${res.flow_id || flowId} (${res.symbol || activeSymbol}${tfLabel ? ' · ' + tfLabel : ''}) sang Boss — ${stateNote}.`,
          false,
          true
        );
      }
      await fetchBossStatusOnly();
    } catch (err) {
      setFeedback(err.message, true);
    } finally {
      if (btnEl) {
        btnEl.disabled = false;
        btnEl.dataset.submitting = '0';
      }
      if (btnEl && btnEl.id) {
        syncFlowBossActionButtons(flowId, btnEl.id);
      }
    }
  }

  function renderTabBadges() {
    const allowedFlows = flowsForSymbol(activeSymbol);
    if (!allowedFlows.includes(activeFlow)) {
      activeFlow = allowedFlows[0] || 'X1';
      localStorage.setItem('xau_active_flow', activeFlow);
    }

    const expMap = new Map((state.expFlows || []).map(f => [f.flow_id, f]));
    const allFlowIds = new Set([...ALL_FLOW_IDS, ...expMap.keys()]);
    for (const fid of allFlowIds) {
      const f = expMap.get(fid);
      const sub = document.getElementById(`sub-${fid}`);
      const dot = document.getElementById(`dot-${fid}`);
      if (f) {
        const isLiveOn = f.effective_mode === 'LIVE';
        if (sub) sub.innerHTML = `<span>${esc(f.trigger_tf)}/${esc(f.setup_tf)}/${esc(f.macro_tf)}</span><span>•</span><span>${f.open_count > 0 ? f.open_count + ' mở' : esc(poiKindLabel(f.poi_kind))}</span>${modeTag(f.effective_mode, f.effective_reason)}`;
        if (dot) dot.className = `flow-dot ${isLiveOn ? 'live' : (f.enabled ? 'on' : '')}`;
      } else {
        if (sub) sub.textContent = 'Chưa nạp RAM • Cần reload server';
        if (dot) dot.className = 'flow-dot';
      }
    }

    document.querySelectorAll('.flow-tab').forEach(btn => {
      const fid = btn.dataset.flow;
      btn.style.display = allowedFlows.includes(fid) ? 'flex' : 'none';
      btn.classList.toggle('active', fid === activeFlow);
    });
  }

  function renderTables(openRows, historyRows, closeHandler, flowIdForCloseEval = null) {
    const effFlowId = flowIdForCloseEval || activeFlow;
    document.getElementById('openCountBadge').textContent = String(openRows.length);
    document.getElementById('historyCountBadge').textContent = String(historyRows.length);

    const evalAllBtn = document.getElementById('evalAllFlowOpenBtn');
    if (evalAllBtn) {
      evalAllBtn.style.display = openRows.length > 0 ? '' : 'none';
      evalAllBtn.textContent = `🤖 AI Đánh giá đóng tất cả (${openRows.length})`;
      evalAllBtn.onclick = () => triggerBatchCloseEvaluation({ flow_id: effFlowId }, evalAllBtn);
    }

    const openBody = document.getElementById('stageOpenBody');
    if (!openRows.length) {
      openBody.innerHTML = `<tr><td colspan="8" class="muted">Chưa có vị thế ${esc(activeSymbol)} nào đang mở trên luồng này.</td></tr>`;
    } else {
      openBody.innerHTML = openRows.map(p => {
        const cJob = getInflightCloseJobForPosition(effFlowId, p.position_id);
        let aiBtnHtml = `<button type="button" class="btn boss ai-eval-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}">🤖 AI Đánh giá đóng</button>`;
        if (cJob) {
          aiBtnHtml = cJob.state === 'running'
            ? `<button type="button" class="btn boss is-running ai-eval-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}">⏳ AI chấm (<span class="boss-live-timer" data-base-sec="${Number(cJob.elapsed_seconds || 0)}">${cJob.live_seconds}</span>s)</button>`
            : `<button type="button" class="btn boss is-queued ai-eval-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}">🕒 Chờ AI (#${cJob.position})</button>`;
        }
        return `
        <tr>
          <td>${esc(p.position_id)}</td>
          <td><strong>${esc(sideLabel(p.side))}</strong></td>
          <td>${esc(p.volume)}</td>
          <td>${esc(p.entry_price)}</td>
          <td>${esc(p.stop_loss)}</td>
          <td>${esc(p.take_profit)}</td>
          <td class="${pnlClass(p.unrealized_pnl)}">${p.unrealized_pnl != null ? fmtNum(p.unrealized_pnl, 2) : '-'}</td>
          <td>
            <div style="display:flex;gap:6px;flex-wrap:wrap;align-items:center;">
              ${aiBtnHtml}
              <button type="button" class="btn danger close-pos-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}">Đóng lệnh</button>
            </div>
          </td>
        </tr>
      `;
      }).join('');
      openBody.querySelectorAll('.ai-eval-close-btn').forEach(btn => {
        btn.addEventListener('click', () => triggerPositionCloseEvaluation(effFlowId, btn.dataset.pid, null, btn));
      });
      openBody.querySelectorAll('.close-pos-btn').forEach(btn => {
        btn.addEventListener('click', () => closeHandler(btn.dataset.pid));
      });
    }

    const histBody = document.getElementById('stageHistoryBody');
    if (!historyRows.length) {
      histBody.innerHTML = `<tr><td colspan="7" class="muted">Chưa có lệnh ${esc(activeSymbol)} nào đã đóng trên luồng này.</td></tr>`;
    } else {
      histBody.innerHTML = historyRows.map(t => `
        <tr>
          <td style="font-family:var(--font-mono); font-size:12px;">${esc(fmtTimeVn(t.opened_at_msc))}</td>
          <td style="font-family:var(--font-mono); font-size:12px;">${esc(fmtTimeVn(t.closed_at_msc))}</td>
          <td><strong>${esc(sideLabel(t.side))}</strong></td>
          <td>${esc(t.entry_price)}</td>
          <td>${esc(t.exit_price)}</td>
          <td>${formatCloseReasonHtml(t)}</td>
          <td class="${pnlClass(t.realized_pnl)}">${fmtNum(t.realized_pnl, 2)}</td>
        </tr>
      `).join('');
    }
  }

  function htfBiasTfOptionsHtml(selected) {
    const cur = String(selected || '').trim();
    return `<option value="" ${!cur ? 'selected' : ''}>Tắt (Không dùng)</option>` +
      ALL_TFS.map(tf => `<option value="${tf}" ${tf === cur ? 'selected' : ''}>${tf}</option>`).join('');
  }

  function formatTpModeSummary(flow) {
    if (String(flow.tp_mode || 'legacy_rr') === 'tiered_clear_path_dol') {
      return `Tiered Clear-Path DOL (RR >= ${flow.min_effective_rr ?? 1.22}R, Trần ${flow.max_dol_rr_cap ?? 1.9}R, Tường < ${flow.hard_wall_min_rr ?? 0.85}R)`;
    }
    return 'Legacy R:R + HTF Barrier Front-Run (0.15 ATR, >= 1.20R)';
  }

  function formatFlowSessionSummary(flow) {
    if (flow.poi_kind === 'silver_bullet') {
      return 'ICT Killzone: London 03:00–04:30 & NY AM 09:30–11:00 (Giờ NY DST · tối đa 1 lệnh/cửa sổ)';
    }
    const lbl = fmtSessionWindowLabelVn(flow.session_window_label);
    if (lbl) return lbl;
    if (flow.asia_weekend_only) return 'Phiên Á (05:00–14:00 VN, UTC+7) & Cuối tuần';
    if (flow.london_ny_only) return 'Âu–Mỹ (13:00–03:00 VN, UTC+7)';
    return '24/24';
  }

  function renderExperimental(flowId, forceConfig = false) {
    const flow = (state.expFlows || []).find(f => f.flow_id === flowId);
    if (!flow) {
      document.getElementById('stageTitle').textContent = `Đang tải ${flowId}...`;
      return;
    }
    const expEnabled = Boolean(flow.enabled);
    document.getElementById('stageTitle').textContent = `⚡ ${flow.name} (${modeWord(flow.effective_mode)}) · ${flow.symbol}`;
    updateStageActions(
      `EXP:${flowId}:${Boolean(flow.live_mode)}:${expEnabled}`,
      forceConfig,
      `
        ${renderLiveSwitchHtml(`expLiveSwitch-${flowId}`, Boolean(flow.live_mode))}
        <button type="button" class="btn" id="expPauseBtn-${flowId}">${expEnabled ? `⏸ Tạm dừng ${esc(flowId)}` : `▶ Tiếp tục ${esc(flowId)}`}</button>
        <button type="button" class="btn boss" id="expTriggerBossBtn-${flowId}" title="Gửi snapshot thị trường đa khung hiện tại của ${esc(flowId)} sang Luồng Boss để AI chấm điểm ngay">👑 Kích hoạt Boss</button>
      `,
      () => {
        document.getElementById(`expLiveSwitch-${flowId}`).addEventListener('change', async (e) => {
          try {
            await apiJson(`/api/flows/${encodeURIComponent(flowId)}/config`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ live_mode: e.target.checked }),
            });
            setFeedback(`${flowId} đã chuyển sang ${e.target.checked ? 'LIVE MT5 (ON)' : 'Paper Độc Lập (OFF Live)'}.`);
            await fetchAll(true);
          } catch (err) { setFeedback(err.message, true); await fetchAll(true); }
        });
        document.getElementById(`expPauseBtn-${flowId}`).addEventListener('click', async () => {
          try {
            await apiJson(`/api/flows/${encodeURIComponent(flowId)}/config`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ enabled: !expEnabled }),
            });
            setFeedback(`${flowId} đã ${expEnabled ? 'tạm dừng' : 'tiếp tục chạy'}.`);
            await fetchAll(true);
          } catch (err) { setFeedback(err.message, true); }
        });
        const expBossBtn = document.getElementById(`expTriggerBossBtn-${flowId}`);
        if (expBossBtn) {
          expBossBtn.addEventListener('click', () => triggerBossManually(flowId, expBossBtn));
        }
      }
    );
    syncFlowBossActionButtons(flowId, `expTriggerBossBtn-${flowId}`);
    document.getElementById('stageStatusText').textContent = `${flow.status || '-'}${flow.last_error ? ' | Lỗi: ' + flow.last_error : ''}`;
    setStageBiasPill(
      flow.trigger_tf, flow.trigger_bias,
      flow.setup_tf, flow.setup_bias,
      flow.macro_tf, flow.macro_bias ?? flow.bias
    );

    const pnl = Number(flow.realized_pnl || 0);
    const flowCcy = flow.account_currency || (state.paperStatus || {}).account_currency || 'USC';
    document.getElementById('stageKpis').innerHTML = `
      <div class="kpi"><div class="kpi-label">Số dư / Vốn</div><div class="kpi-value">${fmtBalanceEquity(flow.balance, flow.equity, flow.account_currency, flow.account_source !== 'mt5_live')}</div></div>
      <div class="kpi"><div class="kpi-label">Chiến lược</div><div class="kpi-value">${esc(poiKindLabel(flow.poi_kind))}</div></div>
      <div class="kpi"><div class="kpi-label">Khung thời gian</div><div class="kpi-value">${esc(flow.trigger_tf)}/${esc(flow.setup_tf)}/${esc(flow.macro_tf)}</div></div>
      <div class="kpi"><div class="kpi-label">Thắng / Thua</div><div class="kpi-value">${Number(flow.wins || 0)}T / ${Number(flow.losses || 0)}B</div></div>
      <div class="kpi"><div class="kpi-label">Lãi/Lỗ đã chốt</div><div class="kpi-value ${pnlClass(pnl)}">${fmtNum(pnl, 2)} ${esc(flowCcy)}</div></div>
    `;

    const isKeySfp = flow.poi_kind === 'key_liquidity_sfp';
    const isSfp = isKeySfp || flow.poi_kind === 'sfp_sweep';
    const isPoiStack = flow.poi_kind === 'smc_poi_stack';
    const isEma = flow.poi_kind === 'ema_pullback';
    const isBo = flow.poi_kind === 'range_breakout';
    const isMeanRev = flow.poi_kind === 'range_mean_reversion';
    const isVRev = flow.poi_kind === 'v_reversal_breakout';
    const isSwDiv = flow.poi_kind === 'swing_sweep_div';
    const isLiqBo = flow.poi_kind === 'liq_breakout';
    const isLiqFlip = flow.poi_kind === 'liq_flip_retest';
    const isIct2022 = flow.poi_kind === 'ict_2022';
    const isSilverBullet = flow.poi_kind === 'silver_bullet';
    const isUnicorn = flow.poi_kind === 'unicorn';
    const isOte = flow.poi_kind === 'ote_confluence';

    if (forceConfig || state.lastConfigRenderedFlow !== flowId) {
      const matchedPreset = Object.entries(PRESET_MAP).find(([, p]) => p[0] === flow.trigger_tf && p[1] === flow.setup_tf && p[2] === flow.macro_tf)?.[0] || 'custom';
      const cExp = flow.constants || {};
      const showAlignField = !isEma && !isVRev && !isSwDiv && !isMeanRev;
      const curTpMode = String(flow.tp_mode || 'legacy_rr');
      document.getElementById('stageConfigArea').innerHTML = `
        <div class="cfg-section-title">Cấu hình ${esc(flowId)} (${esc(poiKindLabel(flow.poi_kind))} · ${esc(flow.symbol)})</div>
        <div class="form-grid">
          <label class="field">Bộ khung mẫu<select id="cfgExpPreset">${presetOptionsHtml(matchedPreset)}</select></label>
          <label class="field">Khung kích hoạt<select id="cfgExpTrig">${tfOptionsHtml(flow.trigger_tf)}</select></label>
          <label class="field">Khung cấu trúc<select id="cfgExpSetup">${tfOptionsHtml(flow.setup_tf)}</select></label>
          <label class="field">Khung vĩ mô<select id="cfgExpMacro">${tfOptionsHtml(flow.macro_tf)}</select></label>
          <label class="field">Đệm SL (x ATR)<input type="number" id="cfgExpBuf" step="0.05" value="${esc(flow.buffer_atr_mult)}"></label>
          <label class="field">Số nến xác nhận đỉnh/đáy<input type="number" id="cfgExpSwing" step="1" value="${esc(flow.swing_left)}"></label>
          <label class="field">Tỷ lệ RR mục tiêu<input type="number" id="cfgExpRr" step="0.05" value="${esc(flow.primary_rr)}"></label>
          <label class="field">Chế độ định giá TP<select id="cfgExpTpMode"><option value="legacy_rr" ${curTpMode !== 'tiered_clear_path_dol' ? 'selected' : ''}>Legacy R:R + HTF Front-Run</option><option value="tiered_clear_path_dol" ${curTpMode === 'tiered_clear_path_dol' ? 'selected' : ''}>Tiered Clear-Path DOL TP</option></select></label>
          <label class="field">Khoảng trống OB 1H/4H tối thiểu (R, Trống = Tắt)<input type="number" id="cfgExpObRoomR" step="0.05" min="0" placeholder="Tắt" value="${esc(flow.min_opposing_htf_ob_room_r ?? '')}"></label>
          <label class="field">SL tối thiểu (Trống = Tự động)<input type="number" id="cfgExpSlMin" step="any" placeholder="Tự động (${esc(cExp.sl_min_dist ?? '-')})" value="${esc(flow.sl_min_dist ?? '')}"></label>
          <label class="field">SL tối đa (Trống = Tự động)<input type="number" id="cfgExpSlMax" step="any" placeholder="Tự động (${esc(cExp.sl_max_dist ?? '-')})" value="${esc(flow.sl_max_dist ?? '')}"></label>
          <label class="field">TP tối thiểu (Trống = Tự động)<input type="number" id="cfgExpTpFloor" step="any" placeholder="Tự động (${esc(cExp.tp_floor ?? '-')})" value="${esc(flow.tp_floor ?? '')}"></label>
          <label class="field">TP tối đa (Trống = Tự động)<input type="number" id="cfgExpTpCeil" step="any" placeholder="Tự động (${esc(cExp.tp_ceiling ?? '-')})" value="${esc(flow.tp_ceiling ?? '')}"></label>
          <label class="field">Trần SL theo ATR (Trống = Tự động)<input type="number" id="cfgExpMaxSlAtr" step="any" placeholder="Tự động (${esc(cExp.max_sl_atr ?? '-')})" value="${esc(flow.max_sl_atr ?? '')}"></label>
          <label class="field">Trần SL đuổi giá ATR (Trống = Tự động)<input type="number" id="cfgExpMaxSlChaseAtr" step="any" placeholder="Tự động (${esc(cExp.max_sl_chase_atr ?? '-')})" value="${esc(flow.max_sl_chase_atr ?? '')}"></label>
          <label class="field">Phiên Âu–Mỹ (13–03h VN)<select id="cfgExpLondonNy"><option value="true" ${flow.london_ny_only ? 'selected' : ''}>Chỉ theo phiên</option><option value="false" ${!flow.london_ny_only ? 'selected' : ''}>Chạy 24/24</option></select></label>
          <label class="field">Giờ Bắt Đầu Phiên VN (UTC+7, Trống = Mặc định)<input type="number" id="cfgExpSessStart" min="0" max="23" step="1" placeholder="Mặc định (13)" value="${flow.session_start_utc != null ? esc(utcHourToVn(flow.session_start_utc)) : ''}"></label>
          <label class="field">Giờ Kết Thúc Phiên VN (UTC+7, Trống = Mặc định)<input type="number" id="cfgExpSessEnd" min="0" max="23" step="1" placeholder="Mặc định (03)" value="${flow.session_end_utc != null ? esc(utcHourToVn(flow.session_end_utc)) : ''}"></label>
          ${showAlignField ? `<label class="field">Đồng pha Setup == Macro<select id="cfgExpAlign"><option value="true" ${flow.align_setup_bias ? 'selected' : ''}>Bắt buộc đồng pha</option><option value="false" ${!flow.align_setup_bias ? 'selected' : ''}>Không bắt buộc</option></select></label>` : ''}
          ${isSfp ? `
            <label class="field">Điểm vùng thanh khoản tối thiểu<input type="number" id="cfgExpMinScore" step="0.05" value="${esc(flow.min_pool_score ?? 3.0)}"></label>
            <label class="field">Độ xuyên tối thiểu (ATR)<input type="number" id="cfgExpMinPen" step="0.005" value="${esc(flow.min_penetration_atr ?? 0.04)}"></label>
            <label class="field">Độ xuyên tối đa (ATR)<input type="number" id="cfgExpMaxPen" step="0.05" value="${esc(flow.max_penetration_atr ?? 0.85)}"></label>
            <label class="field">Tỷ lệ râu/thân tối thiểu<input type="number" id="cfgExpWick" step="0.05" value="${esc(flow.min_wick_body_ratio ?? 1.25)}"></label>
            <label class="field">Dung sai đỉnh/đáy bằng (ATR)<input type="number" id="cfgExpEqh" step="0.01" value="${esc(flow.eqh_tolerance_atr ?? 0.12)}"></label>
            <label class="field">Ngược khung cấu trúc<select id="cfgExpCounter"><option value="true" ${flow.allow_counter_setup ? 'selected' : ''}>Cho phép</option><option value="false" ${!flow.allow_counter_setup ? 'selected' : ''}>Cấm ngược</option></select></label>
            <label class="field">Bỏ đỉnh/đáy khung lớn<select id="cfgExpExclHtf"><option value="true" ${flow.exclude_htf_swing ? 'selected' : ''}>Bỏ qua</option><option value="false" ${!flow.exclude_htf_swing ? 'selected' : ''}>Giữ lại</option></select></label>
            <label class="field">Khiên xu hướng HTF (&gt;= Macro TF)<select id="cfgExpHtfBiasTf">${htfBiasTfOptionsHtml(flow.htf_bias_tf)}</select></label>
            <label class="field">Trần ADX Setup (Trống = Tắt)<input type="number" id="cfgExpMaxSetupAdx" step="0.5" placeholder="Tắt" value="${esc(flow.max_setup_adx ?? '')}"></label>
            <label class="field">Trần ADX Macro (Trống = Tắt)<input type="number" id="cfgExpMaxMacroAdx" step="0.5" placeholder="Tắt" value="${esc(flow.max_macro_adx ?? '')}"></label>
          ` : isMeanRev ? `
            <label class="field">Trần ADX Macro (Trống = Tắt)<input type="number" id="cfgExpMaxMacroAdx" step="0.5" placeholder="25" value="${esc(flow.max_macro_adx ?? '')}"></label>
            <label class="field">Trần ADX Setup (Trống = Tắt)<input type="number" id="cfgExpMaxSetupAdx" step="0.5" placeholder="32" value="${esc(flow.max_setup_adx ?? '')}"></label>
            <label class="field">Chu kỳ Bollinger Bands<input type="number" id="cfgExpBbPeriod" step="1" min="5" value="${esc(flow.bb_period ?? 20)}"></label>
            <label class="field">Độ lệch chuẩn Bollinger (σ)<input type="number" id="cfgExpBbStd" step="0.1" min="0.5" value="${esc(flow.bb_std ?? 2.0)}"></label>
            <label class="field">Giãn EMA21 Setup tối thiểu (ATR)<input type="number" id="cfgExpMinSetupStretch" step="0.05" min="0" value="${esc(flow.min_setup_e21_stretch_atr ?? 1.2)}"></label>
            <label class="field">Khiên xu hướng 1D ADX (Trống = Tắt)<input type="number" id="cfgExpD1AlignAdx" step="0.5" placeholder="Tắt" value="${esc(flow.d1_trend_align_adx ?? '')}"></label>
            <label class="field">Chu kỳ RSI Wilder<input type="number" id="cfgExpRsiP" step="1" min="5" value="${esc(flow.rsi_period ?? 14)}"></label>
            <label class="field">Chỉ Phiên Á &amp; Cuối tuần (05–14h VN)<select id="cfgExpAsiaWknd"><option value="true" ${flow.asia_weekend_only ? 'selected' : ''}>Bật (Phiên Á + T7/CN)</option><option value="false" ${!flow.asia_weekend_only ? 'selected' : ''}>Tắt</option></select></label>
            <label class="field">Đòi quét Swing trước khi hồi quy<select id="cfgExpReqSweep"><option value="true" ${flow.require_sweep_confirm ? 'selected' : ''}>Bắt buộc quét Swing</option><option value="false" ${!flow.require_sweep_confirm ? 'selected' : ''}>Không bắt buộc</option></select></label>
            <label class="field">Cửa sổ nhìn lại quét Swing (nến)<input type="number" id="cfgExpSweepLb" step="1" min="4" value="${esc(flow.sweep_lookback_bars ?? 4)}"></label>
            <label class="field">Cooldown sau SL cùng chiều (giờ)<input type="number" id="cfgExpSlCooldown" step="0.5" min="0" value="${esc(flow.same_side_sl_cooldown_hours ?? 0)}"></label>
          ` : isEma ? `
            <label class="field">Thân nến tối thiểu (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult)}"></label>
            <label class="field">Thân nến tối đa (x ATR)<input type="number" id="cfgExpMssBody" step="0.05" value="${esc(flow.max_mss_body_atr)}"></label>
            <label class="field">Giờ bắt đầu lọc cuối phiên VN (Trống = Tắt)<input type="number" id="cfgExpLateSessStart" min="0" max="23" step="1" placeholder="Tắt" value="${flow.late_session_start_utc != null ? esc(utcHourToVn(flow.late_session_start_utc)) : ''}"></label>
            <label class="field">Trần giãn EMA21 Setup cuối phiên (ATR)<input type="number" id="cfgExpLateMaxStretch" step="0.05" min="0" placeholder="Tắt" value="${esc(flow.late_session_max_setup_e21_stretch_atr ?? '')}"></label>
          ` : isBo ? `
            <label class="field">Số nến nhìn lại phá vỡ<input type="number" id="cfgExpLookback" step="1" value="${esc(flow.breakout_lookback ?? 20)}"></label>
            <label class="field">Thân nến tối thiểu (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult)}"></label>
            <label class="field">Đuổi giá tối đa (x ATR)<input type="number" id="cfgExpChase" step="0.1" value="${esc(flow.max_chase_atr)}"></label>
            <label class="field">Độ rộng hộp tối đa (ATR, Trống = Tắt)<input type="number" id="cfgExpMaxBoxW" step="0.1" min="0" placeholder="Tắt" value="${esc(flow.max_box_width_atr ?? '')}"></label>
            <label class="field">Trần giãn EMA21 Setup (ATR, Trống = Tắt)<input type="number" id="cfgExpMaxSetupStretch" step="0.1" min="0" placeholder="Tắt" value="${esc(flow.max_setup_e21_stretch_atr ?? '')}"></label>
          ` : isVRev ? `
            <label class="field">Số nến nhìn lại phá vỡ<input type="number" id="cfgExpLookback" step="1" value="${esc(flow.breakout_lookback ?? 18)}"></label>
            <label class="field">Thân nến tối thiểu (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult)}"></label>
            <label class="field">Đuổi giá tối đa (x ATR)<input type="number" id="cfgExpChase" step="0.1" value="${esc(flow.max_chase_atr)}"></label>
            <label class="field">Giãn tối thiểu Macro (x ATR)<input type="number" id="cfgExpMinStretch" step="0.1" value="${esc(flow.min_stretch_atr ?? 1.0)}"></label>
            <label class="field">Vượt EMA21 vĩ mô tối đa (ATR)<input type="number" id="cfgExpMaxOvE21" step="0.05" placeholder="Tắt" value="${esc(flow.max_macro_e21_overshoot_atr ?? '')}"></label>
            <label class="field">Số nến đỉnh/đáy vĩ mô<input type="number" id="cfgExpMacroSwing" step="1" value="${esc(flow.macro_swing_left ?? 3)}"></label>
            <label class="field">Giãn Macro tối thiểu khi ngược HTF (ATR)<input type="number" id="cfgExpCntMacroStretch" step="0.1" placeholder="Tắt" value="${esc(flow.counter_htf_min_macro_stretch_atr ?? '')}"></label>
          ` : isSwDiv ? `
            <label class="field">Số nến tìm phân kỳ<input type="number" id="cfgExpDivLb" step="5" value="${esc(flow.div_lookback_bars ?? 60)}"></label>
            <label class="field">Chu kỳ RSI Wilder<input type="number" id="cfgExpRsiP" step="1" value="${esc(flow.rsi_period ?? 14)}"></label>
            <label class="field">Chênh lệch RSI tối thiểu<input type="number" id="cfgExpMinRsiDiff" step="0.5" value="${esc(flow.min_rsi_diff ?? 2.0)}"></label>
            <label class="field">Ngưỡng RSI thấp (&lt;=)<input type="number" id="cfgExpRsiLow" step="1" value="${esc(flow.rsi_extreme_low ?? 38.0)}"></label>
            <label class="field">Ngưỡng RSI cao (&gt;=)<input type="number" id="cfgExpRsiHigh" step="1" value="${esc(flow.rsi_extreme_high ?? 62.0)}"></label>
            <label class="field">Mức hạ nhiệt RSI tối thiểu<input type="number" id="cfgExpMinRsiCool" step="0.5" value="${esc(flow.min_rsi_mid_cool ?? 6.0)}"></label>
            <label class="field">Độ xuyên tối thiểu (ATR)<input type="number" id="cfgExpMinPen" step="0.005" value="${esc(flow.min_penetration_atr ?? 0.05)}"></label>
            <label class="field">Độ xuyên tối đa (ATR)<input type="number" id="cfgExpMaxPen" step="0.05" value="${esc(flow.max_penetration_atr ?? 0.90)}"></label>
            <label class="field">Tỷ lệ râu/thân tối thiểu<input type="number" id="cfgExpWick" step="0.05" value="${esc(flow.min_wick_body_ratio ?? 1.20)}"></label>
            <label class="field">Quét 2 nhịp<select id="cfgExpAllowDblSweep"><option value="true" ${flow.allow_double_sweep ? 'selected' : ''}>Bật (đóng thân nến)</option><option value="false" ${!flow.allow_double_sweep ? 'selected' : ''}>Tắt (chỉ nhịp 1)</option></select></label>
            <label class="field">Giãn Macro tối thiểu khi ngược HTF (ATR)<input type="number" id="cfgExpCntMacroStretch" step="0.1" placeholder="Tắt" value="${esc(flow.counter_htf_min_macro_stretch_atr ?? '')}"></label>
          ` : isLiqBo ? `
            <label class="field">Điểm vùng thanh khoản tối thiểu<input type="number" id="cfgExpMinScore" step="0.05" value="${esc(flow.min_pool_score ?? 2.75)}"></label>
            <label class="field">Thân nến tối thiểu (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult ?? 0.60)}"></label>
            <label class="field">Tỷ lệ thân/biên tối thiểu<input type="number" id="cfgExpMinBodyRatio" step="0.05" min="0.1" max="1" value="${esc(flow.min_body_ratio ?? 0.55)}"></label>
            <label class="field">Độ xuyên tối thiểu (ATR)<input type="number" id="cfgExpMinPen" step="0.01" value="${esc(flow.min_penetration_atr ?? 0.08)}"></label>
            <label class="field">Đuổi giá tối đa (x ATR)<input type="number" id="cfgExpChase" step="0.05" value="${esc(flow.max_chase_atr ?? 0.85)}"></label>
            <label class="field">Dung sai đỉnh/đáy bằng (ATR)<input type="number" id="cfgExpEqh" step="0.01" value="${esc(flow.eqh_tolerance_atr ?? 0.12)}"></label>
            <label class="field">Bỏ đỉnh/đáy khung lớn<select id="cfgExpExclHtf"><option value="true" ${flow.exclude_htf_swing ? 'selected' : ''}>Bỏ qua</option><option value="false" ${!flow.exclude_htf_swing ? 'selected' : ''}>Giữ lại</option></select></label>
            <label class="field">Khiên xu hướng HTF (&gt;= Macro TF)<select id="cfgExpHtfBiasTf">${htfBiasTfOptionsHtml(flow.htf_bias_tf)}</select></label>
            <label class="field">Trần giãn EMA21 Setup (ATR, Trống = Tắt)<input type="number" id="cfgExpMaxSetupStretch" step="0.1" min="0" placeholder="Tắt" value="${esc(flow.max_setup_e21_stretch_atr ?? '')}"></label>
            <label class="field">Cooldown mỏ vừa SL (giờ)<input type="number" id="cfgExpPoolCooldown" step="0.5" min="0" value="${esc(flow.failed_pool_cooldown_hours ?? 0)}"></label>
          ` : isLiqFlip ? `
            <label class="field">Điểm vùng thanh khoản tối thiểu<input type="number" id="cfgExpMinScore" step="0.05" value="${esc(flow.min_pool_score ?? 2.90)}"></label>
            <label class="field">Thân nến phá (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult ?? 0.50)}"></label>
            <label class="field">Cửa sổ chờ hồi (nến)<input type="number" id="cfgExpRetestWin" step="1" value="${esc(flow.retest_window_bars ?? 16)}"></label>
            <label class="field">Độ xuyên phá tối thiểu (ATR)<input type="number" id="cfgExpMinPen" step="0.01" value="${esc(flow.min_penetration_atr ?? 0.08)}"></label>
            <label class="field">Dung sai chạm hồi (ATR)<input type="number" id="cfgExpRetestTol" step="0.05" value="${esc(flow.retest_tol_atr ?? 0.25)}"></label>
            <label class="field">Độ hồi sâu tối đa (ATR)<input type="number" id="cfgExpMaxPen" step="0.05" value="${esc(flow.max_penetration_atr ?? 0.60)}"></label>
            <label class="field">Đuổi giá bật tối đa (ATR)<input type="number" id="cfgExpChase" step="0.05" value="${esc(flow.max_chase_atr ?? 0.85)}"></label>
            <label class="field">Dung sai đỉnh/đáy bằng (ATR)<input type="number" id="cfgExpEqh" step="0.01" value="${esc(flow.eqh_tolerance_atr ?? 0.12)}"></label>
            <label class="field">Bỏ đỉnh/đáy khung lớn<select id="cfgExpExclHtf"><option value="true" ${flow.exclude_htf_swing ? 'selected' : ''}>Bỏ qua</option><option value="false" ${!flow.exclude_htf_swing ? 'selected' : ''}>Giữ lại</option></select></label>
          ` : isPoiStack ? `
            <label class="field">Biên độ xung lực MSS (ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult)}"></label>
            <label class="field">Đuổi giá tối đa (ATR)<input type="number" id="cfgExpChase" step="0.1" value="${esc(flow.max_chase_atr)}"></label>
            <label class="field">Thân nến MSS tối đa (ATR)<input type="number" id="cfgExpMssBody" step="0.05" value="${esc(flow.max_mss_body_atr)}"></label>
            <label class="field">Cửa sổ chờ hồi (nến kích hoạt)<input type="number" id="cfgExpRetestWin" step="1" value="${esc(flow.retest_window_bars)}"></label>
            <label class="field">Loại POI<select id="cfgExpObOnly"><option value="true" ${flow.ob_only ? 'selected' : ''}>Chỉ Strong OB</option><option value="false" ${!flow.ob_only ? 'selected' : ''}>Strong OB + FVG</option></select></label>
            <label class="field">Hủy vùng khi Trigger đóng xuyên<select id="cfgExpTrigInval"><option value="true" ${flow.trigger_invalidation ? 'selected' : ''}>Bật</option><option value="false" ${!flow.trigger_invalidation ? 'selected' : ''}>Tắt</option></select></label>
            <label class="field">Khiên FVG Mồi<select id="cfgExpFvgShield"><option value="true" ${flow.enable_fvg_inducement_shield ? 'selected' : ''}>Bật</option><option value="false" ${!flow.enable_fvg_inducement_shield ? 'selected' : ''}>Tắt</option></select></label>
            <label class="field">Cuối tuần bắt buộc MSS<select id="cfgExpWkndMss"><option value="true" ${flow.weekend_require_mss ? 'selected' : ''}>Bật</option><option value="false" ${!flow.weekend_require_mss ? 'selected' : ''}>Tắt</option></select></label>
          ` : (isIct2022 || isSilverBullet) ? `
            <label class="field">Biên độ xung lực FVG (ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult)}"></label>
            <label class="field">Đuổi giá tối đa (ATR)<input type="number" id="cfgExpChase" step="0.1" value="${esc(flow.max_chase_atr)}"></label>
            <label class="field">Thân nến xung lực tối đa (ATR)<input type="number" id="cfgExpMssBody" step="0.05" value="${esc(flow.max_mss_body_atr)}"></label>
          ` : `
            <label class="field">Biên độ xung lực (ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${esc(flow.displacement_mult)}"></label>
            <label class="field">Đuổi giá tối đa (ATR)<input type="number" id="cfgExpChase" step="0.1" value="${esc(flow.max_chase_atr)}"></label>
            <label class="field">Thân nến phá cấu trúc tối đa (ATR)<input type="number" id="cfgExpMssBody" step="0.05" value="${esc(flow.max_mss_body_atr)}"></label>
            <label class="field">Tuổi thọ vùng (nến cấu trúc)<input type="number" id="cfgExpTtl" step="1" value="${esc(flow.zone_ttl_bars)}"></label>
            <label class="field">Cửa sổ chờ hồi (nến kích hoạt)<input type="number" id="cfgExpRetestWin" step="1" value="${esc(flow.retest_window_bars)}"></label>
          `}
        </div>
        <button type="button" class="btn primary" id="saveExpBtn">Lưu cấu hình ${esc(flowId)}</button>
      `;
      document.getElementById('cfgExpPreset').addEventListener('change', (e) => {
        const pair = PRESET_MAP[e.target.value];
        if (pair) {
          document.getElementById('cfgExpTrig').value = pair[0];
          document.getElementById('cfgExpSetup').value = pair[1];
          document.getElementById('cfgExpMacro').value = pair[2];
        }
      });
      document.getElementById('saveExpBtn').addEventListener('click', async () => {
        try {
          const slMinF = optNumField('cfgExpSlMin');
          const slMaxF = optNumField('cfgExpSlMax');
          const tpFloorF = optNumField('cfgExpTpFloor');
          const tpCeilF = optNumField('cfgExpTpCeil');
          const maxSlAtrF = optNumField('cfgExpMaxSlAtr');
          const maxSlChaseF = optNumField('cfgExpMaxSlChaseAtr');
          const obRoomF = optNumField('cfgExpObRoomR');
          const sessStartF = optNumField('cfgExpSessStart');
          const sessEndF = optNumField('cfgExpSessEnd');
          const payload = {
            trigger_tf: document.getElementById('cfgExpTrig').value,
            setup_tf: document.getElementById('cfgExpSetup').value,
            macro_tf: document.getElementById('cfgExpMacro').value,
            buffer_atr_mult: Number(document.getElementById('cfgExpBuf').value),
            swing_left: Number(document.getElementById('cfgExpSwing').value),
            primary_rr: Number(document.getElementById('cfgExpRr').value),
            tp_mode: document.getElementById('cfgExpTpMode').value,
            min_opposing_htf_ob_room_r: obRoomF.val,
            clear_min_opposing_htf_ob_room_r: obRoomF.clear,
            london_ny_only: document.getElementById('cfgExpLondonNy').value === 'true',
            session_start_utc: vnHourToUtc(sessStartF.val),
            clear_session_start_utc: sessStartF.clear,
            session_end_utc: vnHourToUtc(sessEndF.val),
            clear_session_end_utc: sessEndF.clear,
            sl_min_dist: slMinF.val,
            clear_sl_min_dist: slMinF.clear,
            sl_max_dist: slMaxF.val,
            clear_sl_max_dist: slMaxF.clear,
            tp_floor: tpFloorF.val,
            clear_tp_floor: tpFloorF.clear,
            tp_ceiling: tpCeilF.val,
            clear_tp_ceiling: tpCeilF.clear,
            max_sl_atr: maxSlAtrF.val,
            clear_max_sl_atr: maxSlAtrF.clear,
            max_sl_chase_atr: maxSlChaseF.val,
            clear_max_sl_chase_atr: maxSlChaseF.clear,
          };
          if (showAlignField) {
            payload.align_setup_bias = document.getElementById('cfgExpAlign').value === 'true';
          }
          if (isSfp) {
            const htfBiasVal = String(document.getElementById('cfgExpHtfBiasTf').value || '').trim();
            const maxSetupAdxF = optNumField('cfgExpMaxSetupAdx');
            const maxMacroAdxF = optNumField('cfgExpMaxMacroAdx');
            payload.min_pool_score = Number(document.getElementById('cfgExpMinScore').value);
            payload.min_penetration_atr = Number(document.getElementById('cfgExpMinPen').value);
            payload.max_penetration_atr = Number(document.getElementById('cfgExpMaxPen').value);
            payload.min_wick_body_ratio = Number(document.getElementById('cfgExpWick').value);
            payload.eqh_tolerance_atr = Number(document.getElementById('cfgExpEqh').value);
            payload.allow_counter_setup = document.getElementById('cfgExpCounter').value === 'true';
            payload.exclude_htf_swing = document.getElementById('cfgExpExclHtf').value === 'true';
            payload.htf_bias_tf = htfBiasVal || null;
            payload.clear_htf_bias_tf = !htfBiasVal;
            payload.max_setup_adx = maxSetupAdxF.val;
            payload.clear_max_setup_adx = maxSetupAdxF.clear;
            payload.max_macro_adx = maxMacroAdxF.val;
            payload.clear_max_macro_adx = maxMacroAdxF.clear;
          } else if (isMeanRev) {
            const maxMacroAdxF = optNumField('cfgExpMaxMacroAdx');
            const maxSetupAdxF = optNumField('cfgExpMaxSetupAdx');
            const d1AdxF = optNumField('cfgExpD1AlignAdx');
            payload.max_macro_adx = maxMacroAdxF.val;
            payload.clear_max_macro_adx = maxMacroAdxF.clear;
            payload.max_setup_adx = maxSetupAdxF.val;
            payload.clear_max_setup_adx = maxSetupAdxF.clear;
            payload.bb_period = Number(document.getElementById('cfgExpBbPeriod').value);
            payload.bb_std = Number(document.getElementById('cfgExpBbStd').value);
            payload.min_setup_e21_stretch_atr = Number(document.getElementById('cfgExpMinSetupStretch').value);
            payload.d1_trend_align_adx = d1AdxF.val;
            payload.clear_d1_trend_align_adx = d1AdxF.clear;
            payload.rsi_period = Number(document.getElementById('cfgExpRsiP').value);
            payload.asia_weekend_only = document.getElementById('cfgExpAsiaWknd').value === 'true';
            payload.require_sweep_confirm = document.getElementById('cfgExpReqSweep').value === 'true';
            payload.sweep_lookback_bars = Number(document.getElementById('cfgExpSweepLb').value);
            payload.same_side_sl_cooldown_hours = Number(document.getElementById('cfgExpSlCooldown').value || 0);
          } else if (isEma) {
            const lateStartF = optNumField('cfgExpLateSessStart');
            const lateStretchF = optNumField('cfgExpLateMaxStretch');
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_mss_body_atr = Number(document.getElementById('cfgExpMssBody').value);
            payload.late_session_start_utc = vnHourToUtc(lateStartF.val);
            payload.clear_late_session_start_utc = lateStartF.clear;
            payload.late_session_max_setup_e21_stretch_atr = lateStretchF.val;
            payload.clear_late_session_max_setup_e21_stretch_atr = lateStretchF.clear;
          } else if (isBo) {
            const maxBoxWF = optNumField('cfgExpMaxBoxW');
            const maxSetupStF = optNumField('cfgExpMaxSetupStretch');
            payload.breakout_lookback = Number(document.getElementById('cfgExpLookback').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.max_box_width_atr = maxBoxWF.val;
            payload.clear_max_box_width_atr = maxBoxWF.clear;
            payload.max_setup_e21_stretch_atr = maxSetupStF.val;
            payload.clear_max_setup_e21_stretch_atr = maxSetupStF.clear;
          } else if (isVRev) {
            const maxOvF = optNumField('cfgExpMaxOvE21');
            const cntStretchF = optNumField('cfgExpCntMacroStretch');
            payload.breakout_lookback = Number(document.getElementById('cfgExpLookback').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.min_stretch_atr = Number(document.getElementById('cfgExpMinStretch').value);
            payload.max_macro_e21_overshoot_atr = maxOvF.val;
            payload.clear_max_macro_e21_overshoot_atr = maxOvF.clear;
            payload.macro_swing_left = Number(document.getElementById('cfgExpMacroSwing').value);
            payload.counter_htf_min_macro_stretch_atr = cntStretchF.val;
            payload.clear_counter_htf_min_macro_stretch_atr = cntStretchF.clear;
          } else if (isSwDiv) {
            const cntStretchF = optNumField('cfgExpCntMacroStretch');
            payload.div_lookback_bars = Number(document.getElementById('cfgExpDivLb').value);
            payload.rsi_period = Number(document.getElementById('cfgExpRsiP').value);
            payload.min_rsi_diff = Number(document.getElementById('cfgExpMinRsiDiff').value);
            payload.rsi_extreme_low = Number(document.getElementById('cfgExpRsiLow').value);
            payload.rsi_extreme_high = Number(document.getElementById('cfgExpRsiHigh').value);
            payload.min_rsi_mid_cool = Number(document.getElementById('cfgExpMinRsiCool').value);
            payload.min_penetration_atr = Number(document.getElementById('cfgExpMinPen').value);
            payload.max_penetration_atr = Number(document.getElementById('cfgExpMaxPen').value);
            payload.min_wick_body_ratio = Number(document.getElementById('cfgExpWick').value);
            payload.allow_double_sweep = document.getElementById('cfgExpAllowDblSweep').value === 'true';
            payload.counter_htf_min_macro_stretch_atr = cntStretchF.val;
            payload.clear_counter_htf_min_macro_stretch_atr = cntStretchF.clear;
          } else if (isLiqBo) {
            const htfBiasVal = String(document.getElementById('cfgExpHtfBiasTf').value || '').trim();
            const maxSetupStF = optNumField('cfgExpMaxSetupStretch');
            payload.min_pool_score = Number(document.getElementById('cfgExpMinScore').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.min_body_ratio = Number(document.getElementById('cfgExpMinBodyRatio').value);
            payload.min_penetration_atr = Number(document.getElementById('cfgExpMinPen').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.eqh_tolerance_atr = Number(document.getElementById('cfgExpEqh').value);
            payload.exclude_htf_swing = document.getElementById('cfgExpExclHtf').value === 'true';
            payload.htf_bias_tf = htfBiasVal || null;
            payload.clear_htf_bias_tf = !htfBiasVal;
            payload.max_setup_e21_stretch_atr = maxSetupStF.val;
            payload.clear_max_setup_e21_stretch_atr = maxSetupStF.clear;
            payload.failed_pool_cooldown_hours = Number(document.getElementById('cfgExpPoolCooldown').value || 0);
          } else if (isLiqFlip) {
            payload.min_pool_score = Number(document.getElementById('cfgExpMinScore').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.retest_window_bars = Number(document.getElementById('cfgExpRetestWin').value);
            payload.min_penetration_atr = Number(document.getElementById('cfgExpMinPen').value);
            payload.retest_tol_atr = Number(document.getElementById('cfgExpRetestTol').value);
            payload.max_penetration_atr = Number(document.getElementById('cfgExpMaxPen').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.eqh_tolerance_atr = Number(document.getElementById('cfgExpEqh').value);
            payload.exclude_htf_swing = document.getElementById('cfgExpExclHtf').value === 'true';
          } else if (isPoiStack) {
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.max_mss_body_atr = Number(document.getElementById('cfgExpMssBody').value);
            payload.retest_window_bars = Number(document.getElementById('cfgExpRetestWin').value);
            payload.ob_only = document.getElementById('cfgExpObOnly').value === 'true';
            payload.trigger_invalidation = document.getElementById('cfgExpTrigInval').value === 'true';
            payload.enable_fvg_inducement_shield = document.getElementById('cfgExpFvgShield').value === 'true';
            payload.weekend_require_mss = document.getElementById('cfgExpWkndMss').value === 'true';
          } else if (isIct2022 || isSilverBullet) {
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.max_mss_body_atr = Number(document.getElementById('cfgExpMssBody').value);
          } else {
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.max_mss_body_atr = Number(document.getElementById('cfgExpMssBody').value);
            payload.zone_ttl_bars = Number(document.getElementById('cfgExpTtl').value);
            payload.retest_window_bars = Number(document.getElementById('cfgExpRetestWin').value);
          }
          await apiJson(`/api/flows/${encodeURIComponent(flowId)}/config`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
          });
          setFeedback(`Đã lưu cấu hình ${flowId}.`);
          await fetchAll(true);
        } catch (e) { setFeedback(e.message, true); }
      });
      state.lastConfigRenderedFlow = flowId;
    }

    const c = flow.constants || {};
    const bExp = (v) => (v ? 'Bật' : 'Tắt');
    const sessSummary = formatFlowSessionSummary(flow);
    const htfBiasSummary = flow.htf_bias_tf ? `Đồng thuận ${flow.htf_bias_tf}` : 'Tắt';
    const obRoomSummary = flow.min_opposing_htf_ob_room_r != null && Number(flow.min_opposing_htf_ob_room_r) > 0
      ? `>= ${flow.min_opposing_htf_ob_room_r}R`
      : 'Tắt';
    renderInfoGroups([
      {
        title: `1. Trạng thái & POI ${flowId}`,
        rows: [
          ['Trạng thái chạy', flow.enabled ? 'Đang chạy' : 'Tạm dừng'],
          ['Chế độ thực thi', `${modeWord(flow.effective_mode)} (yêu cầu: ${modeWord(flow.execution_mode)})${flow.effective_reason ? ' — ' + flow.effective_reason : ''}`],
          ['Chiến lược', poiKindLabel(flow.poi_kind)],
          ['Xu hướng 3 khung', fmtBiasText(flow.trigger_tf, flow.trigger_bias, flow.setup_tf, flow.setup_bias, flow.macro_tf, flow.macro_bias ?? flow.bias)],
          ['Tín hiệu hiện tại', flow.status || '-'],
          ['Lỗi gần nhất', flow.last_error || 'Không có'],
        ],
      },
      {
        title: '2. Tham số Chiến lược đang dùng',
        rows: isSfp ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Kiểu quét SFP', isKeySfp ? 'Key Liquidity SFP (Map + Session/PDH/PDL)' : 'Liquidity SFP Scalp'],
          ['Min Pool Score / Bỏ HTF Swing', `>= ${flow.min_pool_score ?? 3.0}đ / ${bExp(flow.exclude_htf_swing ?? true)}`],
          ['Đồng thuận Setup == Macro / Counter Setup', `${bExp(flow.align_setup_bias ?? false)} / ${bExp(flow.allow_counter_setup ?? true)}`],
          ['Khiên HTF Bias / Trần ADX (Setup/Macro)', `${htfBiasSummary} / ${flow.max_setup_adx != null ? '<= ' + flow.max_setup_adx : 'Tắt'} · ${flow.max_macro_adx != null ? '<= ' + flow.max_macro_adx : 'Tắt'}`],
          ['Penetration (Min/Max)', `${flow.min_penetration_atr ?? 0.04}x / ${flow.max_penetration_atr ?? 0.85}x ATR`],
          ['Min Wick/Body / EQH Tol', `${flow.min_wick_body_ratio ?? 1.25}x / ${flow.eqh_tolerance_atr ?? 0.12}x ATR`],
          ['Swing Left / SL Buffer', `${flow.swing_left} nến / ${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isMeanRev ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Giới hạn ADX (Macro / Setup)', `<= ${flow.max_macro_adx ?? 25} / <= ${flow.max_setup_adx ?? 32}`],
          ['Bollinger Bands / Wilder RSI', `BB(${flow.bb_period ?? 20}, ${flow.bb_std ?? 2.0}) / RSI(${flow.rsi_period ?? 14})`],
          ['Giãn EMA21 Setup tối thiểu', `>= ${flow.min_setup_e21_stretch_atr ?? 1.2}x ATR(${flow.setup_tf})`],
          ['Khiên xu hướng 1D (ADX)', flow.d1_trend_align_adx != null ? `> ${flow.d1_trend_align_adx} (thuận EMA21 1D)` : 'Tắt'],
          ['Xác nhận quét Swing / Cooldown SL', `${flow.require_sweep_confirm ? `Bắt buộc (${flow.sweep_lookback_bars ?? 4} nến)` : 'Không bắt buộc'} / ${Number(flow.same_side_sl_cooldown_hours || 0) > 0 ? flow.same_side_sl_cooldown_hours + 'h' : 'Tắt'}`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isEma ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Điều kiện xu hướng', 'Setup & Macro đồng thuận + EMA21 > EMA50'],
          ['Thân nến tiếp diễn', `${flow.displacement_mult}x – ${flow.max_mss_body_atr}x ATR`],
          ['Lọc đuối sóng cuối phiên', flow.late_session_start_utc != null && flow.late_session_max_setup_e21_stretch_atr != null ? `Từ ${String(utcHourToVn(flow.late_session_start_utc)).padStart(2, '0')}:00 VN: giãn <= ${flow.late_session_max_setup_e21_stretch_atr}x ATR` : 'Tắt'],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isBo ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Biên độ hộp (Lookback / Max Width)', `${flow.breakout_lookback ?? 20} nến ${flow.trigger_tf} / ${flow.max_box_width_atr != null ? '<= ' + flow.max_box_width_atr + 'x ATR' : 'Tắt'}`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? true)],
          ['Min Body / Max Chase', `${flow.displacement_mult}x / ${flow.max_chase_atr}x ATR`],
          ['Anti-Climax EMA21 Setup', flow.max_setup_e21_stretch_atr != null ? `<= ${flow.max_setup_e21_stretch_atr}x ATR` : 'Tắt'],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isVRev ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Điều kiện Sóng V', `${flow.setup_tf} != ${flow.macro_tf} (left=${flow.macro_swing_left ?? 3}) + Close > EMA21(${flow.setup_tf})`],
          ['Lọc Rũ Mạnh (Stretch / Ngược HTF)', `>= ${flow.min_stretch_atr ?? 1.0}x ATR / ${flow.counter_htf_min_macro_stretch_atr != null ? '>= ' + flow.counter_htf_min_macro_stretch_atr + 'x ATR' : 'Tắt'}`],
          ['Trần Vượt EMA21 Macro', flow.max_macro_e21_overshoot_atr != null ? `<= ${flow.max_macro_e21_overshoot_atr}x ATR(${flow.macro_tf})` : 'Tắt (Không giới hạn)'],
          ['Biên độ hộp / Min Body / Max Chase', `${flow.breakout_lookback ?? 18} nến / ${flow.displacement_mult}x / ${flow.max_chase_atr}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isSwDiv ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Intact Swing Left / Lookback', `${flow.swing_left} nến / ${flow.div_lookback_bars ?? 60} nến`],
          ['Wilder RSI Period / Min ΔRSI', `${flow.rsi_period ?? 14} / >= ${flow.min_rsi_diff ?? 2.0}`],
          ['Vùng Cực Trị Pivot 1 / Hạ nhiệt giữa', `Buy <= ${flow.rsi_extreme_low ?? 38.0}, Sell >= ${flow.rsi_extreme_high ?? 62.0} / >= ${flow.min_rsi_mid_cool ?? 6.0}đ`],
          ['Quét 2 Nhịp / Giãn ngược HTF', `${bExp(flow.allow_double_sweep ?? false)} / ${flow.counter_htf_min_macro_stretch_atr != null ? '>= ' + flow.counter_htf_min_macro_stretch_atr + 'x ATR' : 'Tắt'}`],
          ['Penetration (Min/Max) / Wick-Body', `${flow.min_penetration_atr ?? 0.05}x – ${flow.max_penetration_atr ?? 0.90}x ATR / >= ${flow.min_wick_body_ratio ?? 1.20}x`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isLiqBo ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Min Pool Score / Bỏ HTF Swing', `>= ${flow.min_pool_score ?? 2.75}đ / ${bExp(flow.exclude_htf_swing ?? true)}`],
          ['Đồng thuận Setup == Macro / Khiên HTF', `${bExp(flow.align_setup_bias ?? false)} / ${htfBiasSummary}`],
          ['Xung lực nến phá (Body / Body-Range)', `>= ${flow.displacement_mult}x ATR / >= ${Math.round((flow.min_body_ratio ?? 0.55) * 100)}%`],
          ['Độ xuyên phá (Min Pen / Max Chase)', `${flow.min_penetration_atr ?? 0.08}x – ${flow.max_chase_atr ?? 0.85}x ATR`],
          ['Anti-Climax Setup / Cooldown mỏ SL', `${flow.max_setup_e21_stretch_atr != null ? '<= ' + flow.max_setup_e21_stretch_atr + 'x ATR' : 'Tắt'} / ${Number(flow.failed_pool_cooldown_hours || 0) > 0 ? flow.failed_pool_cooldown_hours + 'h' : 'Tắt'}`],
          ['EQH Tol / SL Buffer', `${flow.eqh_tolerance_atr ?? 0.12}x ATR / ${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isLiqFlip ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Min Pool Score / Bỏ HTF Swing', `>= ${flow.min_pool_score ?? 2.90}đ / ${bExp(flow.exclude_htf_swing ?? false)}`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Nến phá gốc (Disp / Min Pen)', `>= ${flow.displacement_mult}x ATR / >= ${flow.min_penetration_atr ?? 0.08}x ATR`],
          ['Cửa sổ hồi Retest S/R Flip', `${flow.retest_window_bars ?? 16} nến ${flow.trigger_tf}`],
          ['Biên độ chạm Retest (Tol / Max Deep)', `+${flow.retest_tol_atr ?? 0.25}x / -${flow.max_penetration_atr ?? 0.60}x ATR`],
          ['Max Bounce Chase / EQH Tol', `${flow.max_chase_atr ?? 0.85}x / ${flow.eqh_tolerance_atr ?? 0.12}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isPoiStack ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Cấu trúc 3-Zone POI Stack', `${flow.ob_only ? 'Chỉ Strong OB' : 'Strong OB + FVG'} (Khiên FVG Mồi: ${bExp(flow.enable_fvg_inducement_shield ?? true)})`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Displacement / Max Chase / Max MSS', `${flow.displacement_mult}x / ${flow.max_chase_atr}x / ${flow.max_mss_body_atr}x ATR`],
          ['Retest Win / Swing Left / SL Buffer', `${flow.retest_window_bars} nến / ${flow.swing_left} nến / ${flow.buffer_atr_mult}x ATR`],
          ['Hủy vùng Trigger / Cuối tuần đòi MSS', `${bExp(flow.trigger_invalidation ?? false)} / ${bExp(flow.weekend_require_mss ?? false)}`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : isSilverBullet ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Mô hình ICT Silver Bullet', `Liquidity Raid -> Displacement FVG (>= ${flow.displacement_mult}x ATR)`],
          ['Cửa sổ ICT Killzone', sessSummary],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Max Chase / Max MSS Body', `${flow.max_chase_atr}x / ${flow.max_mss_body_atr}x ATR`],
          ['Swing Left / SL Buffer', `${flow.swing_left} nến / ${flow.buffer_atr_mult}x ATR`],
        ] : isIct2022 ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Mô hình 2022 ICT', `Quét thanh khoản ${flow.setup_tf} -> MSS + FVG ${flow.trigger_tf} (1 lệnh / vùng)`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Displacement / Max Chase / Max MSS', `${flow.displacement_mult}x / ${flow.max_chase_atr}x / ${flow.max_mss_body_atr}x ATR`],
          ['Swing Left / SL Buffer', `${flow.swing_left} nến / ${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ] : [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Cấu trúc vùng POI', isOte ? 'ICT OTE Fib 0.62–0.79 ∩ OB/FVG (1 lệnh / vùng)' : (isUnicorn ? `ICT Unicorn: Breaker Block ∩ FVG (${flow.setup_tf})` : `Breaker Order Block (${flow.setup_tf})`)],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Displacement / Max Chase / Max MSS', `${flow.displacement_mult}x / ${flow.max_chase_atr}x / ${flow.max_mss_body_atr}x ATR`],
          ['Zone TTL / Retest Win', `${flow.zone_ttl_bars} / ${flow.retest_window_bars} nến`],
          ['Swing Left / SL Buffer', `${flow.swing_left} nến / ${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', sessSummary],
        ],
      },
      {
        title: '3. Quản trị Rủi ro & Hằng số SL/TP',
        rows: [
          ['Rủi ro / Lệnh & Tối đa mở', `${c.trade_risk_pct ?? 2}% · ${c.max_open_per_flow ?? 1} lệnh / luồng`],
          ['Chế độ định giá TP', formatTpModeSummary(flow)],
          ['Tỷ lệ RR mục tiêu / Dời hòa vốn', `${flow.primary_rr}R / +${c.break_even_trigger_r ?? 1.2}R`],
          ['Khoảng trống cản OB 1H/4H', obRoomSummary],
          ['Giới hạn đệm SL thực tế', `${c.effective_buffer_cap_atr ?? 0.6}x ATR`],
          ['SL tối đa / Đuổi giá (ATR)', `${c.max_sl_atr ?? '-'}x / ${c.max_sl_chase_atr ?? '-'}x ATR`],
          ['Khoảng SL (Min cứng / Min / Max)', `${c.sl_abs_min_dist ?? '-'} / ${c.sl_min_dist ?? '-'} / ${c.sl_max_dist ?? '-'}`],
          ['Khoảng TP (Sàn / Trần)', `${c.tp_floor ?? '-'} / ${c.tp_ceiling ?? '-'}`],
        ],
      },
      {
        title: '4. Khiên & Môi trường Thực thi',
        rows: [
          ['Khiên chống bẫy giá', bExp(c.antitrap_shield)],
          ['Chặn tin đỏ', bExp(c.news_blackout)],
          ['Giờ rollover chết (VN)', fmtUtcHourRangeToVn(c.dead_rollover_utc || '21:00-00:29 UTC')],
          ['Phiên Mỹ (VN / hệ số SL)', `${fmtUtcHourRangeToVn(c.us_session_hours_utc || '14:00-21:00 UTC')} (${c.us_session_max_sl_mult ?? 1.25}x)`],
          ['MT5 Thật sẵn sàng', flow.live_available ? 'Sẵn sàng' : 'Chưa bật'],
          ['CSDL Mô phỏng', flow.db_path || '-'],
        ],
      },
    ]);

    renderTables(flow.open_positions || [], flow.history || [], async (pid) => {
      try {
        await apiJson(`/api/flows/${encodeURIComponent(flowId)}/positions/${encodeURIComponent(pid)}/close`, { method: 'POST' });
        setFeedback(`Đã đóng lệnh ${flowId} #${pid}.`);
        await fetchAll(true);
      } catch (e) { setFeedback(e.message, true); }
    }, flowId);
  }

  function renderMapPlan() {
    const card = document.getElementById('stageMapPlanCard');
    if (!card) return;
    const expFlow = (state.expFlows || []).find(f => f.flow_id === activeFlow);
    const isSweepFlow = Boolean(
      expFlow &&
      ['key_liquidity_sfp', 'sfp_sweep', 'liq_breakout', 'liq_flip_retest', 'ict_2022', 'silver_bullet'].includes(expFlow.poi_kind)
    );
    if (!isSweepFlow) {
      card.style.display = 'none';
      return;
    }
    card.style.display = '';
    const plan = state.mapPlan;
    const sp = plan?.symbol_plan;
    if (!plan || !sp || String(plan.symbol || '').toUpperCase() !== String(activeSymbol).toUpperCase()) {
      card.innerHTML = `<div class="card-header"><h3 class="card-title" style="font-size:14.5px;">🗺️ Bản đồ thanh khoản · ${esc(activeSymbol)}</h3></div><div class="empty">Đang tải bản đồ thanh khoản...</div>`;
      return;
    }

    const ps = state.paperStatus || {};
    const curSym = (state.symbols || []).find(s => isActiveSym(s.symbol));
    const bidVal = isActiveSym(ps.selected_symbol) ? ps.bid : curSym?.bid;
    const livePx = bidVal != null && Number.isFinite(Number(bidVal)) ? Number(bidVal) : (sp.last_price != null ? Number(sp.last_price) : null);
    const pxDec = priceDecimalsForSymbol(activeSymbol);

    const dr = sp.dealing_range_4h || {};
    const drHtml = (dr.low != null && dr.high != null)
      ? `<span class="pill">Biên độ giao dịch (${esc(String(dr.macro_tf || '4H').toUpperCase())}/${esc(String(dr.setup_tf || '1H').toUpperCase())}): ${fmtNum(dr.low, pxDec)} – ${fmtNum(dr.high, pxDec)} | Cân bằng: ${fmtNum(dr.equilibrium, pxDec)}</span>`
      : '';

    const kls = (sp.key_levels || []).filter(kl => kl && kl.enabled !== false);
    kls.sort((a, b) => Number(b.price || 0) - Number(a.price || 0));

    let rowsHtml = '';
    let insertedMarker = false;
    for (const kl of kls) {
      const px = Number(kl.price || 0);
      if (!insertedMarker && livePx != null && px <= livePx) {
        rowsHtml += `<tr style="background:rgba(79,70,229,0.28);"><td colspan="5" style="text-align:center;color:#e0e7ff;font-weight:700;">📍 Giá hiện tại: ${fmtNum(livePx, pxDec)} (BSL phía trên · SSL phía dưới)</td></tr>`;
        insertedMarker = true;
      }
      const isSell = String(kl.side || '').toLowerCase() === 'sell';
      const dist = livePx != null ? (px - livePx) : null;
      const distStr = dist != null ? `${dist >= 0 ? '+' : ''}${fmtNum(dist, pxDec)}` : '-';
      rowsHtml += `
        <tr>
          <td><span class="badge ${isSell ? 'sell' : 'buy'}">${isSell ? 'BSL (SELL)' : 'SSL (BUY)'}</span></td>
          <td style="font-weight:700;">${fmtNum(px, pxDec)}</td>
          <td style="color:var(--muted);">${distStr}</td>
          <td>${fmtNum(kl.base_score ?? 0, 2)}đ</td>
          <td>${esc(kl.label || kl.kind)} <span style="color:var(--muted);font-size:11px;">(${esc(kl.source_tf || '-')})</span></td>
        </tr>
      `;
    }
    if (!insertedMarker && livePx != null && kls.length > 0) {
      rowsHtml += `<tr style="background:rgba(79,70,229,0.28);"><td colspan="5" style="text-align:center;color:#e0e7ff;font-weight:700;">📍 Giá hiện tại: ${fmtNum(livePx, pxDec)}</td></tr>`;
    }

    const azs = (sp.avoid_zones || []).filter(az => az && az.enabled !== false);
    const azHtml = azs.length > 0
      ? `<div style="margin-top:10px;display:flex;flex-wrap:wrap;gap:6px;">${azs.map(az => `<span class="pill" style="border-color:rgba(245,158,11,0.45);color:#fbbf24;">⚠️ Vùng cần tránh: ${fmtNum(az.lower, pxDec)}–${fmtNum(az.upper, pxDec)} (tối thiểu ${esc(az.min_pool_score)}đ) · ${esc(az.reason || '')}</span>`).join('')}</div>`
      : '';

    const activeNews = (plan.news_blackout_windows || []).filter(w => w.active_now);
    const newsHtml = activeNews.length > 0
      ? `<div style="margin-top:8px;display:flex;flex-wrap:wrap;gap:6px;">${activeNews.map(w => `<span class="pill" style="border-color:rgba(239,68,68,0.45);color:#fca5a5;">📰 Chặn tin đỏ: ${esc(w.title)} (${esc(w.start_vn)}–${esc(w.end_vn)})</span>`).join('')}</div>`
      : '';

    card.innerHTML = `
      <div class="card-header">
        <h3 class="card-title" style="font-size:14.5px;">🗺️ Bản đồ thanh khoản · ${esc(activeSymbol)} (${kls.length} mốc quan trọng)</h3>
        ${drHtml}
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Chiều</th><th>Mức giá</th><th>Cách giá</th><th>Điểm</th><th>Nhãn &amp; Khung</th></tr>
          </thead>
          <tbody>
            ${rowsHtml || '<tr><td colspan="5" class="empty">Chưa có mốc thanh khoản nào trên bản đồ.</td></tr>'}
          </tbody>
        </table>
      </div>
      ${azHtml}
      ${newsHtml}
    `;
  }

  function showBossCompletionToast(r) {
    const container = document.getElementById('bossToastContainer');
    if (!container || !r) return;
    const rv = r.review || {};
    const stp = rv.setup || {};
    const ex = r.execution || {};
    const isErr = r.status === 'error';
    const isEnter = !isErr && String(rv.decision || '').toUpperCase() === 'ENTER_NOW';
    const decTxt = isErr ? 'LỖI CLI' : decisionLabel(rv.decision);
    const scoreTxt = isErr ? '' : ` • ${rv.total_score ?? 0}/100`;
    const execBadge = ex.executed
      ? `<div style="color:#4ade80;font-weight:700;margin-top:4px;">🚀 Boss đã vào lệnh ${esc(String(ex.mode || '').toUpperCase())}: ${esc(sideLabel(ex.side))} @ ${esc(ex.entry_price)}</div>`
      : '';
    const summaryRaw = isErr
      ? String(r.error || 'Lỗi khi gọi agy CLI')
      : String(stp.setup_reason || rv.strongest_reason_against || '');
    const summaryClip = summaryRaw.length > 135 ? `${summaryRaw.slice(0, 132)}...` : summaryRaw;

    const toast = document.createElement('div');
    toast.className = `boss-toast${isEnter ? ' is-enter' : (isErr ? ' is-err' : '')}`;
    toast.innerHTML = `
      <div class="boss-toast-head">
        <span>👑 Boss chấm xong ${esc(r.flow_id || 'BOSS')} · ${esc(r.symbol || '')}</span>
        <button type="button" class="boss-toast-close" aria-label="Đóng">✕</button>
      </div>
      <div><strong>${esc(decTxt)}${esc(scoreTxt)}</strong></div>
      ${execBadge}
      ${summaryClip ? `<div class="muted" style="margin-top:4px;line-height:1.35;">${esc(summaryClip)}</div>` : ''}
      <div style="margin-top:8px;display:flex;gap:8px;justify-content:flex-end;">
        <button type="button" class="btn boss" style="padding:4px 10px;font-size:11.5px;" data-role="view-boss">👑 Xem chi tiết trên Boss</button>
      </div>
    `;
    const removeToast = () => {
      if (toast.parentElement) toast.remove();
    };
    const closeBtn = toast.querySelector('.boss-toast-close');
    if (closeBtn) closeBtn.addEventListener('click', removeToast);
    const viewBtn = toast.querySelector('[data-role="view-boss"]');
    if (viewBtn) {
      viewBtn.addEventListener('click', () => {
        removeToast();
        openBossReviewsTab();
      });
    }
    container.appendChild(toast);
    while (container.children.length > 3) {
      container.firstElementChild.remove();
    }
    setTimeout(removeToast, 15000);
  }

  function showBossCloseCompletionToast(r) {
    const container = document.getElementById('bossToastContainer');
    if (!container || !r) return;
    const ex = r.execution || {};
    const isErr = r.status === 'error';
    const isClose = !isErr && String(r.decision || '').toUpperCase() === 'CLOSE_NOW';
    const decTxt = isErr ? 'LỖI CLI' : decisionLabel(r.decision);
    const scoreTxt = isErr ? '' : ` • ${r.close_confidence_score ?? 0}/100`;
    const execBadge = ex.closed
      ? `<div style="color:#4ade80;font-weight:700;margin-top:4px;">✅ Đã đóng ${esc(String(ex.mode || '').toUpperCase())} @ ${esc(ex.exit_price)} (P&amp;L: ${fmtNum(ex.realized_pnl, 2)}) &amp; lưu nhật ký</div>`
      : (ex.pending_confirmation ? `<div style="color:#fde68a;font-weight:700;margin-top:4px;">⚠️ AI đề xuất ĐÓNG — đang chờ bạn bấm xác nhận</div>` : '');
    const summaryRaw = isErr
      ? String(r.error || 'Lỗi khi gọi agy CLI')
      : String(r.close_reason || r.hold_reason || '');
    const summaryClip = summaryRaw.length > 145 ? `${summaryRaw.slice(0, 142)}...` : summaryRaw;

    const toast = document.createElement('div');
    toast.className = `boss-toast${isClose ? ' is-enter' : (isErr ? ' is-err' : '')}`;
    toast.innerHTML = `
      <div class="boss-toast-head">
        <span>🤖 AGY đánh giá đóng ${esc(r.flow_id || '')} #${esc(r.position_id || '')} · ${esc(r.symbol || '')}</span>
        <button type="button" class="boss-toast-close" aria-label="Đóng">✕</button>
      </div>
      <div><strong>${esc(decTxt)}${esc(scoreTxt)}</strong></div>
      ${execBadge}
      ${summaryClip ? `<div class="muted" style="margin-top:4px;line-height:1.35;">${esc(summaryClip)}</div>` : ''}
      <div style="margin-top:8px;display:flex;gap:8px;justify-content:flex-end;">
        ${ex.pending_confirmation && r.review_id ? `<button type="button" class="btn danger" style="padding:4px 10px;font-size:11.5px;" data-role="exec-ai-close">⚡ Đóng theo AI</button>` : ''}
        <button type="button" class="btn boss" style="padding:4px 10px;font-size:11.5px;" data-role="view-boss">🤖 Xem nhật ký AI</button>
      </div>
    `;
    const removeToast = () => {
      if (toast.parentElement) toast.remove();
    };
    const closeBtn = toast.querySelector('.boss-toast-close');
    if (closeBtn) closeBtn.addEventListener('click', removeToast);
    const execBtn = toast.querySelector('[data-role="exec-ai-close"]');
    if (execBtn) {
      execBtn.addEventListener('click', () => {
        removeToast();
        executeConfirmedAiClose(r.review_id);
      });
    }
    const viewBtn = toast.querySelector('[data-role="view-boss"]');
    if (viewBtn) {
      viewBtn.addEventListener('click', () => {
        removeToast();
        openBossReviewsTab();
      });
    }
    container.appendChild(toast);
    while (container.children.length > 3) {
      container.firstElementChild.remove();
    }
    setTimeout(removeToast, 16000);
  }

  function observeBossReviewCompletions(bs) {
    if (!bs) return;
    if (Array.isArray(bs.recent_reviews)) {
      const keyOf = (r) => `${r.signal_id || ''}|${r.reviewed_at || ''}`;
      if (!state.bossReviewsInitialized) {
        for (const r of bs.recent_reviews) {
          if (r) state.seenBossReviewKeys.add(keyOf(r));
        }
        state.bossReviewsInitialized = true;
      } else {
        const newlyDone = [];
        for (const r of bs.recent_reviews) {
          if (!r) continue;
          const k = keyOf(r);
          if (!state.seenBossReviewKeys.has(k)) {
            state.seenBossReviewKeys.add(k);
            newlyDone.push(r);
          }
        }
        for (const r of newlyDone.reverse()) {
          showBossCompletionToast(r);
        }
      }
    }

    if (Array.isArray(bs.recent_close_reviews)) {
      const cKeyOf = (r) => `${r.review_id || ''}|${r.reviewed_at || ''}|${Boolean(r.execution?.closed)}`;
      if (!state.bossCloseReviewsInitialized) {
        for (const r of bs.recent_close_reviews) {
          if (r) state.seenBossCloseReviewKeys.add(cKeyOf(r));
        }
        state.bossCloseReviewsInitialized = true;
      } else {
        const newlyClosedDone = [];
        for (const r of bs.recent_close_reviews) {
          if (!r) continue;
          const ck = cKeyOf(r);
          if (!state.seenBossCloseReviewKeys.has(ck)) {
            state.seenBossCloseReviewKeys.add(ck);
            newlyClosedDone.push(r);
          }
        }
        for (const r of newlyClosedDone.reverse()) {
          showBossCloseCompletionToast(r);
        }
        if (newlyClosedDone.some(r => r.execution && r.execution.closed)) {
          fetchAll(false);
        }
      }
    }
  }

  function updateBossTabBadgeText() {
    const bs = state.bossStatus;
    const bossBadge = document.getElementById('bossTabBadge');
    if (!bossBadge || !bs) return;
    if (!bs.enabled) {
      bossBadge.textContent = '(TẮT)';
      return;
    }
    const delta = getBossDeltaSec();
    const actList = getActiveBossJobs(bs);
    const pending = Array.isArray(bs.pending_jobs) ? bs.pending_jobs : [];
    if (actList.length > 0) {
      const act = actList[0];
      const sec = Math.max(0, Number(act.elapsed_seconds || 0) + delta);
      const lbl = actList.length > 1
        ? `${actList.length} tác vụ (${actList.map(a => a.origin_flow_id || a.flow_id || 'AI').join(', ')})`
        : (act.origin_flow_id || act.flow_id || 'AI');
      const qExtra = pending.length > 0 ? ` +${pending.length} chờ` : '';
      bossBadge.textContent = `(⏳ Đang chấm ${lbl} • ${sec}s${qExtra})`;
      bossBadge.style.color = '#fde68a';
      return;
    }
    if (pending.length > 0) {
      bossBadge.textContent = `(🕒 ${pending.length} đang chờ)`;
      bossBadge.style.color = '#c7d2fe';
      return;
    }
    bossBadge.style.color = '';
    const mLabel = bs.live_mode ? 'THẬT' : 'MÔ PHỎNG';
    bossBadge.textContent = `(${mLabel} • ${bs.executed_count || 0}/${bs.processed_count || 0})`;
  }

  function renderBossStage(forceConfig = false) {
    const bs = state.bossStatus;
    updateBossTabBadgeText();
    const flowTabsEl = document.getElementById('flowTabs');
    const flowStageEl = document.getElementById('flowStage');
    const bossStageEl = document.getElementById('bossStage');
    const isBoss = activeSymbol === 'BOSS';
    if (flowTabsEl) flowTabsEl.style.display = isBoss ? 'none' : '';
    if (flowStageEl) flowStageEl.style.display = isBoss ? 'none' : '';
    if (bossStageEl) bossStageEl.style.display = isBoss ? '' : 'none';
    if (!isBoss || !bs) return;

    const delta = getBossDeltaSec();
    const actList = getActiveBossJobs(bs);
    const pendingJobs = Array.isArray(bs.pending_jobs) ? bs.pending_jobs : [];
    const workerBadge = document.getElementById('bossWorkerBadge');
    if (workerBadge) {
      if (actList.length > 0) {
        const itemsHtml = actList.map(aj => {
          const runSec = Math.max(0, Number(aj.elapsed_seconds || 0) + delta);
          return `${esc(aj.flow_id || aj.origin_flow_id || 'AI')} (<span class="boss-live-timer" data-base-sec="${Number(aj.elapsed_seconds || 0)}">${runSec}</span>s)`;
        }).join(' · ');
        workerBadge.innerHTML = `<span class="boss-spinner"></span> Đang chấm ${itemsHtml}${pendingJobs.length ? ` · +${pendingJobs.length} chờ` : ''}`;
        workerBadge.className = 'pill live';
      } else {
        workerBadge.textContent = bs.worker_alive ? 'Tiến trình: Sẵn sàng' : 'Tiến trình: Đã dừng';
        workerBadge.className = `pill ${bs.worker_alive ? 'ok' : ''}`;
      }
    }

    const ps = bs.paper_summary || {};
    const pf = bs.performance || {};
    const bossCcy = ps.account_currency || (state.paperStatus || {}).account_currency || 'USC';
    const kpiEl = document.getElementById('bossKpis');
    if (kpiEl) {
      kpiEl.innerHTML = `
        <div class="kpi"><div class="kpi-label">Chế độ Boss</div><div class="kpi-value">${bs.live_mode ? 'MT5 THẬT' : 'MÔ PHỎNG'}</div></div>
        <div class="kpi"><div class="kpi-label">Đã chấm / Trùng lặp</div><div class="kpi-value">${Number(bs.processed_count || 0)} / ${Number(bs.deduped_count || 0)}</div></div>
        <div class="kpi"><div class="kpi-label">Boss đã vào lệnh</div><div class="kpi-value">${Number(bs.executed_count || 0)}</div></div>
        <div class="kpi"><div class="kpi-label">Đang rình (Chờ điểm vào)</div><div class="kpi-value">${(bs.watch_symbols || []).length}</div></div>
        <div class="kpi"><div class="kpi-label">Vốn mô phỏng Boss</div><div class="kpi-value">${ps.balance != null ? fmtNum(ps.balance, 2) + ' ' + esc(bossCcy) : '-'}</div></div>
      `;
    }

    const perfKpiEl = document.getElementById('bossPerfKpis');
    if (perfKpiEl) {
      const b75 = (pf.score_buckets || {})['75_84'] || { trades: 0, wins: 0, net_pnl: 0 };
      const b85 = (pf.score_buckets || {})['85_100'] || { trades: 0, wins: 0, net_pnl: 0 };
      perfKpiEl.innerHTML = `
        <div class="kpi"><div class="kpi-label">Lệnh đã đóng</div><div class="kpi-value">${Number(pf.closed_count || 0)} (${Number(pf.wins || 0)}T/${Number(pf.losses || 0)}B)</div></div>
        <div class="kpi"><div class="kpi-label">Tỷ lệ thắng / PF</div><div class="kpi-value">${esc(pf.winrate_pct || 0)}% / ${esc(pf.profit_factor || 0)}</div></div>
        <div class="kpi"><div class="kpi-label">Lãi/Lỗ ròng</div><div class="kpi-value">${fmtNum(pf.net_pnl || 0, 2)} ${esc(bossCcy)}</div></div>
        <div class="kpi"><div class="kpi-label">Dải 75–84đ</div><div class="kpi-value">${Number(b75.trades || 0)} lệnh (${fmtNum(b75.net_pnl, 2)})</div></div>
        <div class="kpi"><div class="kpi-label">Dải 85–100đ</div><div class="kpi-value">${Number(b85.trades || 0)} lệnh (${fmtNum(b85.net_pnl, 2)})</div></div>
      `;
    }

    if (forceConfig || !state.bossConfigSynced) {
      state.bossConfigSynced = true;
      const setVal = (id, v) => { const el = document.getElementById(id); if (el) el.value = String(v); };
      setVal('bossCfgEnabled', Boolean(bs.enabled));
      setVal('bossCfgExecute', Boolean(bs.execute_entries));
      setVal('bossCfgAutoClose', Boolean(bs.auto_execute_closes ?? true));
      setVal('bossCfgMinCloseScore', bs.min_close_score ?? 70);
      setVal('bossCfgLive', Boolean(bs.live_mode));
      setVal('bossCfgMinScore', bs.min_score ?? 75);
      setVal('bossCfgModel', bs.model || 'gemini-4-neon');
      setVal('bossCfgEffort', bs.effort ?? 'medium');
      setVal('bossCfgTelegram', Boolean(bs.notify_telegram));
      setVal('bossCfgCooldown', bs.cooldown_seconds ?? 300);
      setVal('bossCfgMaxOpen', bs.max_open_per_symbol ?? 1);
      setVal('bossCfgBE', Boolean(bs.enable_break_even));
      setVal('bossCfgWatchBars', bs.watch_wait_bars ?? 4);
      setVal('bossCfgExtPos', Boolean(bs.enable_external_positioning ?? true));
    }

    const histList = pf.recent_history || [];
    const histBody = document.getElementById('bossHistoryBody');
    if (histBody) {
      histBody.innerHTML = histList.length
        ? histList.map(h => {
            const hDec = priceDecimalsForSymbol(h.symbol);
            return `<tr>
              <td><code>${esc(h.position_id)}</code></td>
              <td><strong>${esc(h.symbol)}</strong></td>
              <td style="font-family:var(--font-mono); font-size:12px;">${esc(fmtTimeVn(h.opened_at_msc))}</td>
              <td style="font-family:var(--font-mono); font-size:12px;">${esc(fmtTimeVn(h.closed_at_msc))}</td>
              <td>${esc(sideLabel(h.side))}</td>
              <td>${fmtNum(h.entry_price, hDec)}</td>
              <td>${fmtNum(h.exit_price, hDec)}</td>
              <td>${formatCloseReasonHtml(h)}</td>
              <td>${h.ai_score != null ? esc(h.ai_score) : '-'}</td>
              <td style="color:${Number(h.realized_pnl) >= 0 ? '#4ade80' : '#f87171'};font-weight:700;">${fmtNum(h.realized_pnl, 2)}</td>
            </tr>`;
          }).join('')
        : '<tr><td colspan="10" class="empty">Boss chưa có lệnh nào đã đóng.</td></tr>';
    }

    const openList = Array.isArray(bs.boss_open_positions) ? bs.boss_open_positions : (ps.open_positions || []);
    const openCntEl = document.getElementById('bossOpenCount');
    if (openCntEl) openCntEl.textContent = String(openList.length);
    const openBody = document.getElementById('bossOpenBody');
    if (openBody) {
      openBody.innerHTML = openList.length
        ? openList.map(p => {
            const pMode = String(p.mode || 'paper').toLowerCase();
            const pDec = priceDecimalsForSymbol(p.symbol);
            const cJob = getInflightCloseJobForPosition('BOSS', p.position_id);
            const aiBtnHtml = cJob
              ? (cJob.state === 'running'
                ? `<button type="button" class="btn boss is-running boss-ai-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}" data-mode="${esc(pMode)}">⏳ AI chấm (<span class="boss-live-timer" data-base-sec="${Number(cJob.elapsed_seconds || 0)}">${cJob.live_seconds}</span>s)</button>`
                : `<button type="button" class="btn boss is-queued boss-ai-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}" data-mode="${esc(pMode)}">🕒 Chờ AI (#${esc(cJob.position)})</button>`)
              : `<button type="button" class="btn boss boss-ai-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}" data-mode="${esc(pMode)}">🤖 AI Đánh giá đóng</button>`;
            return `<tr>
              <td><code>${esc(p.position_id)}</code></td>
              <td>${pMode === 'live' ? '<span class="tag-live">THẬT</span>' : '<span class="muted">MÔ PHỎNG</span>'}</td>
              <td><strong>${esc(p.symbol)}</strong></td>
              <td>${esc(sideLabel(p.side))}</td>
              <td>${fmtNum(p.volume, 2)}</td>
              <td>${fmtNum(p.entry_price, pDec)}</td>
              <td>${fmtNum(p.stop_loss, pDec)}</td>
              <td>${fmtNum(p.take_profit, pDec)}</td>
              <td>
                <div style="display:flex;gap:6px;flex-wrap:wrap;">
                  ${aiBtnHtml}
                  <button type="button" class="btn danger boss-manual-close-btn" style="padding:4px 9px;font-size:11.5px;" data-pid="${esc(p.position_id)}" data-mode="${esc(pMode)}">Đóng lệnh</button>
                </div>
              </td>
            </tr>`;
          }).join('')
        : '<tr><td colspan="9" class="empty">Boss chưa có vị thế nào đang mở.</td></tr>';
      openBody.querySelectorAll('.boss-ai-close-btn').forEach(btn => {
        btn.addEventListener('click', () => triggerPositionCloseEvaluation('BOSS', btn.dataset.pid, btn.dataset.mode, btn));
      });
      openBody.querySelectorAll('.boss-manual-close-btn').forEach(btn => {
        btn.addEventListener('click', async () => {
          try {
            await apiJson(`/api/boss/positions/${encodeURIComponent(btn.dataset.pid)}/close`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ mode: btn.dataset.mode }),
            });
            const fb = document.getElementById('bossFeedback');
            if (fb) fb.innerHTML = `<span style="color:#4ade80;">✅ Đã đóng vị thế Boss #${esc(btn.dataset.pid)}.</span>`;
            await fetchAll(true);
          } catch (err) {
            const fb = document.getElementById('bossFeedback');
            if (fb) fb.innerHTML = `<span style="color:#f87171;">⚠️ ${esc(err.message || err)}</span>`;
          }
        });
      });
    }

    const closeRevBody = document.getElementById('bossCloseReviewsBody');
    if (closeRevBody) {
      const closeInflightHtml = [];
      for (const aj of actList) {
        if (!aj || aj.job_kind !== 'close_review') continue;
        const runSec = Math.max(0, Number(aj.elapsed_seconds || 0) + delta);
        closeInflightHtml.push(`<tr class="boss-inflight-row is-running">
          <td style="white-space:nowrap;color:#fde68a;font-weight:700;">⏳ Đang chạy (<span class="boss-live-timer" data-base-sec="${Number(aj.elapsed_seconds || 0)}">${runSec}</span>s)</td>
          <td><strong>${esc(aj.origin_flow_id || '')}</strong> #<code>${esc(aj.position_id || '')}</code> <span class="muted">(${esc(String(aj.mode || '').toUpperCase())})</span></td>
          <td><strong>${esc(aj.symbol || '')}</strong></td>
          <td><span class="boss-live-pill running"><span class="boss-spinner"></span> AGY ĐANG ĐÁNH GIÁ...</span></td>
          <td class="muted">...</td>
          <td><span class="muted">Đang gọi agy CLI</span></td>
          <td style="color:#fef3c7;">Đang phân tích cấu trúc, MFE/MAE &amp; tường cản TP trên <code>${esc(bs.model || 'gemini-4-neon')}</code>...</td>
        </tr>`);
      }
      for (const pj of pendingJobs) {
        if (!pj || pj.job_kind !== 'close_review') continue;
        const wSec = Math.max(0, Number(pj.wait_seconds || 0) + delta);
        closeInflightHtml.push(`<tr class="boss-inflight-row is-queued">
          <td style="white-space:nowrap;color:#c7d2fe;font-weight:600;">🕒 Chờ #${esc(pj.position)} (<span class="boss-live-timer" data-base-sec="${Number(pj.wait_seconds || 0)}">${wSec}</span>s)</td>
          <td><strong>${esc(pj.origin_flow_id || '')}</strong> #<code>${esc(pj.position_id || '')}</code> <span class="muted">(${esc(String(pj.mode || '').toUpperCase())})</span></td>
          <td><strong>${esc(pj.symbol || '')}</strong></td>
          <td><span class="boss-live-pill queued">🕒 ĐANG XẾP HÀNG (#${esc(pj.position)})</span></td>
          <td class="muted">-</td>
          <td><button type="button" class="btn danger boss-cancel-job-btn" style="padding:4px 9px;font-size:11.5px;" data-job-id="${esc(pj.job_id)}" data-flow-lbl="${esc(pj.flow_id || '')}">✖ Hủy chờ</button></td>
          <td class="muted">Sẽ tự động lấy báo giá bid/ask &amp; nến đóng mới nhất khi bắt đầu đánh giá.</td>
        </tr>`);
      }
      const closeReviews = Array.isArray(bs.recent_close_reviews) ? bs.recent_close_reviews : [];
      const closeTotal = closeReviews.length;
      const closeVisibleList = state.bossCloseReviewsExpanded
        ? closeReviews
        : closeReviews.slice(0, BOSS_JOURNAL_DEFAULT_LIMIT);
      const closeWrap = document.getElementById('bossCloseReviewsWrap');
      const closeMeta = document.getElementById('bossCloseReviewsMeta');
      const closeExpandBtn = document.getElementById('bossCloseReviewsExpandBtn');
      const closeToggleBtn = document.getElementById('bossCloseReviewsToggleBtn');
      if (closeWrap) closeWrap.style.display = state.bossCloseReviewsCollapsed ? 'none' : '';
      if (closeToggleBtn) {
        closeToggleBtn.textContent = state.bossCloseReviewsCollapsed ? '👁️ Hiện bảng' : '🙈 Ẩn bảng';
      }
      if (closeMeta) {
        const inflightTxt = closeInflightHtml.length ? ` · ⏳ ${closeInflightHtml.length} đang chạy` : '';
        if (state.bossCloseReviewsCollapsed) {
          closeMeta.textContent = `Đang ẩn (${closeTotal} dòng${inflightTxt})`;
        } else if (closeTotal > closeVisibleList.length) {
          closeMeta.textContent = `Hiện ${closeVisibleList.length}/${closeTotal} dòng mới nhất${inflightTxt}`;
        } else {
          closeMeta.textContent = `${closeTotal} dòng${inflightTxt}`;
        }
      }
      if (closeExpandBtn) {
        if (!state.bossCloseReviewsCollapsed && closeTotal > BOSS_JOURNAL_DEFAULT_LIMIT) {
          closeExpandBtn.style.display = '';
          closeExpandBtn.textContent = state.bossCloseReviewsExpanded
            ? `Thu gọn (${BOSS_JOURNAL_DEFAULT_LIMIT})`
            : `Xem tất cả (${closeTotal})`;
        } else {
          closeExpandBtn.style.display = 'none';
        }
      }
      const closeDoneHtml = closeVisibleList.map(r => {
        const ex = r.execution || {};
        const isErr = r.status === 'error';
        const dec = isErr ? 'LỖI' : decisionLabel(r.decision);
        const codeTag = !isErr && r.close_reason_code
          ? ` <span class="pill" style="font-size:10.5px;padding:1px 6px;">${esc(r.close_reason_code)}</span>`
          : '';
        const scoreTxt = isErr ? '-' : `${r.close_confidence_score ?? 0}/100`;
        const rDec = priceDecimalsForSymbol(r.symbol);
        let execCell = `<span class="muted">${esc(ex.reason || 'Giữ vị thế')}</span>`;
        if (ex.closed) {
          execCell = `<span style="color:#4ade80;font-weight:700;">ĐÃ ĐÓNG (${esc(String(ex.mode || r.mode || '').toUpperCase())})</span><div class="muted" style="font-size:11px;">Exit: ${ex.exit_price != null ? fmtNum(ex.exit_price, rDec) : '-'} · P&amp;L: ${fmtNum(ex.realized_pnl, 2)}</div>`;
        } else if (ex.pending_confirmation && r.review_id) {
          execCell = `<button type="button" class="btn danger boss-exec-close-rev-btn" style="padding:4px 9px;font-size:11.5px;" data-rev-id="${esc(r.review_id)}">⚡ Đóng &amp; Ghi nhật ký</button>`;
        }
        const reasonTxt = isErr ? (r.error || '') : (r.close_reason || r.hold_reason || '');
        const tStr = fmtDateTimeVn(r.reviewed_at);
        const cType = String(r.same_symbol_conflict_type || 'NONE');
        let conflictBadge = '';
        if (cType === 'OPPOSING_SAME_TIER') {
          conflictBadge = ' <span class="pill" style="font-size:10px;padding:1px 6px;border-color:rgba(248,113,113,0.65);color:#fca5a5;">⚔️ Ngược cùng khung</span>';
        } else if (cType === 'OPPOSING_MULTI_TF_HEDGE') {
          conflictBadge = ' <span class="pill" style="font-size:10px;padding:1px 6px;border-color:rgba(251,191,36,0.6);color:#fde68a;">🔀 Ngược đa khung</span>';
        } else if (cType === 'SAME_SIDE_STACK') {
          conflictBadge = ' <span class="pill" style="font-size:10px;padding:1px 6px;border-color:rgba(96,165,250,0.6);color:#bfdbfe;">📚 Chồng cùng chiều</span>';
        }
        return `<tr>
          <td style="white-space:nowrap;">${esc(tStr)}</td>
          <td><strong>${esc(r.flow_id || '')}</strong> #<code>${esc(r.position_id || '')}</code> <span class="muted">(${esc(String(r.mode || '').toUpperCase())})</span>${conflictBadge}</td>
          <td><strong>${esc(r.symbol || '')}</strong> ${esc(sideLabel(r.side || '-'))}</td>
          <td><strong style="color:${String(r.decision || '').toUpperCase() === 'CLOSE_NOW' ? '#fca5a5' : '#93c5fd'};">${esc(dec)}</strong>${codeTag}</td>
          <td>${esc(scoreTxt)}</td>
          <td>${execCell}</td>
          <td>${esc(reasonTxt)}</td>
        </tr>`;
      });
      const mergedCloseRows = [...closeInflightHtml, ...closeDoneHtml];
      closeRevBody.innerHTML = mergedCloseRows.length
        ? mergedCloseRows.join('')
        : '<tr><td colspan="7" class="empty">Chưa có vị thế mở nào được gửi sang agy đánh giá đóng lệnh.</td></tr>';
      closeRevBody.querySelectorAll('.boss-cancel-job-btn').forEach(btn => {
        btn.addEventListener('click', () => cancelBossQueuedJob(btn.dataset.jobId, btn.dataset.flowLbl));
      });
      closeRevBody.querySelectorAll('.boss-exec-close-rev-btn').forEach(btn => {
        btn.addEventListener('click', () => executeConfirmedAiClose(btn.dataset.revId, btn));
      });
    }

    const reviews = bs.recent_reviews || [];
    const revBody = document.getElementById('bossReviewsBody');
    if (revBody) {
      const inflightRowsHtml = [];
      for (const aj of actList) {
        if (!aj || aj.job_kind === 'close_review') continue;
        const runSec = Math.max(0, Number(aj.elapsed_seconds || 0) + delta);
        const tfHint = [aj.ltf_tf, aj.mtf_tf, aj.htf_tf].filter(Boolean).join('/');
        inflightRowsHtml.push(`<tr class="boss-inflight-row is-running">
          <td style="white-space:nowrap;color:#fde68a;font-weight:700;">⏳ Đang chạy (<span class="boss-live-timer" data-base-sec="${Number(aj.elapsed_seconds || 0)}">${runSec}</span>s)</td>
          <td><strong>${esc(aj.flow_id || '')}</strong> <span class="muted">(${esc(String(aj.mode || '').toUpperCase())})</span></td>
          <td><strong>${esc(aj.symbol || '')}</strong> <span class="muted">${tfHint ? esc(tfHint) : '-'}</span></td>
          <td><span class="boss-live-pill running"><span class="boss-spinner"></span> AI ĐANG PHÂN TÍCH...</span></td>
          <td class="muted">...</td>
          <td><span class="muted">Đang gọi agy CLI</span></td>
          <td style="color:#fef3c7;">Đang chấm cấu trúc đa khung trên mô hình <code>${esc(bs.model || 'gemini-4-neon')}${bs.effort ? ` (${esc(bs.effort)})` : ''}</code>...</td>
        </tr>`);
      }
      for (const pj of pendingJobs) {
        if (pj && pj.job_kind === 'close_review') continue;
        const wSec = Math.max(0, Number(pj.wait_seconds || 0) + delta);
        const tfHint = [pj.ltf_tf, pj.mtf_tf, pj.htf_tf].filter(Boolean).join('/');
        inflightRowsHtml.push(`<tr class="boss-inflight-row is-queued">
          <td style="white-space:nowrap;color:#c7d2fe;font-weight:600;">🕒 Chờ #${esc(pj.position)} (<span class="boss-live-timer" data-base-sec="${Number(pj.wait_seconds || 0)}">${wSec}</span>s)</td>
          <td><strong>${esc(pj.flow_id || '')}</strong> <span class="muted">(${esc(String(pj.mode || '').toUpperCase())})</span></td>
          <td><strong>${esc(pj.symbol || '')}</strong> <span class="muted">${tfHint ? esc(tfHint) : '-'}</span></td>
          <td><span class="boss-live-pill queued">🕒 ĐANG XẾP HÀNG (#${esc(pj.position)})</span></td>
          <td class="muted">-</td>
          <td><button type="button" class="btn danger boss-cancel-job-btn" style="padding:4px 9px;font-size:11.5px;" data-job-id="${esc(pj.job_id)}" data-flow-lbl="${esc(pj.flow_id || '')}">✖ Hủy chờ</button></td>
          <td class="muted">Sẽ tự động lấy lại giá bid/ask &amp; nến đóng mới nhất ngay giây bắt đầu tới lượt chấm.</td>
        </tr>`);
      }
      const reviewsTotal = reviews.length;
      const reviewsVisibleList = state.bossReviewsExpanded
        ? reviews
        : reviews.slice(0, BOSS_JOURNAL_DEFAULT_LIMIT);
      const revWrap = document.getElementById('bossReviewsWrap');
      const revMeta = document.getElementById('bossReviewsMeta');
      const revExpandBtn = document.getElementById('bossReviewsExpandBtn');
      const revToggleBtn = document.getElementById('bossReviewsToggleBtn');
      if (revWrap) revWrap.style.display = state.bossReviewsCollapsed ? 'none' : '';
      if (revToggleBtn) {
        revToggleBtn.textContent = state.bossReviewsCollapsed ? '👁️ Hiện bảng' : '🙈 Ẩn bảng';
      }
      if (revMeta) {
        const inflightTxt = inflightRowsHtml.length ? ` · ⏳ ${inflightRowsHtml.length} đang chạy` : '';
        if (state.bossReviewsCollapsed) {
          revMeta.textContent = `Đang ẩn (${reviewsTotal} dòng${inflightTxt})`;
        } else if (reviewsTotal > reviewsVisibleList.length) {
          revMeta.textContent = `Hiện ${reviewsVisibleList.length}/${reviewsTotal} dòng mới nhất${inflightTxt}`;
        } else {
          revMeta.textContent = `${reviewsTotal} dòng${inflightTxt}`;
        }
      }
      if (revExpandBtn) {
        if (!state.bossReviewsCollapsed && reviewsTotal > BOSS_JOURNAL_DEFAULT_LIMIT) {
          revExpandBtn.style.display = '';
          revExpandBtn.textContent = state.bossReviewsExpanded
            ? `Thu gọn (${BOSS_JOURNAL_DEFAULT_LIMIT})`
            : `Xem tất cả (${reviewsTotal})`;
        } else {
          revExpandBtn.style.display = 'none';
        }
      }
      const doneRowsHtml = reviewsVisibleList.map(r => {
        const rv = r.review || {};
        const stp = rv.setup || {};
        const wp = r.watch_plan || rv.watch_plan || null;
        const ex = r.execution || {};
        const execTxt = ex.executed
          ? `<span style="color:#4ade80;font-weight:700;">ĐÃ VÀO (${esc(String(ex.mode || '').toUpperCase())})</span>`
          : `<span class="muted">${esc(ex.reason || (r.status === 'error' ? 'Lỗi CLI' : 'Bỏ qua'))}</span>`;
        const dec = r.status === 'error' ? 'LỖI' : decisionLabel(rv.decision);
        const archBadge = rv.archetype && rv.archetype !== 'NONE'
          ? ` <span class="pill" style="font-size:10.5px;padding:1px 6px;">${esc(rv.archetype)}</span>`
          : '';
        const score = r.status === 'error' ? '-' : `${rv.total_score ?? 0}/100`;
        const aiSide = sideLabel(r.side || stp.side || (wp && wp.expected_side) || '-');
        const watchTxt = wp && Array.isArray(wp.ideal_entry_zone) && wp.ideal_entry_zone.length === 2
          ? `[Rình ${wp.ideal_entry_zone[0]}–${wp.ideal_entry_zone[1]}] ${wp.trigger_condition || ''}`
          : (wp && wp.trigger_condition ? `[Rình] ${wp.trigger_condition}` : '');
        const baseReason = r.status === 'error'
          ? (r.error || '')
          : (stp.setup_reason || rv.strongest_reason_against || '');
        const reason = watchTxt ? `${watchTxt} — ${baseReason}` : baseReason;
        const tStr = fmtDateTimeVn(r.reviewed_at);
        return `<tr>
          <td style="white-space:nowrap;">${esc(tStr)}</td>
          <td><strong>${esc(r.flow_id || '')}</strong> <span class="muted">(${esc(String(r.mode || '').toUpperCase())})</span></td>
          <td><strong>${esc(r.symbol || '')}</strong> ${esc(aiSide)}</td>
          <td><strong>${esc(dec)}</strong>${archBadge}</td>
          <td>${esc(score)}</td>
          <td>${execTxt}</td>
          <td>${esc(reason)}</td>
        </tr>`;
      });
      const allRows = [...inflightRowsHtml, ...doneRowsHtml];
      revBody.innerHTML = allRows.length
        ? allRows.join('')
        : '<tr><td colspan="7" class="empty">Chưa có tín hiệu nào được Boss chấm điểm.</td></tr>';
      revBody.querySelectorAll('.boss-cancel-job-btn').forEach(btn => {
        btn.addEventListener('click', () => cancelBossQueuedJob(btn.dataset.jobId, btn.dataset.flowLbl));
      });
    }
  }

  function renderActiveStage(forceConfig = false) {
    renderBossStage(forceConfig);
    if (activeSymbol === 'BOSS') {
      renderHeader();
      renderTabBadges();
      return;
    }
    const allowedFlows = flowsForSymbol(activeSymbol);
    if (!allowedFlows.includes(activeFlow)) {
      activeFlow = allowedFlows[0] || 'X1';
      localStorage.setItem('xau_active_flow', activeFlow);
    }
    renderHeader();
    renderTabBadges();
    renderExperimental(activeFlow, forceConfig);
    renderMapPlan();
    setFeedback(state.feedback.text, state.feedback.err, state.feedback.showBossJump);
  }

  let isFetching = false;
  let isFetchingBossOnly = false;
  let pollTick = 0;

  function applyBossStatusPayload(bs) {
    if (!bs) return;
    state.bossStatus = bs;
    state.bossFetchedAtMs = Date.now();
    observeBossReviewCompletions(bs);
  }

  async function fetchBossStatusOnly() {
    if (isFetching || isFetchingBossOnly) return;
    isFetchingBossOnly = true;
    try {
      const bs = await apiJson('/api/boss/status?limit=30');
      applyBossStatusPayload(bs);
      renderBossStage(false);
      if (activeSymbol !== 'BOSS') {
        syncFlowBossActionButtons(activeFlow, `expTriggerBossBtn-${activeFlow}`);
      }
    } catch (_e) {
      return;
    } finally {
      isFetchingBossOnly = false;
    }
  }

  async function fetchAll(forceConfig = false) {
    if (isFetching && !forceConfig) return;
    isFetching = true;
    pollTick += 1;
    const needHeavy = forceConfig || pollTick % 4 === 1;
    const needMap = activeSymbol !== 'BOSS' && (needHeavy || !state.mapPlan || String(state.mapPlan.symbol || '').toUpperCase() !== String(activeSymbol).toUpperCase());
    try {
      const [ps, syms, exp, planRes, bossRes] = await Promise.allSettled([
        apiJson('/api/paper/status'),
        needHeavy ? apiJson('/api/paper/symbols') : Promise.resolve(null),
        apiJson('/api/flows'),
        needMap ? apiJson(`/api/plan?symbol=${encodeURIComponent(activeSymbol)}`) : Promise.resolve(null),
        apiJson('/api/boss/status?limit=30'),
      ]);
      if (ps.status === 'fulfilled' && ps.value) state.paperStatus = ps.value;
      if (syms.status === 'fulfilled' && syms.value) state.symbols = syms.value;
      if (exp.status === 'fulfilled' && exp.value) state.expFlows = exp.value.flows || [];
      if (planRes.status === 'fulfilled' && planRes.value) state.mapPlan = planRes.value;
      if (bossRes.status === 'fulfilled' && bossRes.value) applyBossStatusPayload(bossRes.value);
      renderActiveStage(forceConfig);
    } finally {
      isFetching = false;
    }
  }

  document.querySelectorAll('.sym-tab').forEach(btn => {
    btn.addEventListener('click', () => {
      const nextSym = btn.dataset.symbol;
      if (!nextSym || nextSym === activeSymbol) return;
      activeSymbol = nextSym;
      localStorage.setItem('radar_active_symbol', activeSymbol);
      const allowedFlows = flowsForSymbol(activeSymbol);
      if (!allowedFlows.includes(activeFlow)) {
        activeFlow = allowedFlows[0] || 'X1';
        localStorage.setItem('xau_active_flow', activeFlow);
      }
      state.lastConfigRenderedFlow = null;
      setFeedback('');
      fetchAll(true);
    });
  });

  document.querySelectorAll('.flow-tab').forEach(btn => {
    btn.addEventListener('click', () => {
      activeFlow = btn.dataset.flow;
      localStorage.setItem('xau_active_flow', activeFlow);
      setFeedback('');
      renderActiveStage(true);
    });
  });

  document.getElementById('refreshAllBtn').addEventListener('click', () => fetchAll(true));

  const bossEvalAllSystemBtn = document.getElementById('bossEvalAllSystemOpenBtn');
  if (bossEvalAllSystemBtn) {
    bossEvalAllSystemBtn.addEventListener('click', () => triggerBatchCloseEvaluation({}, bossEvalAllSystemBtn));
  }

  const bossCloseToggleBtn = document.getElementById('bossCloseReviewsToggleBtn');
  if (bossCloseToggleBtn) {
    bossCloseToggleBtn.addEventListener('click', () => {
      state.bossCloseReviewsCollapsed = !state.bossCloseReviewsCollapsed;
      localStorage.setItem('boss_close_reviews_collapsed', String(state.bossCloseReviewsCollapsed));
      renderBossStage(false);
    });
  }
  const bossCloseExpandBtn = document.getElementById('bossCloseReviewsExpandBtn');
  if (bossCloseExpandBtn) {
    bossCloseExpandBtn.addEventListener('click', () => {
      state.bossCloseReviewsExpanded = !state.bossCloseReviewsExpanded;
      localStorage.setItem('boss_close_reviews_expanded', String(state.bossCloseReviewsExpanded));
      renderBossStage(false);
    });
  }
  const bossRevToggleBtn = document.getElementById('bossReviewsToggleBtn');
  if (bossRevToggleBtn) {
    bossRevToggleBtn.addEventListener('click', () => {
      state.bossReviewsCollapsed = !state.bossReviewsCollapsed;
      localStorage.setItem('boss_reviews_collapsed', String(state.bossReviewsCollapsed));
      renderBossStage(false);
    });
  }
  const bossRevExpandBtn = document.getElementById('bossReviewsExpandBtn');
  if (bossRevExpandBtn) {
    bossRevExpandBtn.addEventListener('click', () => {
      state.bossReviewsExpanded = !state.bossReviewsExpanded;
      localStorage.setItem('boss_reviews_expanded', String(state.bossReviewsExpanded));
      renderBossStage(false);
    });
  }

  const bossSaveBtn = document.getElementById('bossSaveCfgBtn');
  if (bossSaveBtn) {
    bossSaveBtn.addEventListener('click', async () => {
      const fb = document.getElementById('bossFeedback');
      try {
        const body = {
          enabled: document.getElementById('bossCfgEnabled').value === 'true',
          execute_entries: document.getElementById('bossCfgExecute').value === 'true',
          auto_execute_closes: document.getElementById('bossCfgAutoClose')
            ? document.getElementById('bossCfgAutoClose').value === 'true'
            : true,
          min_close_score: document.getElementById('bossCfgMinCloseScore')
            ? Number(document.getElementById('bossCfgMinCloseScore').value || 70)
            : 70,
          live_mode: document.getElementById('bossCfgLive').value === 'true',
          min_score: Number(document.getElementById('bossCfgMinScore').value || 75),
          model: String(document.getElementById('bossCfgModel').value || '').trim(),
          effort: document.getElementById('bossCfgEffort')
            ? String(document.getElementById('bossCfgEffort').value || '').trim()
            : 'medium',
          notify_telegram: document.getElementById('bossCfgTelegram').value === 'true',
          cooldown_seconds: Number(document.getElementById('bossCfgCooldown').value || 300),
          max_open_per_symbol: Number(document.getElementById('bossCfgMaxOpen').value || 1),
          enable_break_even: document.getElementById('bossCfgBE').value === 'true',
          watch_wait_bars: Number(document.getElementById('bossCfgWatchBars').value || 4),
          enable_external_positioning: document.getElementById('bossCfgExtPos')
            ? document.getElementById('bossCfgExtPos').value === 'true'
            : true,
        };
        await apiJson('/api/boss/config', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
        });
        if (fb) fb.innerHTML = '<span style="color:#4ade80;">✅ Đã lưu cấu hình Luồng Boss.</span>';
        state.bossConfigSynced = false;
        fetchAll(true);
      } catch (err) {
        if (fb) fb.innerHTML = `<span style="color:#f87171;">⚠️ Lỗi lưu cấu hình: ${esc(err.message || err)}</span>`;
      }
    });
  }

  fetchAll(true);
  setInterval(() => {
    if (!document.hidden) fetchAll(false);
  }, 5000);
  setInterval(() => {
    if (document.hidden || !state.bossStatus) return;
    const bs = state.bossStatus;
    const busy = getActiveBossJobs(bs).length > 0 || (Array.isArray(bs.pending_jobs) && bs.pending_jobs.length > 0);
    if (!busy) return;
    const delta = getBossDeltaSec();
    document.querySelectorAll('.boss-live-timer').forEach(el => {
      const base = Number(el.dataset.baseSec || 0);
      el.textContent = String(Math.max(0, base + delta));
    });
    updateBossTabBadgeText();
    if (activeSymbol !== 'BOSS') {
      syncFlowBossActionButtons(activeFlow, `expTriggerBossBtn-${activeFlow}`);
    }
    if (Date.now() - state.bossFetchedAtMs >= 2500) {
      fetchBossStatusOnly();
    }
  }, 1000);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) fetchAll(true);
  });
})();
