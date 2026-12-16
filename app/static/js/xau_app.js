(() => {
  const SUPPORTED_SYMBOLS = ['XAUUSDc', 'BTCUSDc', 'GBPUSDc', 'EURUSDc', 'USDJPYc', 'USTECc', 'USOILc'];
  let activeSymbol = localStorage.getItem('radar_active_symbol') || 'XAUUSDc';
  if (!SUPPORTED_SYMBOLS.includes(activeSymbol)) activeSymbol = 'XAUUSDc';
  const PRESET_MAP = {
    '15m_1h_4h': ['15min', '1h', '4h'],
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
  const ALL_TFS = ['1min', '2min', '3min', '5min', '6min', '9min', '15min', '20min', '30min', '45min', '1h', '2h', '3h', '4h', '1d'];

  let activeFlow = localStorage.getItem('xau_active_flow') || 'L1';
  if (!['L1', 'L2', 'X2', 'X3', 'X4', 'X6', 'X7', 'X8', 'B2', 'B3', 'B4', 'B5', 'B6', 'B7', 'G2', 'E2', 'E3', 'T1', 'O1', 'O2'].includes(activeFlow)) activeFlow = 'L1';

  function shortSymPrefix(sym) {
    const u = String(sym || '').toUpperCase();
    if (u.startsWith('XAU')) return 'XAU';
    if (u.startsWith('BTC')) return 'BTC';
    if (u.startsWith('GBP')) return 'GBP';
    if (u.startsWith('EUR')) return 'EUR';
    if (u.startsWith('USDJPY')) return 'JPY';
    if (u.startsWith('USTEC') || u.startsWith('NAS100')) return 'USTEC';
    if (u.startsWith('USOIL') || u.startsWith('WTI')) return 'USOIL';
    return u.replace(/USDC$/i, '') || 'SYM';
  }

  // effective_mode do server tính tập trung (OFF / PAPER / LIVE / BLOCKED); UI chỉ hiển thị, không tự suy luận.
  function modeWord(em) {
    return ({ LIVE: 'LIVE MT5', PAPER: 'Paper', BLOCKED: 'BLOCKED', OFF: 'Tạm tắt' })[String(em || 'PAPER').toUpperCase()] || 'Paper';
  }

  function modeTag(em, reason) {
    const m = String(em || '').toUpperCase();
    if (m === 'LIVE') return '<span class="tag-live">LIVE</span>';
    if (m === 'PAPER') return '<span style="margin-left:6px;font-size:10px;font-weight:700;color:#94a3b8;">PAPER</span>';
    if (m === 'BLOCKED') return `<span title="${esc(reason || '')}" style="margin-left:6px;font-size:10px;font-weight:700;color:#f87171;">BLOCKED</span>`;
    return '';
  }

  function fmtBalanceEquity(balance, equity, currency, isPaper) {
    // Hiển thị Balance/Equity theo đúng currency tài khoản; không trình bày Paper/0 như vốn MT5.
    if (!isPaper && (balance == null || equity == null)) return 'Không đọc được tài khoản MT5';
    const ccy = isPaper ? 'USC (Paper)' : (currency || 'USC');
    return `${fmtNum(balance, 2)} / ${fmtNum(equity, 2)} ${ccy}`;
  }

  function flowSlotCode(sym, slotNum) {
    const u = String(sym || '').toUpperCase();
    if (slotNum === 1) {
      if (u.startsWith('XAU')) return 'X1';
      if (u.startsWith('BTC')) return 'B1';
      if (u.startsWith('USDJPY')) return 'J1';
      if (u.startsWith('GBP')) return 'G1';
      return 'L1';
    }
    if (u.startsWith('XAU')) return 'X5';
    if (u.startsWith('EUR')) return 'E1';
    return 'L2';
  }

  function flowFullTag(sym, slotNum) {
    return `${shortSymPrefix(sym)} ${flowSlotCode(sym, slotNum)}`;
  }

  function flowsForSymbol(sym) {
    const u = String(sym).toUpperCase();
    if (u === 'XAUUSDC') return ['L1', 'X2', 'X3', 'X4', 'L2', 'X6', 'X7', 'X8'];
    if (u === 'BTCUSDC') return ['L1', 'B2', 'B3', 'B4', 'B5', 'B6', 'B7'];
    if (u === 'USDJPYC') return ['L1'];
    if (u === 'EURUSDC') return ['L2', 'E2', 'E3'];
    if (u === 'GBPUSDC') return ['L1', 'G2'];
    if (u === 'USTECC') return ['T1'];
    if (u === 'USOILC') return ['O1', 'O2'];
    return ['L1', 'L2'];
  }

  const state = {
    paperStatus: null,
    symbols: [],
    l1Status: null,
    autoStatus: null,
    l2Status: null,
    expFlows: [],
    mapPlan: null,
    lastConfigRenderedFlow: null,
    feedback: { text: '', err: false },
  };

  async function apiJson(url, options = {}) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 8000);
    try {
      const res = await fetch(url, { ...options, signal: ctrl.signal });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.detail || `HTTP ${res.status}`);
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }

  function esc(val) {
    return String(val ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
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

  function setFeedback(text, isErr = false) {
    state.feedback = { text, err: isErr };
    const el = document.getElementById('stageFeedback');
    if (!el) return;
    el.className = isErr ? 'msg-err' : 'msg-ok';
    el.textContent = text || '';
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
      `Bias 3 TF: ` +
      `${esc(trigTf || 'Trig')} ${fmtBiasVal(trigB)} · ` +
      `${esc(setupTf || 'Setup')} ${fmtBiasVal(setupB)} · ` +
      `${esc(macroTf || 'Macro')} ${fmtBiasVal(macroB)}`;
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
      '9m_45m_3h': '9m / 45m / 3h (Intraday)',
      '15m_1h_4h': '15m / 1h / 4h (Swing)',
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
    const brandTitle = document.getElementById('brandTitle');
    if (brandTitle) brandTitle.textContent = `RadarTrading · ${activeSymbol}`;
    const brandTag = document.getElementById('brandTag');
    if (brandTag) brandTag.textContent = `${flowsForSymbol(activeSymbol).length} Luồng Độc Lập`;
    document.querySelectorAll('.active-sym-lbl').forEach(el => { el.textContent = activeSymbol; });
    document.querySelectorAll('.sym-tab').forEach(btn => {
      btn.classList.toggle('active', btn.dataset.symbol === activeSymbol);
    });
    const priceEl = document.getElementById('hdrPrice');
    if (priceEl) {
      priceEl.textContent = bid != null && ask != null ? `${activeSymbol}: ${bid} / ${ask}` : `${activeSymbol}: -`;
    }
    const mt5El = document.getElementById('hdrMt5');
    if (mt5El) {
      const age = ps.quote_age_seconds != null ? ` (${Number(ps.quote_age_seconds).toFixed(1)}s)` : '';
      mt5El.textContent = ps.connected ? `MT5: Kết nối${age}` : 'MT5: Mất kết nối';
    }
    const liveEl = document.getElementById('hdrLiveAcct');
    if (liveEl) {
      const mt5LiveOk = Boolean(ps.live_ready || String(ps.trading_mode || '').toLowerCase() === 'live') && ps.account_equity != null;
      const login = ps.account_login ? `#${ps.account_login} ` : '';
      const eq = ps.account_equity != null ? `${fmtNum(ps.account_equity, 2)} ${ps.account_currency || 'USC'}` : '-';
      liveEl.textContent = mt5LiveOk
        ? `Live MT5 ${login}: ${eq}`
        : '⚠️ MT5 Live chưa sẵn sàng — các luồng Paper vẫn chạy độc lập';
      liveEl.style.color = mt5LiveOk ? '' : '#fbbf24';
    }
    const orEl = document.getElementById('hdrOpenRisk');
    if (orEl) {
      const orisk = ps.open_risk || null;
      if (orisk) {
        const atRiskCnt = Number(orisk.at_risk_positions_count || 0);
        const beCnt = Number(orisk.protected_be_or_profit_count || 0);
        const noSlCnt = Number(orisk.unprotected_no_sl_count || 0);
        const pctVal = orisk.at_risk_pct_equity != null ? `${fmtNum(orisk.at_risk_pct_equity, 2)}% eq` : `${fmtNum(orisk.at_risk_account ?? orisk.at_risk_usd ?? 0, 2)} ${orisk.account_currency || 'USD'}`;
        const extras = [];
        if (beCnt > 0) extras.push(`${beCnt} BE`);
        if (noSlCnt > 0) extras.push(`⚠️ ${noSlCnt} NO-SL`);
        const suffix = extras.length ? `, ${extras.join(', ')}` : '';
        orEl.textContent = `Open Risk: ${pctVal} (${atRiskCnt} lệnh${suffix})`;
        const isHighRisk = noSlCnt > 0 || Number(orisk.at_risk_pct_equity || 0) >= 8.0;
        orEl.style.color = isHighRisk ? '#fda4af' : '';
        orEl.style.borderColor = isHighRisk ? 'rgba(224,79,101,0.65)' : '';
        orEl.style.background = isHighRisk ? 'rgba(139,26,50,0.34)' : '';
      } else {
        orEl.textContent = 'Open Risk: -';
        orEl.style.color = '';
        orEl.style.borderColor = '';
        orEl.style.background = '';
      }
    }
    const activeFlowsEl = document.getElementById('hdrActiveFlows');
    if (activeFlowsEl) {
      const allowed = flowsForSymbol(activeSymbol);
      const a = state.autoStatus || {};
      const l1Enabled = a.enabled !== undefined ? Boolean(a.enabled) : (a.mode !== 'off');
      const l1Active = l1Enabled && !a.paused && a.mode !== 'paused';
      let onCnt = 0;
      let liveCnt = 0;
      if (allowed.includes('L1') && l1Active) {
        onCnt += 1;
        if (a.l1_effective_mode === 'LIVE') liveCnt += 1;
      }
      if (allowed.includes('L2') && a.l2_enabled) {
        onCnt += 1;
        if (a.l2_effective_mode === 'LIVE') liveCnt += 1;
      }
      for (const f of state.expFlows || []) {
        if (allowed.includes(f.flow_id) && f.enabled) {
          onCnt += 1;
          if (f.effective_mode === 'LIVE') liveCnt += 1;
        }
      }
      activeFlowsEl.textContent = `${activeSymbol}: ${onCnt}/${allowed.length} luồng đang chạy (${liveCnt} LIVE)`;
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

  function renderLiveSwitchHtml(id, isOn, labelOn = 'LIVE MT5: ON', labelOff = 'LIVE MT5: OFF (Paper)') {
    return `
      <label class="live-switch ${isOn ? 'is-live' : ''}" for="${id}" title="Bật để gửi lệnh thật lên MT5 cho luồng này">
        <input type="checkbox" id="${id}" ${isOn ? 'checked' : ''} />
        <span class="live-track"><span class="live-thumb"></span></span>
        <span>${isOn ? '🔴 ' + labelOn : '🧪 ' + labelOff}</span>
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

  function renderTabBadges() {
    const allowedFlows = flowsForSymbol(activeSymbol);
    if (!allowedFlows.includes(activeFlow)) {
      activeFlow = allowedFlows[0] || 'L1';
      localStorage.setItem('xau_active_flow', activeFlow);
    }
    const lblL1 = document.getElementById('lbl-L1');
    const lblL2 = document.getElementById('lbl-L2');
    if (lblL1) lblL1.textContent = `🎯 ${flowFullTag(activeSymbol, 1)}`;
    if (lblL2) lblL2.textContent = `🌊 ${flowFullTag(activeSymbol, 2)}`;
    const a = state.autoStatus || {};
    const l1Open = (state.l1Status?.open_positions || []).filter(p => isActiveSym(p.symbol)).length;
    const l1Enabled = a.enabled !== undefined ? Boolean(a.enabled) : (a.mode !== 'off');
    const l1Active = l1Enabled && !a.paused && a.mode !== 'paused';
    const l1IsLive = a.l1_effective_mode === 'LIVE';
    const subL1 = document.getElementById('sub-L1');
    const dotL1 = document.getElementById('dot-L1');
    if (subL1) subL1.innerHTML = `${esc(a.trigger_tf || '-')}/${esc(a.setup_tf || '-')}/${esc(a.macro_tf || '-')} • ${l1Open > 0 ? l1Open + ' mở' : esc(a.setup_stage || 'idle')}${modeTag(a.l1_effective_mode, a.l1_mode_reason)}`;
    if (dotL1) dotL1.className = `flow-dot ${l1IsLive ? 'live' : (l1Active ? 'on' : '')}`;

    const l2Open = (state.l2Status?.open_positions || []).filter(p => isActiveSym(p.symbol)).length;
    const l2Eff = a.l2_effective_mode || 'PAPER';
    const l2IsLive = l2Eff === 'LIVE';
    const subL2 = document.getElementById('sub-L2');
    const dotL2 = document.getElementById('dot-L2');
    if (subL2) subL2.innerHTML = `${esc(a.l2_trigger_tf || '-')}/${esc(a.l2_setup_tf || '-')}/${esc(a.l2_macro_tf || '-')} • ${l2Open > 0 ? l2Open + ' mở' : 'SFP'}${modeTag(l2Eff, a.l2_mode_reason)}`;
    if (dotL2) dotL2.className = `flow-dot ${l2IsLive ? 'live' : (a.l2_enabled ? 'on' : '')}`;

    const expMap = new Map((state.expFlows || []).map(f => [f.flow_id, f]));
    const allExpIds = new Set(['X2', 'X3', 'X4', 'X6', 'X7', 'X8', 'B2', 'B3', 'B4', 'B5', 'B6', 'B7', 'G2', 'E2', 'E3', 'T1', 'O1', 'O2', ...expMap.keys()]);
    for (const fid of allExpIds) {
      const f = expMap.get(fid);
      const sub = document.getElementById(`sub-${fid}`);
      const dot = document.getElementById(`dot-${fid}`);
      if (f) {
        const isLiveOn = f.effective_mode === 'LIVE';
        if (sub) sub.innerHTML = `${esc(f.trigger_tf)}/${esc(f.setup_tf)}/${esc(f.macro_tf)} • ${f.open_count > 0 ? f.open_count + ' mở' : esc(f.poi_kind)}${modeTag(f.effective_mode, f.effective_reason)}`;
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

  function renderTables(openRows, historyRows, closeHandler) {
    document.getElementById('openCountBadge').textContent = String(openRows.length);
    document.getElementById('historyCountBadge').textContent = String(historyRows.length);

    const openBody = document.getElementById('stageOpenBody');
    if (!openRows.length) {
      openBody.innerHTML = `<tr><td colspan="8" class="muted">Chưa có vị thế ${esc(activeSymbol)} nào đang mở trên luồng này.</td></tr>`;
    } else {
      openBody.innerHTML = openRows.map(p => `
        <tr>
          <td>${esc(p.position_id)}</td>
          <td><strong>${esc(String(p.side || '').toUpperCase())}</strong></td>
          <td>${esc(p.volume)}</td>
          <td>${esc(p.entry_price)}</td>
          <td>${esc(p.stop_loss)}</td>
          <td>${esc(p.take_profit)}</td>
          <td class="${pnlClass(p.unrealized_pnl)}">${p.unrealized_pnl != null ? fmtNum(p.unrealized_pnl, 2) : '-'}</td>
          <td><button type="button" class="btn danger close-pos-btn" data-pid="${esc(p.position_id)}">Đóng lệnh</button></td>
        </tr>
      `).join('');
      openBody.querySelectorAll('.close-pos-btn').forEach(btn => {
        btn.addEventListener('click', () => closeHandler(btn.dataset.pid));
      });
    }

    const histBody = document.getElementById('stageHistoryBody');
    if (!historyRows.length) {
      histBody.innerHTML = `<tr><td colspan="5" class="muted">Chưa có lệnh ${esc(activeSymbol)} nào đã đóng trên luồng này.</td></tr>`;
    } else {
      histBody.innerHTML = historyRows.map(t => `
        <tr>
          <td><strong>${esc(String(t.side || '').toUpperCase())}</strong></td>
          <td>${esc(t.entry_price)}</td>
          <td>${esc(t.exit_price)}</td>
          <td>${esc(t.reason)}</td>
          <td class="${pnlClass(t.realized_pnl)}">${fmtNum(t.realized_pnl, 2)}</td>
        </tr>
      `).join('');
    }
  }

  function canRedrawConfig(flowId) {
    if (state.lastConfigRenderedFlow !== flowId) return true;
    const cfgArea = document.getElementById('stageConfigArea');
    if (cfgArea && cfgArea.contains(document.activeElement)) return false;
    return false;
  }

  function renderL1(forceConfig = false) {
    const a = state.autoStatus || {};
    const l1 = state.l1Status || {};
    const ps = state.paperStatus || {};
    const tp = a.trading_params || {};

    const l1Eff = a.l1_effective_mode || 'PAPER';
    const l1RequestedLive = Boolean(a.l1_live_mode);
    const l1IsLive = l1Eff === 'LIVE';
    const l1Enabled = a.enabled !== undefined ? Boolean(a.enabled) : (a.mode !== 'off');
    const l1Paused = Boolean(a.paused || a.mode === 'paused');
    const l1Active = l1Enabled && !l1Paused;
    const f1Code = flowSlotCode(activeSymbol, 1);
    const f1Full = flowFullTag(activeSymbol, 1);
    document.getElementById('stageTitle').textContent = `🎯 ${f1Full}: 3-Zone OB/FVG Retest (${modeWord(l1Eff)}) · ${activeSymbol}`;
    updateStageActions(
      `L1:${activeSymbol}:${l1RequestedLive}:${l1Active}`,
      forceConfig,
      `
        ${renderLiveSwitchHtml('l1LiveSwitch', l1RequestedLive)}
        <button type="button" class="btn" id="l1PauseBtn">${l1Active ? `⏸ Tạm dừng ${f1Code}` : `▶ Tiếp tục ${f1Code}`}</button>
      `,
      () => {
        document.getElementById('l1LiveSwitch').addEventListener('change', async (e) => {
          try {
            await apiJson('/api/paper/auto/l1-config', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ symbol: activeSymbol, l1_live_mode: e.target.checked }),
            });
            setFeedback(`${f1Full} đã chuyển sang ${e.target.checked ? 'LIVE MT5 (ON)' : 'Paper Độc Lập (OFF Live)'}.`);
            await fetchAll(true);
          } catch (err) { setFeedback(err.message, true); await fetchAll(true); }
        });
        document.getElementById('l1PauseBtn').addEventListener('click', async () => {
          try {
            await apiJson('/api/paper/auto/l1-config', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ symbol: activeSymbol, enabled: !l1Active }),
            });
            setFeedback(`${f1Full} đã ${l1Active ? 'tạm dừng' : 'tiếp tục chạy'}.`);
            await fetchAll(true);
          } catch (e) { setFeedback(e.message, true); }
        });
      }
    );

    const gateTxt = a.latest_gate?.measurements?.luong_1 || a.poi_status || 'Đang theo dõi';
    document.getElementById('stageStatusText').textContent = (l1Eff === 'BLOCKED' ? '⛔ BLOCKED: ' + (a.l1_mode_reason || '') + ' | ' : '') + `Trạng thái (${a.mode || '-'}): ${gateTxt}${a.entry_block_reason ? ' | Chặn: ' + a.entry_block_reason : ''}`;
    setStageBiasPill(
      a.trigger_tf, tp.trigger_bias,
      a.setup_tf, tp.setup_bias ?? a.local_bias,
      a.macro_tf, tp.macro_bias ?? a.bias
    );

    const l1Open = (l1.open_positions || []).filter(p => isActiveSym(p.symbol));
    const l1Hist = (l1.recent_trades || []).filter(t => isActiveSym(t.symbol));
    const l1Pnl = Number(l1.realized_pnl || 0);
    document.getElementById('stageKpis').innerHTML = `
      <div class="kpi"><div class="kpi-label">Balance / Equity</div><div class="kpi-value">${fmtBalanceEquity(l1.balance, l1.equity, l1.account_currency || ps.account_currency, l1Eff !== 'LIVE')}</div></div>
      <div class="kpi"><div class="kpi-label">Loại POI</div><div class="kpi-value">${tp.l1_ob_only ? 'strong_ob' : 'ob_and_fvg'}</div></div>
      <div class="kpi"><div class="kpi-label">Khung TF</div><div class="kpi-value">${esc(a.trigger_tf || '-')}/${esc(a.setup_tf || '-')}/${esc(a.macro_tf || '-')}</div></div>
      <div class="kpi"><div class="kpi-label">Thắng / Thua</div><div class="kpi-value">${l1.wins || 0}W / ${l1.losses || 0}L</div></div>
      <div class="kpi"><div class="kpi-label">Realized P&amp;L</div><div class="kpi-value ${pnlClass(l1Pnl)}">${fmtNum(l1Pnl, 2)} USC</div></div>
    `;

    if (forceConfig || state.lastConfigRenderedFlow !== 'L1') {
      document.getElementById('stageConfigArea').innerHTML = `
        <div class="cfg-section-title">Cấu hình ${esc(f1Full)} (${esc(modeWord(l1Eff))} · ${esc(activeSymbol)})</div>
        <div class="form-grid">
          <label class="field">Preset Khung ${esc(f1Code)}<select id="cfgL1Preset">${presetOptionsHtml(a.timeframe_preset || '9m_45m_3h')}</select></label>
          <label class="field">Trigger TF<select id="cfgL1Trig">${tfOptionsHtml(a.trigger_tf || '9min')}</select></label>
          <label class="field">Setup TF<select id="cfgL1Setup">${tfOptionsHtml(a.setup_tf || '45min')}</select></label>
          <label class="field">Macro TF<select id="cfgL1Macro">${tfOptionsHtml(a.macro_tf || '3h')}</select></label>
          <label class="field">Displacement (x ATR)<input type="number" id="cfgL1Disp" step="0.05" min="0.1" max="3" value="${a.displacement_mult ?? 0.7}"></label>
          <label class="field">SL Buffer (x ATR)<input type="number" id="cfgL1Buf" step="0.05" min="0.1" max="3" value="${a.buffer_atr_mult ?? 0.45}"></label>
          <label class="field">Swing Left<input type="number" id="cfgL1Swing" step="1" min="1" max="10" value="${a.swing_left ?? 2}"></label>
          <label class="field">Primary RR<input type="number" id="cfgL1Rr" step="any" placeholder="${esc(a.primary_rr ?? 1.6)}" value="${a.primary_rr ?? 1.6}"></label>
          <label class="field">Max Chase (ATR)<input type="number" id="cfgL1Chase" step="any" placeholder="${esc(a.max_chase_atr ?? 3.5)}" value="${a.max_chase_atr ?? 3.5}"></label>
          <label class="field">Max MSS Body (ATR)<input type="number" id="cfgL1MssBody" step="any" placeholder="${esc(a.max_mss_body_atr ?? 1.65)}" value="${a.max_mss_body_atr ?? 1.65}"></label>
          <label class="field">SL Min Dist (Trống = Auto)<input type="number" id="cfgL1SlMin" step="any" placeholder="Auto (${esc(tp.sl_min_dist ?? '-')})" value="${a.l1_sl_min_dist ?? ''}"></label>
          <label class="field">SL Max Dist (Trống = Auto)<input type="number" id="cfgL1SlMax" step="any" placeholder="Auto (${esc(tp.sl_max_dist ?? '-')})" value="${a.l1_sl_max_dist ?? ''}"></label>
          <label class="field">TP Floor (Trống = Auto)<input type="number" id="cfgL1TpFloor" step="any" placeholder="Auto (${esc(tp.tp_floor ?? '-')})" value="${a.l1_tp_floor ?? ''}"></label>
          <label class="field">TP Ceiling (Trống = Auto)<input type="number" id="cfgL1TpCeil" step="any" placeholder="Auto (${esc(tp.tp_ceiling ?? '-')})" value="${a.l1_tp_ceiling ?? ''}"></label>
          <label class="field">Max SL ATR (Trống = Auto)<input type="number" id="cfgL1MaxSlAtr" step="any" placeholder="Auto (${esc(tp.l1_max_sl_atr ?? '-')})" value="${a.l1_max_sl_atr ?? ''}"></label>
          <label class="field">Max SL Chase ATR (Trống = Auto)<input type="number" id="cfgL1MaxSlChaseAtr" step="any" placeholder="Auto (${esc(tp.l1_max_sl_chase_atr ?? '-')})" value="${a.l1_max_sl_chase_atr ?? ''}"></label>
          <label class="field">Loại POI ${esc(f1Code)}<select id="cfgL1ObOnly">${triBoolOptionsHtml(a.l1_ob_only, 'Mặc định hồ sơ', 'Chỉ Strong OB', 'OB + FVG')}</select></label>
          <label class="field">Đồng pha Setup == Macro<select id="cfgL1AlignSetup">${triBoolOptionsHtml(a.l1_align_setup, 'Mặc định hồ sơ', 'Bắt buộc đồng pha', 'Không bắt buộc')}</select></label>
          <label class="field">Phiên Âu–Mỹ (13–03h VN)<select id="cfgL1LondonNy">${triBoolOptionsHtml(a.l1_london_ny_only, 'Mặc định hồ sơ', 'Chỉ Âu–Mỹ', 'Chạy 24/24')}</select></label>
        </div>
        <button type="button" class="btn primary" id="saveL1Btn">Lưu cấu hình ${esc(f1Full)} (${esc(activeSymbol)})</button>
      `;
      document.getElementById('cfgL1Preset').addEventListener('change', (e) => {
        const pair = PRESET_MAP[e.target.value];
        if (pair) {
          document.getElementById('cfgL1Trig').value = pair[0];
          document.getElementById('cfgL1Setup').value = pair[1];
          document.getElementById('cfgL1Macro').value = pair[2];
        }
      });
      document.getElementById('saveL1Btn').addEventListener('click', async () => {
        try {
          const rrF = optNumField('cfgL1Rr');
          const chaseF = optNumField('cfgL1Chase');
          const mssF = optNumField('cfgL1MssBody');
          const slMinF = optNumField('cfgL1SlMin');
          const slMaxF = optNumField('cfgL1SlMax');
          const tpFloorF = optNumField('cfgL1TpFloor');
          const tpCeilF = optNumField('cfgL1TpCeil');
          const maxSlAtrF = optNumField('cfgL1MaxSlAtr');
          const maxSlChaseF = optNumField('cfgL1MaxSlChaseAtr');
          const obF = optTriBoolField('cfgL1ObOnly');
          const alignF = optTriBoolField('cfgL1AlignSetup');
          const lonF = optTriBoolField('cfgL1LondonNy');
          await apiJson('/api/paper/auto/timeframes', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              symbol: activeSymbol,
              timeframe_preset: document.getElementById('cfgL1Preset').value,
              trigger_tf: document.getElementById('cfgL1Trig').value,
              setup_tf: document.getElementById('cfgL1Setup').value,
              macro_tf: document.getElementById('cfgL1Macro').value,
              displacement_mult: Number(document.getElementById('cfgL1Disp').value),
              buffer_atr_mult: Number(document.getElementById('cfgL1Buf').value),
              swing_left: Number(document.getElementById('cfgL1Swing').value),
              primary_rr: rrF.val,
              clear_primary_rr: rrF.clear,
              max_chase_atr: chaseF.val,
              clear_max_chase_atr: chaseF.clear,
              max_mss_body_atr: mssF.val,
              clear_max_mss_body_atr: mssF.clear,
              l1_sl_min_dist: slMinF.val,
              clear_l1_sl_min_dist: slMinF.clear,
              l1_sl_max_dist: slMaxF.val,
              clear_l1_sl_max_dist: slMaxF.clear,
              l1_tp_floor: tpFloorF.val,
              clear_l1_tp_floor: tpFloorF.clear,
              l1_tp_ceiling: tpCeilF.val,
              clear_l1_tp_ceiling: tpCeilF.clear,
              l1_max_sl_atr: maxSlAtrF.val,
              clear_l1_max_sl_atr: maxSlAtrF.clear,
              l1_max_sl_chase_atr: maxSlChaseF.val,
              clear_l1_max_sl_chase_atr: maxSlChaseF.clear,
              l1_ob_only: obF.val,
              clear_l1_ob_only: obF.clear,
              l1_align_setup: alignF.val,
              clear_l1_align_setup: alignF.clear,
              l1_london_ny_only: lonF.val,
              clear_l1_london_ny_only: lonF.clear,
            }),
          });
          setFeedback(`Đã lưu cấu hình ${f1Full} cho ${activeSymbol}.`);
          await fetchAll(true);
        } catch (e) { setFeedback(e.message, true); }
      });
      state.lastConfigRenderedFlow = 'L1';
    }

    const b1 = (v) => (v ? 'Bật' : 'Tắt');
    renderInfoGroups([
      {
        title: `1. Trạng thái & Tín hiệu ${f1Code}`,
        rows: [
          ['Trạng thái chạy', a.mode || '-'],
          ['Bias 3 Khung', fmtBiasText(a.trigger_tf, tp.trigger_bias, a.setup_tf, tp.setup_bias ?? a.local_bias, a.macro_tf, tp.macro_bias ?? a.bias)],
          ['POI Stage', a.poi_status || a.setup_stage || '-'],
          ['ATR(14) Trigger / Setup', `${a.trigger_atr ?? '-'} / ${a.setup_atr ?? '-'}`],
          ['Ngưỡng nến MSS', `${a.displacement_threshold ?? '-'} (${a.displacement_mult ?? '-'}x ATR)`],
          ['Entry Block', a.entry_block_reason || 'Không bị chặn'],
          ['History State', `${a.history_state || '-'} (${a.fills_per_hour ?? 0} fills/h)`],
        ],
      },
      {
        title: `2. Bộ lọc Tín hiệu & Cấu trúc ${f1Code}`,
        rows: [
          [`Loại POI ${f1Code}`, tp.l1_ob_only ? 'Chỉ Strong OB' : 'OB + FVG'],
          ['Đồng pha Setup == Macro', b1(tp.l1_align_setup)],
          ['Chỉ phiên Âu–Mỹ (13:00–03:00 VN)', b1(tp.l1_london_ny_only)],
          ['POI Stack / Max Touch', `${tp.l1_poi_stack_size ?? '-'} tầng / ${tp.l1_max_prior_touches ?? '-'} lần`],
          ['Discount Pullback Cap', `${tp.l1_discount_pullback_cap ?? '-'} DR`],
          ['Max Chase / MSS Body', `${tp.l1_max_chase_atr ?? '-'}x / ${tp.l1_max_mss_body_atr ?? '-'}x ATR`],
          ['Retest Breath / Runaway', `${tp.l1_retest_breathing_atr ?? '-'}x / ${tp.l1_expire_runaway_atr ?? '-'}x ATR`],
          ['SFP không cần MSS', b1(tp.l1_allow_sfp_without_mss)],
          ['HTF Wall Room Min', `${tp.htf_wall_room_min_rr ?? 0.6}R`],
        ],
      },
      {
        title: '3. Quản trị Rủi ro & Hằng số SL/TP',
        rows: [
          ['Risk / Lệnh', `${tp.trade_risk_pct ?? 2}%`],
          ['Max Vị thế / luồng', `${tp.max_open_per_flow ?? 1} lệnh`],
          ['Target R:R (Chính/Min/Max)', `${tp.primary_rr ?? 1.6}R / ${tp.min_opposing_rr ?? 1.3}R / ${tp.max_opposing_rr ?? 2.0}R`],
          ['Break-Even Trigger', `${tp.break_even_trigger_r ?? 1.2}R`],
          ['Buffer Cap thực tế', `${tp.effective_buffer_cap_atr ?? 0.6}x ATR`],
          ['Max SL / Chase (ATR)', `${tp.l1_max_sl_atr ?? '-'}x / ${tp.l1_max_sl_chase_atr ?? '-'}x ATR`],
          ['SL Dist (AbsMin/Min/Max)', `${tp.sl_abs_min_dist ?? '-'} / ${tp.sl_min_dist ?? '-'} / ${tp.sl_max_dist ?? '-'}`],
          ['US Session SL Mult', `${tp.us_session_max_sl_mult ?? 1.25}x`],
          ['TP Range (Floor/Ceiling)', `${tp.tp_floor ?? '-'} / ${tp.tp_ceiling ?? '-'}`],
        ],
      },
      {
        title: '4. Khiên & Tài khoản Thực thi',
        rows: [
          ['Chế độ thực thi', l1IsLive ? `LIVE MT5 (#${ps.account_login || '-'})` : 'Paper Độc Lập'],
          ['Anti-Trap Shield', b1(tp.live_antitrap_shield)],
          ['News Blackout', b1(tp.live_news_blackout)],
          ['Khiên FVG Mồi', b1(tp.enable_fvg_inducement_shield)],
          ['Cuối tuần đòi MSS', b1(tp.weekend_require_mss)],
          ['Dead Rollover', tp.dead_rollover_utc || '21:00-00:29 UTC'],
          ['Paper DB', l1.db_path || `data/${shortSymPrefix(activeSymbol).toLowerCase()}_${f1Code.toLowerCase()}_paper_trading.sqlite3`],
        ],
      },
    ]);

    renderTables(l1Open, l1Hist, async (pid) => {
      try {
        await apiJson(`/api/l1-paper/positions/${encodeURIComponent(pid)}/close?symbol=${encodeURIComponent(activeSymbol)}`, { method: 'POST' });
        setFeedback(`Đã đóng lệnh ${f1Full} ${pid}.`);
        await fetchAll(true);
      } catch (e) { setFeedback(e.message, true); }
    });
  }

  function renderL2(forceConfig = false) {
    const a = state.autoStatus || {};
    const l2 = state.l2Status || {};
    const tp = a.trading_params || {};

    const l2Eff = a.l2_effective_mode || 'PAPER';
    const l2RequestedLive = Boolean(a.l2_live_mode);
    const l2IsLive = l2Eff === 'LIVE';
    const l2Enabled = Boolean(a.l2_enabled);
    const f2Code = flowSlotCode(activeSymbol, 2);
    const f2Full = flowFullTag(activeSymbol, 2);
    document.getElementById('stageTitle').textContent = `🌊 ${f2Full}: Key Liquidity SFP (${modeWord(l2Eff)}) · ${activeSymbol}`;
    updateStageActions(
      `L2:${activeSymbol}:${l2RequestedLive}:${l2Enabled}`,
      forceConfig,
      `
        ${renderLiveSwitchHtml('l2LiveSwitch', l2RequestedLive)}
        <button type="button" class="btn" id="l2PauseBtn">${l2Enabled ? `⏸ Tạm dừng ${f2Code}` : `▶ Tiếp tục ${f2Code}`}</button>
      `,
      () => {
        document.getElementById('l2LiveSwitch').addEventListener('change', async (e) => {
          try {
            await apiJson('/api/paper/auto/l2-config', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ symbol: activeSymbol, l2_live_mode: e.target.checked }),
            });
            setFeedback(`${f2Full} đã chuyển sang ${e.target.checked ? 'LIVE MT5 (ON)' : 'Paper Độc Lập (OFF Live)'}.`);
            await fetchAll(true);
          } catch (err) { setFeedback(err.message, true); await fetchAll(true); }
        });
        document.getElementById('l2PauseBtn').addEventListener('click', async () => {
          try {
            await apiJson('/api/paper/auto/l2-config', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ symbol: activeSymbol, l2_enabled: !l2Enabled }),
            });
            setFeedback(`${f2Full} đã ${l2Enabled ? 'tạm dừng' : 'tiếp tục chạy'}.`);
            await fetchAll(true);
          } catch (err) { setFeedback(err.message, true); }
        });
      }
    );

    const gateTxt = a.latest_gate?.measurements?.luong_2 || a.sfp_status || 'Đang rình quét thanh khoản...';
    document.getElementById('stageStatusText').textContent = (l2Eff === 'BLOCKED' ? '⛔ BLOCKED: ' + (a.l2_mode_reason || '') + ' | ' : '') + gateTxt;
    setStageBiasPill(
      a.l2_trigger_tf, tp.l2_trigger_bias,
      a.l2_setup_tf, tp.l2_setup_bias,
      a.l2_macro_tf, tp.l2_macro_bias ?? a.l2_bias ?? a.bias
    );

    const l2Open = (l2.open_positions || []).filter(p => isActiveSym(p.symbol));
    const l2Hist = (l2.recent_trades || []).filter(t => isActiveSym(t.symbol));
    const pnl = Number(l2.realized_pnl || 0);
    document.getElementById('stageKpis').innerHTML = `
      <div class="kpi"><div class="kpi-label">Balance / Equity</div><div class="kpi-value">${fmtBalanceEquity(l2.balance, l2.equity, l2.account_currency || (state.paperStatus || {}).account_currency, l2Eff !== 'LIVE')}</div></div>
      <div class="kpi"><div class="kpi-label">Lệnh đang mở</div><div class="kpi-value">${l2Open.length}</div></div>
      <div class="kpi"><div class="kpi-label">Thắng / Thua (Toàn ${esc(f2Code)})</div><div class="kpi-value">${l2.wins || 0}W / ${l2.losses || 0}L</div></div>
      <div class="kpi"><div class="kpi-label">Realized P&amp;L</div><div class="kpi-value ${pnlClass(pnl)}">${fmtNum(pnl, 2)} USC</div></div>
      <div class="kpi"><div class="kpi-label">Khung ${esc(f2Code)}</div><div class="kpi-value">${esc(a.l2_trigger_tf || '-')}/${esc(a.l2_setup_tf || '-')}/${esc(a.l2_macro_tf || '-')}</div></div>
    `;

    if (forceConfig || state.lastConfigRenderedFlow !== 'L2') {
      const allowVal = a.l2_allow_counter_setup === true ? 'true' : (a.l2_allow_counter_setup === false ? 'false' : 'default');
      document.getElementById('stageConfigArea').innerHTML = `
        <div class="cfg-section-title">Cấu hình ${esc(f2Full)} (SFP Liquidity Sweep · ${esc(activeSymbol)})</div>
        <div class="form-grid">
          <label class="field">Preset Khung ${esc(f2Code)}<select id="cfgL2Preset">${presetOptionsHtml(a.l2_timeframe_preset || '9m_45m_3h')}</select></label>
          <label class="field">Trigger TF<select id="cfgL2Trig">${tfOptionsHtml(a.l2_trigger_tf || '9min')}</select></label>
          <label class="field">Setup TF<select id="cfgL2Setup">${tfOptionsHtml(a.l2_setup_tf || '45min')}</select></label>
          <label class="field">Macro TF<select id="cfgL2Macro">${tfOptionsHtml(a.l2_macro_tf || '3h')}</select></label>
          <label class="field">Swing Left ${esc(f2Code)}<input type="number" id="cfgL2Swing" step="1" min="1" max="10" value="${a.l2_swing_left ?? 2}"></label>
          <label class="field">Max Penetration (ATR)<input type="number" id="cfgL2MaxPen" step="0.05" value="${a.max_penetration_atr ?? 0.7}"></label>
          <label class="field">Min Penetration (ATR)<input type="number" id="cfgL2MinPen" step="0.005" value="${a.l2_min_penetration_atr ?? 0.025}"></label>
          <label class="field">Min Wick/Body<input type="number" id="cfgL2Wick" step="0.05" value="${a.min_wick_body_ratio ?? 1.1}"></label>
          <label class="field">EQH Tolerance (ATR)<input type="number" id="cfgL2Eqh" step="0.01" value="${a.eqh_tolerance_atr ?? 0.12}"></label>
          <label class="field">SL Buffer ${esc(f2Code)} (ATR)<input type="number" id="cfgL2Buf" step="0.05" value="${a.l2_buffer_atr_mult ?? 0.45}"></label>
          <label class="field">Primary RR<input type="number" id="cfgL2Rr" step="0.1" value="${a.l2_primary_rr ?? 1.6}"></label>
          <label class="field">Min Pool Score (Trống = Auto)<input type="number" id="cfgL2Score" step="0.05" placeholder="Auto" value="${a.l2_min_pool_score ?? ''}"></label>
          <label class="field">Ngược Setup<select id="cfgL2Counter"><option value="default" ${allowVal==='default'?'selected':''}>Mặc định</option><option value="true" ${allowVal==='true'?'selected':''}>Cho phép</option><option value="false" ${allowVal==='false'?'selected':''}>Cấm ngược</option></select></label>
          <label class="field">Bỏ HTF Swing<select id="cfgL2ExclHtf">${triBoolOptionsHtml(a.l2_exclude_htf_swing, 'Mặc định hồ sơ', 'Bỏ HTF Swing', 'Giữ HTF Swing')}</select></label>
          <label class="field">SL Min Dist (Trống = Auto)<input type="number" id="cfgL2SlMin" step="any" placeholder="Auto (${esc(tp.l2_sl_min_dist ?? tp.sl_min_dist ?? '-')})" value="${a.l2_sl_min_dist ?? ''}"></label>
          <label class="field">SL Max Dist (Trống = Auto)<input type="number" id="cfgL2SlMax" step="any" placeholder="Auto (${esc(tp.l2_sl_max_dist ?? tp.sl_max_dist ?? '-')})" value="${a.l2_sl_max_dist ?? ''}"></label>
          <label class="field">TP Floor (Trống = Auto)<input type="number" id="cfgL2TpFloor" step="any" placeholder="Auto (${esc(tp.l2_tp_floor ?? tp.tp_floor ?? '-')})" value="${a.l2_tp_floor ?? ''}"></label>
          <label class="field">TP Ceiling (Trống = Auto)<input type="number" id="cfgL2TpCeil" step="any" placeholder="Auto (${esc(tp.l2_tp_ceiling ?? tp.tp_ceiling ?? '-')})" value="${a.l2_tp_ceiling ?? ''}"></label>
          <label class="field">Max SL ATR (Trống = Auto)<input type="number" id="cfgL2MaxSlAtr" step="any" placeholder="Auto (${esc(tp.l2_max_sl_atr ?? '-')})" value="${a.l2_max_sl_atr ?? ''}"></label>
          <label class="field">Max SL Chase ATR (Trống = Auto)<input type="number" id="cfgL2MaxSlChaseAtr" step="any" placeholder="Auto (${esc(tp.l2_max_sl_chase_atr ?? '-')})" value="${a.l2_max_sl_chase_atr ?? ''}"></label>
        </div>
        <button type="button" class="btn primary" id="saveL2Btn">Lưu cấu hình ${esc(f2Full)} (${esc(activeSymbol)})</button>
      `;
      document.getElementById('cfgL2Preset').addEventListener('change', (e) => {
        const pair = PRESET_MAP[e.target.value];
        if (pair) {
          document.getElementById('cfgL2Trig').value = pair[0];
          document.getElementById('cfgL2Setup').value = pair[1];
          document.getElementById('cfgL2Macro').value = pair[2];
        }
      });
      document.getElementById('saveL2Btn').addEventListener('click', async () => {
        try {
          const scoreRaw = document.getElementById('cfgL2Score').value.trim();
          const counterVal = document.getElementById('cfgL2Counter').value;
          const exclF = optTriBoolField('cfgL2ExclHtf');
          const slMinF = optNumField('cfgL2SlMin');
          const slMaxF = optNumField('cfgL2SlMax');
          const tpFloorF = optNumField('cfgL2TpFloor');
          const tpCeilF = optNumField('cfgL2TpCeil');
          const maxSlAtrF = optNumField('cfgL2MaxSlAtr');
          const maxSlChaseF = optNumField('cfgL2MaxSlChaseAtr');
          const payload = {
            symbol: activeSymbol,
            l2_timeframe_preset: document.getElementById('cfgL2Preset').value,
            l2_trigger_tf: document.getElementById('cfgL2Trig').value,
            l2_setup_tf: document.getElementById('cfgL2Setup').value,
            l2_macro_tf: document.getElementById('cfgL2Macro').value,
            l2_swing_left: Number(document.getElementById('cfgL2Swing').value),
            max_penetration_atr: Number(document.getElementById('cfgL2MaxPen').value),
            l2_min_penetration_atr: Number(document.getElementById('cfgL2MinPen').value),
            min_wick_body_ratio: Number(document.getElementById('cfgL2Wick').value),
            eqh_tolerance_atr: Number(document.getElementById('cfgL2Eqh').value),
            l2_buffer_atr_mult: Number(document.getElementById('cfgL2Buf').value),
            l2_primary_rr: Number(document.getElementById('cfgL2Rr').value),
            clear_l2_min_pool_score: scoreRaw === '',
            l2_min_pool_score: scoreRaw === '' ? null : Number(scoreRaw),
            clear_l2_allow_counter_setup: counterVal === 'default',
            l2_allow_counter_setup: counterVal === 'default' ? null : (counterVal === 'true'),
            l2_exclude_htf_swing: exclF.val,
            clear_l2_exclude_htf_swing: exclF.clear,
            l2_sl_min_dist: slMinF.val,
            clear_l2_sl_min_dist: slMinF.clear,
            l2_sl_max_dist: slMaxF.val,
            clear_l2_sl_max_dist: slMaxF.clear,
            l2_tp_floor: tpFloorF.val,
            clear_l2_tp_floor: tpFloorF.clear,
            l2_tp_ceiling: tpCeilF.val,
            clear_l2_tp_ceiling: tpCeilF.clear,
            l2_max_sl_atr: maxSlAtrF.val,
            clear_l2_max_sl_atr: maxSlAtrF.clear,
            l2_max_sl_chase_atr: maxSlChaseF.val,
            clear_l2_max_sl_chase_atr: maxSlChaseF.clear,
          };
          await apiJson('/api/paper/auto/l2-config', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
          });
          setFeedback(`Đã lưu cấu hình ${f2Full} cho ${activeSymbol}.`);
          await fetchAll(true);
        } catch (e) { setFeedback(e.message, true); }
      });
      state.lastConfigRenderedFlow = 'L2';
    }

    const b2 = (v) => (v ? 'Bật' : 'Tắt');
    renderInfoGroups([
      {
        title: `1. Trạng thái & Radar SFP ${f2Code}`,
        rows: [
          ['Trạng thái chạy', l2Enabled ? 'Đang chạy' : 'Tạm dừng'],
          ['Chế độ thực thi', l2IsLive ? 'LIVE MT5 (Tiền thật)' : 'Paper Độc Lập'],
          ['Bias 3 Khung', fmtBiasText(a.l2_trigger_tf, tp.l2_trigger_bias, a.l2_setup_tf, tp.l2_setup_bias, a.l2_macro_tf, tp.l2_macro_bias ?? a.l2_bias ?? a.bias)],
          ['Radar SFP', a.sfp_status || '-'],
          [`Khung ${f2Code}`, `${a.l2_trigger_tf || '-'}/${a.l2_setup_tf || '-'}/${a.l2_macro_tf || '-'}`],
        ],
      },
      {
        title: `2. Bộ lọc Quét Thanh Khoản ${f2Code}`,
        rows: [
          [`Swing Left ${f2Code}`, `${a.l2_swing_left ?? 2} nến`],
          ['Penetration (Min/Max)', `${a.l2_min_penetration_atr ?? 0.025}x / ${a.max_penetration_atr ?? 0.7}x ATR`],
          ['Min Wick / Body Ratio', `${a.min_wick_body_ratio ?? 1.1}x`],
          ['EQH/EQL Tolerance', `${a.eqh_tolerance_atr ?? 0.12}x ATR`],
          ['Min Pool Score (Base/Avoid)', `${tp.l2_base_min_pool_score ?? 2.5}đ / ${tp.l2_avoid_zone_min_score ?? 3.05}đ`],
          ['Override Pool Score', a.l2_min_pool_score ?? 'Auto'],
          ['Counter Setup / Bỏ HTF Swing', `${b2(tp.l2_allow_counter_setup)} / ${b2(tp.l2_exclude_htf_swing)}`],
        ],
      },
      {
        title: '3. Quản trị Rủi ro & Hằng số SL/TP',
        rows: [
          ['Risk / Lệnh', `${tp.trade_risk_pct ?? 2}%`],
          [`Max Vị thế / luồng ${f2Code}`, `${tp.max_open_per_flow ?? 1} lệnh`],
          [`SL Buffer ${f2Code}`, `${a.l2_buffer_atr_mult ?? 0.45}x ATR`],
          ['R:R (Primary/Min/Max)', `${a.l2_primary_rr ?? 1.6}R / ${a.l2_min_opposing_rr ?? 1.3}R / ${a.l2_max_opposing_rr ?? 2.0}R`],
          ['Break-Even Trigger', `${tp.break_even_trigger_r ?? 1.2}R`],
          ['Buffer Cap thực tế', `${tp.l2_effective_buffer_cap_atr ?? tp.effective_buffer_cap_atr ?? 0.6}x ATR`],
          ['Max SL / Chase (ATR)', `${tp.l2_max_sl_atr ?? '-'}x / ${tp.l2_max_sl_chase_atr ?? '-'}x ATR`],
          ['SL Dist (AbsMin/Min/Max)', `${tp.l2_sl_abs_min_dist ?? tp.sl_abs_min_dist ?? '-'} / ${tp.l2_sl_min_dist ?? tp.sl_min_dist ?? '-'} / ${tp.l2_sl_max_dist ?? tp.sl_max_dist ?? '-'}`],
          ['TP Range (Floor/Ceiling)', `${tp.l2_tp_floor ?? tp.tp_floor ?? '-'} / ${tp.l2_tp_ceiling ?? tp.tp_ceiling ?? '-'}`],
        ],
      },
      {
        title: '4. Khiên & Tài khoản Thực thi',
        rows: [
          ['Anti-Trap Shield', l2IsLive ? b2(tp.live_antitrap_shield) : b2(tp.paper_antitrap_shield)],
          ['News Blackout', l2IsLive ? b2(tp.live_news_blackout) : b2(tp.paper_news_blackout)],
          ['Dead Rollover', tp.dead_rollover_utc || '21:00-00:29 UTC'],
          ['US Session SL Mult', `${tp.us_session_max_sl_mult ?? 1.25}x`],
          ['Paper DB', l2.db_path || `data/${shortSymPrefix(activeSymbol).toLowerCase()}_${f2Code.toLowerCase()}_paper_trading.sqlite3`],
        ],
      },
    ]);

    renderTables(l2Open, l2Hist, async (pid) => {
      try {
        await apiJson(`/api/l2-paper/positions/${encodeURIComponent(pid)}/close?symbol=${encodeURIComponent(activeSymbol)}`, { method: 'POST' });
        setFeedback(`Đã đóng lệnh ${f2Full} ${pid}.`);
        await fetchAll(true);
      } catch (e) { setFeedback(e.message, true); }
    });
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
        <button type="button" class="btn" id="expPauseBtn-${flowId}">${expEnabled ? `⏸ Tạm dừng ${flowId}` : `▶ Tiếp tục ${flowId}`}</button>
      `,
      () => {
        document.getElementById(`expLiveSwitch-${flowId}`).addEventListener('change', async (e) => {
          try {
            await apiJson(`/api/paper/experimental-flows/${encodeURIComponent(flowId)}/config`, {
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
            await apiJson(`/api/paper/experimental-flows/${encodeURIComponent(flowId)}/config`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ enabled: !expEnabled }),
            });
            setFeedback(`${flowId} đã ${expEnabled ? 'tạm dừng' : 'tiếp tục chạy'}.`);
            await fetchAll(true);
          } catch (err) { setFeedback(err.message, true); }
        });
      }
    );
    document.getElementById('stageStatusText').textContent = `${flow.status || '-'}${flow.last_error ? ' | Lỗi: ' + flow.last_error : ''}`;
    setStageBiasPill(
      flow.trigger_tf, flow.trigger_bias,
      flow.setup_tf, flow.setup_bias,
      flow.macro_tf, flow.macro_bias ?? flow.bias
    );

    const pnl = Number(flow.realized_pnl || 0);
    document.getElementById('stageKpis').innerHTML = `
      <div class="kpi"><div class="kpi-label">Balance / Equity</div><div class="kpi-value">${fmtBalanceEquity(flow.balance, flow.equity, flow.account_currency, flow.account_source !== 'mt5_live')}</div></div>
      <div class="kpi"><div class="kpi-label">Loại POI</div><div class="kpi-value">${esc(flow.poi_kind)}</div></div>
      <div class="kpi"><div class="kpi-label">Khung TF</div><div class="kpi-value">${esc(flow.trigger_tf)}/${esc(flow.setup_tf)}/${esc(flow.macro_tf)}</div></div>
      <div class="kpi"><div class="kpi-label">Thắng / Thua</div><div class="kpi-value">${flow.wins}W / ${flow.losses}L</div></div>
      <div class="kpi"><div class="kpi-label">Realized P&amp;L</div><div class="kpi-value ${pnlClass(pnl)}">${fmtNum(pnl, 2)} USC</div></div>
    `;

    if (forceConfig || state.lastConfigRenderedFlow !== flowId) {
      const matchedPreset = Object.entries(PRESET_MAP).find(([, p]) => p[0] === flow.trigger_tf && p[1] === flow.setup_tf && p[2] === flow.macro_tf)?.[0] || 'custom';
      const isSfp = flow.poi_kind === 'sfp_sweep';
      const isEma = flow.poi_kind === 'ema_pullback';
      const isBo = flow.poi_kind === 'range_breakout';
      const isVRev = flow.poi_kind === 'v_reversal_breakout';
      const isSwDiv = flow.poi_kind === 'swing_sweep_div';
      const isLiqBo = flow.poi_kind === 'liq_breakout';
      const isLiqFlip = flow.poi_kind === 'liq_flip_retest';
      const cExp = flow.constants || {};
      const showAlignField = !isSfp && !isEma && !isVRev && !isSwDiv;
      document.getElementById('stageConfigArea').innerHTML = `
        <div class="cfg-section-title">Cấu hình ${esc(flowId)} (${esc(flow.poi_kind)} · ${esc(flow.symbol)})</div>
        <div class="form-grid">
          <label class="field">Preset Khung<select id="cfgExpPreset">${presetOptionsHtml(matchedPreset)}</select></label>
          <label class="field">Trigger TF<select id="cfgExpTrig">${tfOptionsHtml(flow.trigger_tf)}</select></label>
          <label class="field">Setup TF<select id="cfgExpSetup">${tfOptionsHtml(flow.setup_tf)}</select></label>
          <label class="field">Macro TF<select id="cfgExpMacro">${tfOptionsHtml(flow.macro_tf)}</select></label>
          <label class="field">SL Buffer (ATR)<input type="number" id="cfgExpBuf" step="0.05" value="${flow.buffer_atr_mult}"></label>
          <label class="field">Swing Left<input type="number" id="cfgExpSwing" step="1" value="${flow.swing_left}"></label>
          <label class="field">Primary RR<input type="number" id="cfgExpRr" step="0.1" value="${flow.primary_rr}"></label>
          <label class="field">SL Min Dist (Trống = Auto)<input type="number" id="cfgExpSlMin" step="any" placeholder="Auto (${esc(cExp.sl_min_dist ?? '-')})" value="${flow.sl_min_dist ?? ''}"></label>
          <label class="field">SL Max Dist (Trống = Auto)<input type="number" id="cfgExpSlMax" step="any" placeholder="Auto (${esc(cExp.sl_max_dist ?? '-')})" value="${flow.sl_max_dist ?? ''}"></label>
          <label class="field">TP Floor (Trống = Auto)<input type="number" id="cfgExpTpFloor" step="any" placeholder="Auto (${esc(cExp.tp_floor ?? '-')})" value="${flow.tp_floor ?? ''}"></label>
          <label class="field">TP Ceiling (Trống = Auto)<input type="number" id="cfgExpTpCeil" step="any" placeholder="Auto (${esc(cExp.tp_ceiling ?? '-')})" value="${flow.tp_ceiling ?? ''}"></label>
          <label class="field">Max SL ATR (Trống = Auto)<input type="number" id="cfgExpMaxSlAtr" step="any" placeholder="Auto (${esc(cExp.max_sl_atr ?? '-')})" value="${flow.max_sl_atr ?? ''}"></label>
          <label class="field">Max SL Chase ATR (Trống = Auto)<input type="number" id="cfgExpMaxSlChaseAtr" step="any" placeholder="Auto (${esc(cExp.max_sl_chase_atr ?? '-')})" value="${flow.max_sl_chase_atr ?? ''}"></label>
          <label class="field">Phiên Âu–Mỹ (13–03h VN)<select id="cfgExpLondonNy"><option value="true" ${flow.london_ny_only ? 'selected' : ''}>Chỉ theo phiên</option><option value="false" ${!flow.london_ny_only ? 'selected' : ''}>Chạy 24/24</option></select></label>
          <label class="field">Giờ Bắt Đầu Phiên UTC (Trống = Mặc định)<input type="number" id="cfgExpSessStart" min="0" max="23" step="1" placeholder="Mặc định (06)" value="${flow.session_start_utc ?? ''}"></label>
          <label class="field">Giờ Kết Thúc Phiên UTC (Trống = Mặc định)<input type="number" id="cfgExpSessEnd" min="0" max="23" step="1" placeholder="Mặc định (20)" value="${flow.session_end_utc ?? ''}"></label>
          ${showAlignField ? `<label class="field">Đồng pha Setup == Macro<select id="cfgExpAlign"><option value="true" ${flow.align_setup_bias ? 'selected' : ''}>Bắt buộc đồng pha</option><option value="false" ${!flow.align_setup_bias ? 'selected' : ''}>Không bắt buộc</option></select></label>` : ''}
          ${isSfp ? `
            <label class="field">Min Pool Score<input type="number" id="cfgExpMinScore" step="0.1" value="${flow.min_pool_score ?? 3.0}"></label>
            <label class="field">Min Penetration (ATR)<input type="number" id="cfgExpMinPen" step="0.005" value="${flow.min_penetration_atr ?? 0.04}"></label>
            <label class="field">Max Penetration (ATR)<input type="number" id="cfgExpMaxPen" step="0.05" value="${flow.max_penetration_atr ?? 0.85}"></label>
            <label class="field">Min Wick/Body Ratio<input type="number" id="cfgExpWick" step="0.05" value="${flow.min_wick_body_ratio ?? 1.25}"></label>
            <label class="field">EQH Tolerance (ATR)<input type="number" id="cfgExpEqh" step="0.01" value="${flow.eqh_tolerance_atr ?? 0.12}"></label>
            <label class="field">Ngược Setup<select id="cfgExpCounter"><option value="true" ${flow.allow_counter_setup ? 'selected' : ''}>Cho phép</option><option value="false" ${!flow.allow_counter_setup ? 'selected' : ''}>Cấm ngược</option></select></label>
            <label class="field">Bỏ HTF Swing<select id="cfgExpExclHtf"><option value="true" ${flow.exclude_htf_swing ? 'selected' : ''}>Bỏ HTF Swing</option><option value="false" ${!flow.exclude_htf_swing ? 'selected' : ''}>Giữ HTF Swing</option></select></label>
          ` : isEma ? `
            <label class="field">Min Body (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${flow.displacement_mult}"></label>
            <label class="field">Max Body (x ATR)<input type="number" id="cfgExpMssBody" step="0.05" value="${flow.max_mss_body_atr}"></label>
          ` : isBo ? `
            <label class="field">Breakout Lookback (nến)<input type="number" id="cfgExpLookback" step="1" value="${flow.breakout_lookback ?? 20}"></label>
            <label class="field">Min Body (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${flow.displacement_mult}"></label>
            <label class="field">Max Chase (x ATR)<input type="number" id="cfgExpChase" step="0.1" value="${flow.max_chase_atr}"></label>
          ` : isVRev ? `
            <label class="field">Breakout Lookback (nến)<input type="number" id="cfgExpLookback" step="1" value="${flow.breakout_lookback ?? 18}"></label>
            <label class="field">Min Body (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${flow.displacement_mult}"></label>
            <label class="field">Max Chase (x ATR)<input type="number" id="cfgExpChase" step="0.1" value="${flow.max_chase_atr}"></label>
            <label class="field">Min Stretch 4H (x ATR)<input type="number" id="cfgExpMinStretch" step="0.1" value="${flow.min_stretch_atr ?? 1.0}"></label>
            <label class="field">Max Vượt EMA21 Macro (ATR, Trống = Tắt)<input type="number" id="cfgExpMaxOvE21" step="0.05" placeholder="Tắt" value="${flow.max_macro_e21_overshoot_atr ?? ''}"></label>
            <label class="field">Macro Swing Left<input type="number" id="cfgExpMacroSwing" step="1" value="${flow.macro_swing_left ?? 3}"></label>
          ` : isSwDiv ? `
            <label class="field">Div Lookback (nến)<input type="number" id="cfgExpDivLb" step="5" value="${flow.div_lookback_bars ?? 60}"></label>
            <label class="field">Wilder RSI Period<input type="number" id="cfgExpRsiP" step="1" value="${flow.rsi_period ?? 14}"></label>
            <label class="field">Min ΔRSI<input type="number" id="cfgExpMinRsiDiff" step="0.5" value="${flow.min_rsi_diff ?? 2.0}"></label>
            <label class="field">RSI Extreme Low (&lt;=)<input type="number" id="cfgExpRsiLow" step="1" value="${flow.rsi_extreme_low ?? 38.0}"></label>
            <label class="field">RSI Extreme High (&gt;=)<input type="number" id="cfgExpRsiHigh" step="1" value="${flow.rsi_extreme_high ?? 62.0}"></label>
            <label class="field">Min Mid-RSI Cool<input type="number" id="cfgExpMinRsiCool" step="0.5" value="${flow.min_rsi_mid_cool ?? 6.0}"></label>
            <label class="field">Min Penetration (ATR)<input type="number" id="cfgExpMinPen" step="0.005" value="${flow.min_penetration_atr ?? 0.05}"></label>
            <label class="field">Max Penetration (ATR)<input type="number" id="cfgExpMaxPen" step="0.05" value="${flow.max_penetration_atr ?? 0.90}"></label>
            <label class="field">Min Wick/Body Ratio<input type="number" id="cfgExpWick" step="0.05" value="${flow.min_wick_body_ratio ?? 1.20}"></label>
            <label class="field">Quét 2 Nhịp (Double-Sweep)<select id="cfgExpAllowDblSweep"><option value="true" ${flow.allow_double_sweep ? 'selected' : ''}>Bật (Body Close)</option><option value="false" ${!flow.allow_double_sweep ? 'selected' : ''}>Tắt (Chỉ nhịp 1)</option></select></label>
          ` : isLiqBo ? `
            <label class="field">Min Pool Score<input type="number" id="cfgExpMinScore" step="0.05" value="${flow.min_pool_score ?? 2.75}"></label>
            <label class="field">Min Body (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${flow.displacement_mult ?? 0.60}"></label>
            <label class="field">Min Body/Range Ratio<input type="number" id="cfgExpMinBodyRatio" step="0.05" min="0.1" max="1" value="${flow.min_body_ratio ?? 0.55}"></label>
            <label class="field">Min Penetration (ATR)<input type="number" id="cfgExpMinPen" step="0.01" value="${flow.min_penetration_atr ?? 0.08}"></label>
            <label class="field">Max Chase (x ATR)<input type="number" id="cfgExpChase" step="0.05" value="${flow.max_chase_atr ?? 0.85}"></label>
            <label class="field">EQH Tolerance (ATR)<input type="number" id="cfgExpEqh" step="0.01" value="${flow.eqh_tolerance_atr ?? 0.12}"></label>
            <label class="field">Bỏ HTF Swing<select id="cfgExpExclHtf"><option value="true" ${flow.exclude_htf_swing ? 'selected' : ''}>Bỏ HTF Swing</option><option value="false" ${!flow.exclude_htf_swing ? 'selected' : ''}>Giữ HTF Swing</option></select></label>
          ` : isLiqFlip ? `
            <label class="field">Min Pool Score<input type="number" id="cfgExpMinScore" step="0.05" value="${flow.min_pool_score ?? 2.90}"></label>
            <label class="field">Break Body (x ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${flow.displacement_mult ?? 0.50}"></label>
            <label class="field">Retest Window (nến Trig)<input type="number" id="cfgExpRetestWin" step="1" value="${flow.retest_window_bars ?? 16}"></label>
            <label class="field">Min Break Pen (ATR)<input type="number" id="cfgExpMinPen" step="0.01" value="${flow.min_penetration_atr ?? 0.08}"></label>
            <label class="field">Retest Tol (ATR)<input type="number" id="cfgExpRetestTol" step="0.05" value="${flow.retest_tol_atr ?? 0.25}"></label>
            <label class="field">Max Retest Deep (ATR)<input type="number" id="cfgExpMaxPen" step="0.05" value="${flow.max_penetration_atr ?? 0.60}"></label>
            <label class="field">Max Bounce Chase (ATR)<input type="number" id="cfgExpChase" step="0.05" value="${flow.max_chase_atr ?? 0.85}"></label>
            <label class="field">EQH Tolerance (ATR)<input type="number" id="cfgExpEqh" step="0.01" value="${flow.eqh_tolerance_atr ?? 0.12}"></label>
            <label class="field">Bỏ HTF Swing<select id="cfgExpExclHtf"><option value="true" ${flow.exclude_htf_swing ? 'selected' : ''}>Bỏ HTF Swing</option><option value="false" ${!flow.exclude_htf_swing ? 'selected' : ''}>Giữ HTF Swing</option></select></label>
          ` : `
            <label class="field">Displacement (ATR)<input type="number" id="cfgExpDisp" step="0.05" value="${flow.displacement_mult}"></label>
            <label class="field">Max Chase (ATR)<input type="number" id="cfgExpChase" step="0.1" value="${flow.max_chase_atr}"></label>
            <label class="field">Max MSS Body (ATR)<input type="number" id="cfgExpMssBody" step="0.05" value="${flow.max_mss_body_atr}"></label>
            <label class="field">Zone TTL (nến Setup)<input type="number" id="cfgExpTtl" step="1" value="${flow.zone_ttl_bars}"></label>
            <label class="field">Retest Window (nến Trig)<input type="number" id="cfgExpRetestWin" step="1" value="${flow.retest_window_bars}"></label>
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
          const sessStartF = optNumField('cfgExpSessStart');
          const sessEndF = optNumField('cfgExpSessEnd');
          const payload = {
            trigger_tf: document.getElementById('cfgExpTrig').value,
            setup_tf: document.getElementById('cfgExpSetup').value,
            macro_tf: document.getElementById('cfgExpMacro').value,
            buffer_atr_mult: Number(document.getElementById('cfgExpBuf').value),
            swing_left: Number(document.getElementById('cfgExpSwing').value),
            primary_rr: Number(document.getElementById('cfgExpRr').value),
            london_ny_only: document.getElementById('cfgExpLondonNy').value === 'true',
            session_start_utc: sessStartF.val,
            clear_session_start_utc: sessStartF.clear,
            session_end_utc: sessEndF.val,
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
            payload.min_pool_score = Number(document.getElementById('cfgExpMinScore').value);
            payload.min_penetration_atr = Number(document.getElementById('cfgExpMinPen').value);
            payload.max_penetration_atr = Number(document.getElementById('cfgExpMaxPen').value);
            payload.min_wick_body_ratio = Number(document.getElementById('cfgExpWick').value);
            payload.eqh_tolerance_atr = Number(document.getElementById('cfgExpEqh').value);
            payload.allow_counter_setup = document.getElementById('cfgExpCounter').value === 'true';
            payload.exclude_htf_swing = document.getElementById('cfgExpExclHtf').value === 'true';
          } else if (isEma) {
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_mss_body_atr = Number(document.getElementById('cfgExpMssBody').value);
          } else if (isBo) {
            payload.breakout_lookback = Number(document.getElementById('cfgExpLookback').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
          } else if (isVRev) {
            const maxOvF = optNumField('cfgExpMaxOvE21');
            payload.breakout_lookback = Number(document.getElementById('cfgExpLookback').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.min_stretch_atr = Number(document.getElementById('cfgExpMinStretch').value);
            payload.max_macro_e21_overshoot_atr = maxOvF.val;
            payload.clear_max_macro_e21_overshoot_atr = maxOvF.clear;
            payload.macro_swing_left = Number(document.getElementById('cfgExpMacroSwing').value);
          } else if (isSwDiv) {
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
          } else if (isLiqBo) {
            payload.min_pool_score = Number(document.getElementById('cfgExpMinScore').value);
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.min_body_ratio = Number(document.getElementById('cfgExpMinBodyRatio').value);
            payload.min_penetration_atr = Number(document.getElementById('cfgExpMinPen').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.eqh_tolerance_atr = Number(document.getElementById('cfgExpEqh').value);
            payload.exclude_htf_swing = document.getElementById('cfgExpExclHtf').value === 'true';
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
          } else {
            payload.displacement_mult = Number(document.getElementById('cfgExpDisp').value);
            payload.max_chase_atr = Number(document.getElementById('cfgExpChase').value);
            payload.max_mss_body_atr = Number(document.getElementById('cfgExpMssBody').value);
            payload.zone_ttl_bars = Number(document.getElementById('cfgExpTtl').value);
            payload.retest_window_bars = Number(document.getElementById('cfgExpRetestWin').value);
          }
          await apiJson(`/api/paper/experimental-flows/${encodeURIComponent(flowId)}/config`, {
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
    renderInfoGroups([
      {
        title: `1. Trạng thái & POI ${flowId}`,
        rows: [
          ['Trạng thái chạy', flow.enabled ? 'Đang chạy' : 'Tạm dừng'],
          ['Chế độ thực thi', `${flow.effective_mode || '-'} (yêu cầu: ${flow.execution_mode || '-'})${flow.effective_reason ? ' — ' + flow.effective_reason : ''}`],
          ['Loại POI', flow.poi_kind],
          ['Bias 3 Khung', fmtBiasText(flow.trigger_tf, flow.trigger_bias, flow.setup_tf, flow.setup_bias, flow.macro_tf, flow.macro_bias ?? flow.bias)],
          ['Tín hiệu hiện tại', flow.status || '-'],
          ['Last Error', flow.last_error || 'Không có'],
        ],
      },
      {
        title: '2. Tham số Chiến lược đang dùng',
        rows: flow.poi_kind === 'sfp_sweep' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Min Pool Score / Bỏ HTF Swing', `>= ${flow.min_pool_score ?? 3.0}đ / ${bExp(flow.exclude_htf_swing ?? true)}`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Swing Left', `${flow.swing_left} nến`],
          ['Penetration (Min/Max)', `${flow.min_penetration_atr ?? 0.04}x / ${flow.max_penetration_atr ?? 0.85}x ATR`],
          ['Min Wick/Body Ratio', `${flow.min_wick_body_ratio ?? 1.25}x`],
          ['EQH/EQL Tolerance', `${flow.eqh_tolerance_atr ?? 0.12}x ATR`],
          ['Counter Setup', bExp(flow.allow_counter_setup ?? true)],
        ] : flow.poi_kind === 'ema_pullback' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Điều kiện xu hướng', 'Setup & Macro đồng thuận + EMA21/50'],
          ['Thân nến tiếp diễn', `${flow.displacement_mult}x – ${flow.max_mss_body_atr}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Chỉ đánh phiên Âu–Mỹ (13:00–03:00 VN)', bExp(flow.london_ny_only ?? true)],
        ] : flow.poi_kind === 'range_breakout' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Biên độ hộp (Lookback)', `${flow.breakout_lookback ?? 20} nến ${flow.trigger_tf}`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? true)],
          ['Min Body / Max Chase', `${flow.displacement_mult}x / ${flow.max_chase_atr}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Chỉ đánh phiên Âu–Mỹ (13:00–03:00 VN)', bExp(flow.london_ny_only ?? true)],
        ] : flow.poi_kind === 'v_reversal_breakout' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Điều kiện Sóng V', `${flow.setup_tf} != ${flow.macro_tf} (left=${flow.macro_swing_left ?? 3}) + Close > EMA21(${flow.setup_tf})`],
          ['Lọc Rũ Mạnh (Stretch)', `>= ${flow.min_stretch_atr ?? 1.0}x ATR(${flow.macro_tf}) trong 24h`],
          ['Trần Vượt EMA21 Macro', flow.max_macro_e21_overshoot_atr != null ? `<= ${flow.max_macro_e21_overshoot_atr}x ATR(${flow.macro_tf})` : 'Tắt (Không giới hạn)'],
          ['Biên độ hộp (Lookback)', `${flow.breakout_lookback ?? 18} nến ${flow.trigger_tf}`],
          ['Min Body / Max Chase', `${flow.displacement_mult}x / ${flow.max_chase_atr}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', flow.session_window_label || bExp(flow.london_ny_only ?? false)],
        ] : flow.poi_kind === 'swing_sweep_div' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Intact Swing Left / Lookback', `${flow.swing_left} nến / ${flow.div_lookback_bars ?? 60} nến`],
          ['Wilder RSI Period / Min ΔRSI', `${flow.rsi_period ?? 14} / >= ${flow.min_rsi_diff ?? 2.0}`],
          ['Vùng Cực Trị Pivot 1', `Buy <= ${flow.rsi_extreme_low ?? 38.0} | Sell >= ${flow.rsi_extreme_high ?? 62.0}`],
          ['Hạ nhiệt RSI giữa 2 đỉnh/đáy', `>= ${flow.min_rsi_mid_cool ?? 6.0}đ`],
          ['Quét 2 Nhịp (Double-Sweep)', bExp(flow.allow_double_sweep ?? false)],
          ['Penetration (Min/Max)', `${flow.min_penetration_atr ?? 0.05}x / ${flow.max_penetration_atr ?? 0.90}x ATR`],
          ['Min Wick/Body Ratio', `${flow.min_wick_body_ratio ?? 1.20}x`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', flow.session_window_label || bExp(flow.london_ny_only ?? false)],
        ] : flow.poi_kind === 'liq_breakout' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Min Pool Score / Bỏ HTF Swing', `>= ${flow.min_pool_score ?? 2.75}đ / ${bExp(flow.exclude_htf_swing ?? true)}`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Xung lực nến phá (Body / Body-Range)', `>= ${flow.displacement_mult}x ATR / >= ${Math.round((flow.min_body_ratio ?? 0.55) * 100)}%`],
          ['Độ xuyên phá (Min Pen / Max Chase)', `${flow.min_penetration_atr ?? 0.08}x – ${flow.max_chase_atr ?? 0.85}x ATR`],
          ['EQH/EQL Tolerance', `${flow.eqh_tolerance_atr ?? 0.12}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', flow.session_window_label || bExp(flow.london_ny_only ?? false)],
        ] : flow.poi_kind === 'liq_flip_retest' ? [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Min Pool Score / Bỏ HTF Swing', `>= ${flow.min_pool_score ?? 2.90}đ / ${bExp(flow.exclude_htf_swing ?? false)}`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Nến phá gốc (Disp / Min Pen)', `>= ${flow.displacement_mult}x ATR / >= ${flow.min_penetration_atr ?? 0.08}x ATR`],
          ['Cửa sổ hồi Retest S/R Flip', `${flow.retest_window_bars ?? 16} nến ${flow.trigger_tf}`],
          ['Biên độ chạm Retest (Tol / Max Deep)', `+${flow.retest_tol_atr ?? 0.25}x / -${flow.max_penetration_atr ?? 0.60}x ATR`],
          ['Max Bounce Chase / EQH Tol', `${flow.max_chase_atr ?? 0.85}x / ${flow.eqh_tolerance_atr ?? 0.12}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Cửa sổ phiên giao dịch', flow.session_window_label || bExp(flow.london_ny_only ?? false)],
        ] : [
          ['Khung TF (Trig/Setup/Macro)', `${flow.trigger_tf} / ${flow.setup_tf} / ${flow.macro_tf}`],
          ['Đồng thuận Setup == Macro', bExp(flow.align_setup_bias ?? false)],
          ['Chỉ đánh phiên Âu–Mỹ (13:00–03:00 VN)', bExp(flow.london_ny_only ?? false)],
          ['Displacement Mult', `${flow.displacement_mult}x ATR`],
          ['SL Buffer Mult', `${flow.buffer_atr_mult}x ATR`],
          ['Swing Left', `${flow.swing_left} nến`],
          ['Max Chase', `${flow.max_chase_atr}x ATR`],
          ['Max MSS Body', `${flow.max_mss_body_atr}x ATR`],
          ['Zone TTL / Retest Win', `${flow.zone_ttl_bars} / ${flow.retest_window_bars} nến`],
        ],
      },
      {
        title: '3. Quản trị Rủi ro & Hằng số SL/TP',
        rows: [
          ['Risk / Lệnh', `${c.trade_risk_pct ?? 2}%`],
          ['Max Open / Luồng', `${c.max_open_per_flow ?? 1} lệnh`],
          ['Primary RR', `${flow.primary_rr}R`],
          ['Break-Even Trigger', `${c.break_even_trigger_r ?? 1.2}R`],
          ['Buffer Cap thực tế', `${c.effective_buffer_cap_atr ?? 0.6}x ATR`],
          ['Max SL / Chase (ATR)', `${c.max_sl_atr ?? '-'}x / ${c.max_sl_chase_atr ?? '-'}x ATR`],
          ['SL Dist (AbsMin/Min/Max)', `${c.sl_abs_min_dist ?? '-'} / ${c.sl_min_dist ?? '-'} / ${c.sl_max_dist ?? '-'}`],
          ['TP Range (Floor/Ceiling)', `${c.tp_floor ?? '-'} / ${c.tp_ceiling ?? '-'}`],
        ],
      },
      {
        title: '4. Khiên & Môi trường Thực thi',
        rows: [
          ['Anti-Trap Shield', bExp(c.antitrap_shield)],
          ['News Blackout', bExp(c.news_blackout)],
          ['Dead Rollover', c.dead_rollover_utc || '21:00-00:29 UTC'],
          ['US Session (UTC / SL Mult)', `${c.us_session_hours_utc || '13:00-21:00 UTC'} (${c.us_session_max_sl_mult ?? 1.25}x)`],
          ['Live MT5 Available', flow.live_available ? 'Sẵn sàng' : 'Chưa bật'],
          ['Paper DB', flow.db_path || '-'],
        ],
      },
    ]);

    renderTables(flow.open_positions || [], flow.history || [], async (pid) => {
      try {
        await apiJson(`/api/paper/experimental-flows/${encodeURIComponent(flowId)}/positions/${encodeURIComponent(pid)}/close`, { method: 'POST' });
        setFeedback(`Đã đóng lệnh ${flowId} #${pid}.`);
        await fetchAll(true);
      } catch (e) { setFeedback(e.message, true); }
    });
  }

  function renderMapPlan() {
    const card = document.getElementById('stageMapPlanCard');
    if (!card) return;
    const expFlow = (state.expFlows || []).find(f => f.flow_id === activeFlow);
    const isSweepFlow = activeFlow === 'L2' || (expFlow && ['sfp_sweep', 'liq_breakout', 'liq_flip_retest'].includes(expFlow.poi_kind));
    if (!isSweepFlow) {
      card.style.display = 'none';
      return;
    }
    card.style.display = '';
    const plan = state.mapPlan;
    const sp = plan?.symbol_plan;
    if (!plan || !sp || String(plan.symbol || '').toUpperCase() !== String(activeSymbol).toUpperCase()) {
      card.innerHTML = `<div class="card-header"><h3 class="card-title" style="font-size:14.5px;">🗺️ Map Plan Thanh Khoản · ${esc(activeSymbol)}</h3></div><div class="empty">Đang tải Map Plan...</div>`;
      return;
    }

    const ps = state.paperStatus || {};
    const curSym = (state.symbols || []).find(s => isActiveSym(s.symbol));
    const bidVal = isActiveSym(ps.selected_symbol) ? ps.bid : curSym?.bid;
    const livePx = bidVal != null && Number.isFinite(Number(bidVal)) ? Number(bidVal) : (sp.last_price != null ? Number(sp.last_price) : null);
    const pxDec = (activeSymbol.includes('BTC') || activeSymbol.includes('XAU') || activeSymbol.includes('USTEC') || activeSymbol.includes('NAS100')) ? 2 : ((activeSymbol.includes('JPY') || activeSymbol.includes('USOIL') || activeSymbol.includes('WTI')) ? 3 : 5);

    const dr = sp.dealing_range_4h || {};
    const drHtml = (dr.low != null && dr.high != null)
      ? `<span class="pill">Dealing Range (${esc(String(dr.macro_tf || '4H').toUpperCase())}/${esc(String(dr.setup_tf || '1H').toUpperCase())}): ${fmtNum(dr.low, pxDec)} – ${fmtNum(dr.high, pxDec)} | EQ: ${fmtNum(dr.equilibrium, pxDec)}</span>`
      : '';

    const kls = (sp.key_levels || []).filter(kl => kl && kl.enabled !== false);
    kls.sort((a, b) => Number(b.price || 0) - Number(a.price || 0));

    let rowsHtml = '';
    let insertedMarker = false;
    for (const kl of kls) {
      const px = Number(kl.price || 0);
      if (!insertedMarker && livePx != null && px <= livePx) {
        rowsHtml += `<tr style="background:rgba(139,26,50,0.28);"><td colspan="5" style="text-align:center;color:#f5cbd6;font-weight:700;">📍 Giá hiện tại: ${fmtNum(livePx, pxDec)} (BSL phía trên · SSL phía dưới)</td></tr>`;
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
      rowsHtml += `<tr style="background:rgba(139,26,50,0.28);"><td colspan="5" style="text-align:center;color:#f5cbd6;font-weight:700;">📍 Giá hiện tại: ${fmtNum(livePx, pxDec)}</td></tr>`;
    }

    const azs = (sp.avoid_zones || []).filter(az => az && az.enabled !== false);
    const azHtml = azs.length > 0
      ? `<div style="margin-top:10px;display:flex;flex-wrap:wrap;gap:6px;">${azs.map(az => `<span class="pill" style="border-color:rgba(245,158,11,0.45);color:#fbbf24;">⚠️ Avoid Zone: ${fmtNum(az.lower, pxDec)}–${fmtNum(az.upper, pxDec)} (min ${az.min_pool_score}đ) · ${esc(az.reason || '')}</span>`).join('')}</div>`
      : '';

    const activeNews = (plan.news_blackout_windows || []).filter(w => w.active_now);
    const newsHtml = activeNews.length > 0
      ? `<div style="margin-top:8px;display:flex;flex-wrap:wrap;gap:6px;">${activeNews.map(w => `<span class="pill" style="border-color:rgba(239,68,68,0.45);color:#fca5a5;">📰 News Blackout: ${esc(w.title)} (${esc(w.start_vn)}–${esc(w.end_vn)})</span>`).join('')}</div>`
      : '';

    card.innerHTML = `
      <div class="card-header">
        <h3 class="card-title" style="font-size:14.5px;">🗺️ Map Plan Thanh Khoản · ${esc(activeSymbol)} (${kls.length} Key Levels)</h3>
        ${drHtml}
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Chiều</th><th>Mức giá</th><th>Cách giá</th><th>Điểm</th><th>Nhãn &amp; Khung</th></tr>
          </thead>
          <tbody>
            ${rowsHtml || '<tr><td colspan="5" class="empty">Chưa có key levels nào trên Map Plan.</td></tr>'}
          </tbody>
        </table>
      </div>
      ${azHtml}
      ${newsHtml}
    `;
  }

  function renderActiveStage(forceConfig = false) {
    const allowedFlows = flowsForSymbol(activeSymbol);
    if (!allowedFlows.includes(activeFlow)) {
      activeFlow = allowedFlows[0] || 'L1';
      localStorage.setItem('xau_active_flow', activeFlow);
    }
    renderHeader();
    renderTabBadges();
    if (activeFlow === 'L1') renderL1(forceConfig);
    else if (activeFlow === 'L2') renderL2(forceConfig);
    else renderExperimental(activeFlow, forceConfig);
    renderMapPlan();
    setFeedback(state.feedback.text, state.feedback.err);
  }

  let isFetching = false;
  let pollTick = 0;

  async function fetchAll(forceConfig = false) {
    if (isFetching && !forceConfig) return;
    isFetching = true;
    pollTick += 1;
    const needHeavy = forceConfig || pollTick % 4 === 1;
    const needMap = needHeavy || !state.mapPlan || String(state.mapPlan.symbol || '').toUpperCase() !== String(activeSymbol).toUpperCase();
    try {
      const [ps, syms, l1St, autoSt, l2St, exp, planRes] = await Promise.allSettled([
        apiJson('/api/paper/status'),
        needHeavy ? apiJson('/api/paper/symbols') : Promise.resolve(null),
        apiJson(`/api/l1-paper/status?symbol=${encodeURIComponent(activeSymbol)}`),
        apiJson(`/api/paper/auto/status?symbol=${encodeURIComponent(activeSymbol)}`),
        apiJson(`/api/l2-paper/status?symbol=${encodeURIComponent(activeSymbol)}`),
        apiJson('/api/paper/experimental-flows'),
        needMap ? apiJson(`/api/plan?symbol=${encodeURIComponent(activeSymbol)}`) : Promise.resolve(null),
      ]);
      if (ps.status === 'fulfilled' && ps.value) state.paperStatus = ps.value;
      if (syms.status === 'fulfilled' && syms.value) state.symbols = syms.value;
      if (l1St.status === 'fulfilled' && l1St.value) state.l1Status = l1St.value;
      if (autoSt.status === 'fulfilled' && autoSt.value) state.autoStatus = autoSt.value;
      if (l2St.status === 'fulfilled' && l2St.value) state.l2Status = l2St.value;
      if (exp.status === 'fulfilled' && exp.value) state.expFlows = exp.value.flows || [];
      if (planRes.status === 'fulfilled' && planRes.value) state.mapPlan = planRes.value;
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
        activeFlow = allowedFlows[0] || 'L1';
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

  fetchAll(true);
  setInterval(() => {
    if (!document.hidden) fetchAll(false);
  }, 5000);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) fetchAll(true);
  });
})();
