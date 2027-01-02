(() => {
  let activeTab = 'overview';
  let scoreFilter = 'all';
  let lastPayload = null;

  const esc = (v) => String(v ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');

  async function fetchWithTimeout(url, options = {}, timeoutMs = 15000) {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      return await fetch(url, { ...options, signal: ctrl.signal });
    } finally {
      clearTimeout(timer);
    }
  }

  const VN_TIME_ZONE = 'Asia/Ho_Chi_Minh';

  function fmtDateTimeVn(val) {
    if (val == null || val === '') return '-';
    let raw = String(val).trim();
    if (!raw) return '-';
    let normalized = raw.includes('T') ? raw : raw.replace(' ', 'T');
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(normalized) && !/(?:Z|[+-]\d{2}:?\d{2})$/i.test(normalized)) {
      normalized += 'Z';
    }
    const d = new Date(normalized);
    if (Number.isNaN(d.getTime())) return raw;
    const p = new Intl.DateTimeFormat('en-GB', {
      timeZone: VN_TIME_ZONE,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    }).formatToParts(d).reduce((acc, item) => {
      acc[item.type] = item.value;
      return acc;
    }, {});
    if (p.hour === '24') p.hour = '00';
    return `${p.day}/${p.month}/${p.year} ${p.hour}:${p.minute}:${p.second}`;
  }

  const fmtSigned = (v, unit = ' USC') => {
    const n = Number(v || 0);
    const cls = n > 0.01 ? 'rpt-pos' : (n < -0.01 ? 'rpt-neg' : 'muted');
    return `<span class="${cls}">${n >= 0 ? '+' : ''}${n.toFixed(1)}${unit}</span>`;
  };

  function setupCanvas(id) {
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

  function drawSymbolChart(summary) {
    const sc = setupCanvas('maChartSymbol');
    if (!sc) return;
    const { ctx, w, h } = sc;
    const bySym = summary?.by_symbol || {};
    const entries = Object.entries(bySym);
    const metaEl = document.getElementById('maSymbolChartMeta');

    if (entries.length === 0) {
      if (metaEl) metaEl.textContent = '0 mã';
      return;
    }

    const vals = entries.map(([, d]) => Number(d.net_usc || 0));
    const minY = Math.min(0, ...vals);
    const maxY = Math.max(0, ...vals);
    const spanY = Math.max(1, maxY - minY);
    const padL = 52;
    const padR = 14;
    const padT = 22;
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
      ctx.fillText(val.toFixed(0), padL - 6, gy);
    }

    ctx.strokeStyle = 'rgba(221, 214, 254, 0.45)';
    ctx.beginPath();
    ctx.moveTo(padL, zeroY);
    ctx.lineTo(w - padR, zeroY);
    ctx.stroke();

    const slotW = cw / entries.length;
    const barW = Math.max(16, Math.min(42, slotW * 0.56));
    entries.forEach(([sym, d], i) => {
      const v = Number(d.net_usc || 0);
      const bx = padL + i * slotW + (slotW - barW) / 2;
      const vy = padT + ((maxY - v) / spanY) * ch;
      const bh = Math.max(2, Math.abs(vy - zeroY));
      const by = v >= 0 ? vy : zeroY;

      ctx.fillStyle = v >= 0 ? '#34d399' : '#fb7185';
      ctx.beginPath();
      ctx.roundRect ? ctx.roundRect(bx, by, barW, bh, 3) : ctx.rect(bx, by, barW, bh);
      ctx.fill();

      ctx.fillStyle = v >= 0 ? '#a7f3d0' : '#fecdd3';
      ctx.font = '600 10px "JetBrains Mono", monospace';
      ctx.textAlign = 'center';
      ctx.textBaseline = v >= 0 ? 'bottom' : 'top';
      ctx.fillText(`${v >= 0 ? '+' : ''}${v.toFixed(0)}`, bx + barW / 2, v >= 0 ? by - 3 : by + bh + 3);

      ctx.fillStyle = '#e0e7ff';
      ctx.font = '700 10.5px "JetBrains Mono", monospace';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'top';
      ctx.fillText(sym.replace(/c$/i, ''), bx + barW / 2, h - padB + 8);
    });

    const total = vals.reduce((a, b) => a + b, 0);
    if (metaEl) metaEl.textContent = `Tổng: ${total >= 0 ? '+' : ''}${total.toFixed(1)} USC`;
  }

  function drawExitChart(summary) {
    const sc = setupCanvas('maChartExit');
    if (!sc) return;
    const { ctx, w, h } = sc;
    const auto = summary?.overall_auto || {};
    const metaEl = document.getElementById('maExitChartMeta');

    const items = [
      { label: 'TP Đầy đủ', val: Number(auto.tp_cnt || 0), color: '#34d399' },
      { label: 'Trailing / Partial', val: Number(auto.trail_cnt || 0), color: '#60a5fa' },
      { label: 'Hòa vốn (BE)', val: Number(auto.be_cnt || 0), color: '#fbbf24' },
      { label: 'SL Gốc', val: Number(auto.sl_cnt || 0), color: '#fb7185' },
    ].filter(x => x.val > 0);

    const total = items.reduce((s, x) => s + x.val, 0);
    if (total === 0) {
      if (metaEl) metaEl.textContent = '0 lệnh';
      ctx.fillStyle = '#a8b2d8';
      ctx.font = '500 12.5px "Be Vietnam Pro", sans-serif';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText('Chưa có dữ liệu thoát lệnh.', w / 2, h / 2);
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
    ctx.fillText(String(auto.n || total), cx, cy - 8);
    ctx.fillStyle = '#a8b2d8';
    ctx.font = '600 10.5px "Be Vietnam Pro", sans-serif';
    ctx.fillText(`WR ${Number(auto.wr || 0).toFixed(1)}%`, cx, cy + 12);

    const legX = cx + rOut + 24;
    const rowH = Math.min(36, (h - 24) / items.length);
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

    if (metaEl) metaEl.textContent = `Trail giữ lãi: +${Number(auto.trail_saved_usd || 0).toFixed(2)} USD`;
  }

  function renderMarkdown(md) {
    if (!md) return '<div class="muted">Chưa có nội dung báo cáo Markdown.</div>';
    const lines = md.replace(/\r\n/g, '\n').split('\n');
    let html = '';
    let inList = false;
    let inCode = false;
    let tableRows = [];

    const inlineFmt = (txt) => esc(txt)
      .replace(/`([^`]+)`/g, '<code>$1</code>')
      .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
      .replace(/\*([^*]+)\*/g, '<em>$1</em>');

    const flushList = () => {
      if (inList) {
        html += '</ul>';
        inList = false;
      }
    };
    const flushTable = () => {
      if (tableRows.length === 0) return;
      const rows = tableRows.filter(r => !/^\|[\s:\-|]+\|$/.test(r.trim()));
      if (rows.length > 0) {
        const parseCells = (r) => r.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(c => c.trim());
        const head = parseCells(rows[0]);
        html += '<div class="ma-md-table-wrap"><table><thead><tr>' + head.map(c => `<th>${inlineFmt(c)}</th>`).join('') + '</tr></thead><tbody>';
        for (let i = 1; i < rows.length; i++) {
          const cells = parseCells(rows[i]);
          html += '<tr>' + cells.map(c => `<td>${inlineFmt(c)}</td>`).join('') + '</tr>';
        }
        html += '</tbody></table></div>';
      }
      tableRows = [];
    };

    for (const line of lines) {
      const t = line.trim();
      if (t.startsWith('```')) {
        flushList();
        flushTable();
        if (!inCode) {
          html += '<pre><code>';
          inCode = true;
        } else {
          html += '</code></pre>';
          inCode = false;
        }
        continue;
      }
      if (inCode) {
        html += esc(line) + '\n';
        continue;
      }
      if (t.startsWith('|') && t.endsWith('|')) {
        flushList();
        tableRows.push(t);
        continue;
      }
      flushTable();

      if (!t) {
        flushList();
        continue;
      }
      if (t.startsWith('### ')) {
        flushList();
        html += `<h3>${inlineFmt(t.slice(4))}</h3>`;
      } else if (t.startsWith('## ')) {
        flushList();
        html += `<h2>${inlineFmt(t.slice(3))}</h2>`;
      } else if (t.startsWith('# ')) {
        flushList();
        html += `<h1>${inlineFmt(t.slice(2))}</h1>`;
      } else if (t.startsWith('> ')) {
        flushList();
        html += `<blockquote>${inlineFmt(t.slice(2))}</blockquote>`;
      } else if (t.startsWith('- ') || t.startsWith('* ')) {
        if (!inList) {
          html += '<ul>';
          inList = true;
        }
        html += `<li>${inlineFmt(t.slice(2))}</li>`;
      } else {
        flushList();
        html += `<p>${inlineFmt(t)}</p>`;
      }
    }
    flushList();
    flushTable();
    if (inCode) html += '</code></pre>';
    return html;
  }

  const VERDICT_META = {
    PROMOTE_TO_LIVE: {
      cls: 'promote',
      label: '🟢 Đủ chuẩn bật THẬT',
      desc: 'Mô phỏng đạt chuẩn: ≥15 lệnh, PF ≥ 1.30, lãi dương, sụt giảm ≤12% và tỷ lệ SL <60%.',
    },
    DEMOTE_TO_PAPER: {
      cls: 'demote',
      label: '🔴 Gợi ý hạ về MÔ PHỎNG',
      desc: 'Hiệu suất lệnh thật suy thoái: ≥10 lệnh và PF < 0.85 hoặc lỗ kèm SL ≥ 65%.',
    },
    LIVE_WARMING_UP: {
      cls: 'hold',
      label: '🟡 MT5 Thật ít mẫu',
      desc: 'Đang tích lũy đủ mẫu lệnh thật (cần tối thiểu 8 lệnh) để đánh giá ổn định.',
    },
    KEEP_LIVE: {
      cls: 'wait',
      label: '✅ Giữ MT5 Thật ổn định',
      desc: 'Hiệu suất lệnh thật đang ổn định, chưa có dấu hiệu suy thoái.',
    },
    ACCUMULATING_PAPER: {
      cls: 'hold',
      label: '⏳ Tích lũy mẫu Mô phỏng',
      desc: 'Cần tối thiểu 15 lệnh mô phỏng đã đóng để xét nâng lên tài khoản thật.',
    },
    KEEP_IN_PAPER: {
      cls: 'wait',
      label: '🧪 Giữ Mô phỏng theo dõi',
      desc: 'Chưa vượt ngưỡng nâng cấp lên tài khoản thật, tiếp tục theo dõi.',
    },
    OFF: {
      cls: 'wait',
      label: '⏸️ Đang tắt',
      desc: 'Luồng đang tạm tắt chủ đích.',
    },
  };

  function formatSlDrift(d) {
    if (!d) return '-';
    if (typeof d === 'string') return d;
    const status = String(d.drift_status || 'INSUFFICIENT_SAMPLE');
    const n = Number(d.n || 0);
    const days = Number(d.active_days || 0);
    if (status === 'INSUFFICIENT_SAMPLE') {
      return `⏳ Ít mẫu (${n} lệnh/${days} ngày)`;
    }
    const prior = Number(d.prior_sl_pct || 0).toFixed(0);
    const tail = Number(d.tail_sl_pct || 0).toFixed(0);
    const slope = Number(d.daily_sl_slope_pct_per_day || 0);
    const slopeTxt = `${slope >= 0 ? '+' : ''}${slope.toFixed(1)}%/ngày`;
    if (status === 'CREEPING_SL_ALERT') {
      return `🔴 SL tăng dần (${prior}%→${tail}%, ${slopeTxt})`;
    }
    if (status === 'WATCH') {
      return `🟡 Theo dõi (${prior}%→${tail}%, ${slopeTxt})`;
    }
    if (status === 'IMPROVING') {
      return `🟢 Giảm SL (${prior}%→${tail}%, ${slopeTxt})`;
    }
    return `✅ Ổn định (${prior}%→${tail}%, ${slopeTxt})`;
  }

  function renderVerdictBadge(v, badgeText, noteText) {
    const raw = String(v || '').trim();
    const key = raw.toUpperCase();
    const meta = VERDICT_META[key];
    let cls = meta ? meta.cls : 'wait';
    let label = meta ? meta.label : (badgeText || raw || '-');
    if (!meta) {
      if (raw.includes('PROMOTE')) cls = 'promote';
      else if (raw.includes('DEMOTE') || raw.includes('Hạ')) cls = 'demote';
      else if (raw.includes('mẫu nhỏ') || raw.includes('WARMING')) cls = 'hold';
    }
    const title = noteText || (meta ? meta.desc : label);
    const subNote = noteText || (meta ? meta.desc : '');
    return `<div style="display:flex; flex-direction:column; gap:3px; align-items:flex-start;">
      <span class="ma-verdict ${cls}" title="${esc(title)}" style="cursor:help;">${esc(label)}</span>
      ${subNote ? `<span class="muted" style="font-size:11px; line-height:1.3; white-space:normal; max-width:260px;">${esc(subNote)}</span>` : ''}
    </div>`;
  }

  function renderScorecard() {
    const body = document.getElementById('maScoreBody');
    if (!body || !lastPayload) return;
    const rows = (lastPayload.summary?.flow_promotion_scorecard || []).filter(r => {
      const m = String(r.configured_mode || r.mode || '').toLowerCase();
      const v = String(r.verdict || '');
      if (scoreFilter === 'live') return m === 'live';
      if (scoreFilter === 'paper') return m === 'paper';
      if (scoreFilter === 'alert') return v.includes('PROMOTE') || v.includes('DEMOTE') || v.includes('Hạ') || v.includes('Gợi ý');
      return true;
    });

    if (rows.length === 0) {
      body.innerHTML = '<tr><td colspan="6" class="muted" style="text-align:center;">Không có luồng nào khớp bộ lọc.</td></tr>';
      return;
    }

    body.innerHTML = rows.map(r => {
      const lv = r.live_30d || r.live_stats || {};
      const pp = r.paper_30d || r.paper_stats || {};
      const modeRaw = String(r.configured_mode || r.mode || '').toUpperCase();
      const isLive = modeRaw === 'LIVE';
      const modeLabel = modeRaw === 'LIVE' ? 'THẬT' : (modeRaw === 'PAPER' ? 'MÔ PHỎNG' : (modeRaw === 'OFF' ? 'TẮT' : (modeRaw || '-')));
      const lvN = Number(lv.n || 0);
      const ppN = Number(pp.n || 0);
      const lvTxt = lvN ? `${lvN} · ${Number(lv.wr || 0).toFixed(1)}% · PF ${Number(lv.pf || 0).toFixed(2)} · ${fmtSigned(lv.net_usc)}` : '<span class="muted">0 lệnh</span>';
      const ppTxt = ppN ? `${ppN} · ${Number(pp.wr || 0).toFixed(1)}% · PF ${Number(pp.pf || 0).toFixed(2)} · DD ${Number(pp.max_dd_usc || (Number(pp.max_dd_usd || 0) * 100)).toFixed(0)} · ${fmtSigned(pp.net_usc)}` : '<span class="muted">0 lệnh</span>';
      const driftTxt = r.sl_drift_badge || formatSlDrift(r.sl_drift);
      return `
        <tr>
          <td><strong>${esc(r.symbol)} ${esc(r.flow_id)}</strong></td>
          <td><span class="rpt-badge ${isLive ? 'live' : 'paper'}">${esc(modeLabel)}</span></td>
          <td style="font-family:var(--font-mono); font-size:12px;">${lvTxt}</td>
          <td style="font-family:var(--font-mono); font-size:12px;">${ppTxt}</td>
          <td class="muted" style="white-space:normal; min-width:170px;">${esc(driftTxt)}</td>
          <td>${renderVerdictBadge(r.verdict, r.badge, r.note)}</td>
        </tr>
      `;
    }).join('');
  }

  function renderAll(payload) {
    lastPayload = payload;
    const s = payload.summary || {};
    const auto = s.overall_auto || {};
    const paper = s.overall_paper_isolated || {};
    const manual = s.overall_manual || {};

    const genEl = document.getElementById('maGeneratedBadge');
    if (genEl) genEl.textContent = `Cập nhật (UTC+7): ${payload.generated_at_vn || fmtDateTimeVn(s.generated_at)}`;
    const winEl = document.getElementById('maWindowBadge');
    if (winEl) winEl.textContent = `Kỳ: ${s.window_days || 30} ngày`;

    const sel = document.getElementById('maFileSelect');
    if (sel && Array.isArray(payload.files)) {
      const cur = payload.selected_file || 'monthly_strategy_audit_latest.md';
      sel.innerHTML = payload.files.map(f => `<option value="${esc(f)}" ${f === cur ? 'selected' : ''}>${esc(f)}</option>`).join('');
    }

    const kpiEl = document.getElementById('maKpiGrid');
    if (kpiEl) {
      kpiEl.innerHTML = `
        <div class="rpt-kpi live-box">
          <div class="rpt-kpi-lbl">🔴 Auto SMC Live MT5</div>
          <div class="rpt-kpi-val">${Number(auto.n || 0)} <span style="font-size:13px; color:var(--muted);">(${Number(auto.wins || 0)}W / ${Number(auto.losses || 0)}L)</span></div>
          <div class="rpt-kpi-sub">WR: <strong>${Number(auto.wr || 0).toFixed(1)}%</strong> · PF: <strong>${Number(auto.pf || 0).toFixed(2)}</strong> · Net: ${fmtSigned(auto.net_usc)}</div>
        </div>
        <div class="rpt-kpi paper-box">
          <div class="rpt-kpi-lbl">🧪 Paper Cô lập</div>
          <div class="rpt-kpi-val">${Number(paper.n || 0)} <span style="font-size:13px; color:var(--muted);">(${Number(paper.wins || 0)}W / ${Number(paper.losses || 0)}L)</span></div>
          <div class="rpt-kpi-sub">WR: <strong>${Number(paper.wr || 0).toFixed(1)}%</strong> · PF: <strong>${Number(paper.pf || 0).toFixed(2)}</strong> · Net: ${fmtSigned(paper.net_usc)}</div>
        </div>
        <div class="rpt-kpi">
          <div class="rpt-kpi-lbl">✋ Lệnh Thủ công (Tách biệt)</div>
          <div class="rpt-kpi-val">${Number(manual.n || 0)}</div>
          <div class="rpt-kpi-sub">Net PnL: ${fmtSigned(manual.net_usc)} ($${Number(manual.net_usd || 0).toFixed(2)})</div>
        </div>
        <div class="rpt-kpi">
          <div class="rpt-kpi-lbl">📡 Nhật ký Gate &amp; Tuning</div>
          <div class="rpt-kpi-val">${Number(s.journal_signals || 0)} <span style="font-size:13px; color:var(--muted);">(${Number(s.journal_blocked || 0)} chặn)</span></div>
          <div class="rpt-kpi-sub">Số lần đổi tham số 30d: <strong>${Number(s.param_changes_count || 0)}</strong></div>
        </div>
      `;
    }

    const flagsBox = document.getElementById('maFlagsBox');
    if (flagsBox) {
      const flags = s.flags || [];
      flagsBox.innerHTML = flags.length === 0
        ? '<span class="ma-flag ok">✅ Không có cờ cảnh báo cấu trúc nào trong kỳ.</span>'
        : flags.map(fl => `<span class="ma-flag">⚠️ ${esc(fl)}</span>`).join('');
    }

    const symBody = document.getElementById('maSymbolBody');
    if (symBody) {
      const rows = Object.entries(s.by_symbol || {});
      symBody.innerHTML = rows.map(([sym, d]) => `
        <tr>
          <td><strong>${esc(sym)}</strong></td>
          <td class="muted">${esc(d.role || '-')}</td>
          <td class="muted" style="font-family:var(--font-mono); font-size:11.5px;">${esc(d.params || '-')}</td>
          <td>${Number(d.n || 0)}</td>
          <td>${d.wr != null ? Number(d.wr).toFixed(1) + '%' : '-'}</td>
          <td>${d.pf != null ? Number(d.pf).toFixed(2) : '-'}</td>
          <td>${d.payoff != null ? Number(d.payoff).toFixed(2) : '-'}</td>
          <td style="font-family:var(--font-mono);">${Number(d.tp_cnt || 0)}/${Number(d.trail_cnt || 0)}/${Number(d.be_cnt || 0)}/${Number(d.sl_cnt || 0)}</td>
          <td class="rpt-neg">${Number(d.max_dd_usd || 0).toFixed(2)} USD</td>
          <td style="font-family:var(--font-mono);">${fmtSigned(d.net_usc)}</td>
        </tr>
      `).join('');
    }

    const scBadge = document.getElementById('maScoreBadge');
    if (scBadge) scBadge.textContent = `${(s.flow_promotion_scorecard || []).length} luồng`;
    renderScorecard();

    const shBody = document.getElementById('maShieldBody');
    if (shBody) {
      const shEntries = Object.entries(s.antitrap_shield_by_symbol || {});
      shBody.innerHTML = shEntries.length === 0
        ? '<tr><td colspan="6" class="muted">Chưa có dữ liệu Anti-Trap Shield.</td></tr>'
        : shEntries.map(([sym, d]) => {
            const netR = Number(d.net_r || 0);
            const cls = netR >= 0 ? 'rpt-pos' : 'rpt-neg';
            return `
              <tr>
                <td><strong>${esc(sym)}</strong></td>
                <td>${Number(d.blocked || 0)}</td>
                <td class="rpt-pos">${Number(d.saved_sl || 0)}</td>
                <td class="rpt-neg">${Number(d.clipped_win || 0)}</td>
                <td class="${cls}" style="font-family:var(--font-mono);">${netR >= 0 ? '+' : ''}${netR.toFixed(2)}R</td>
                <td class="muted">${esc(d.verdict || '-')}</td>
              </tr>
            `;
          }).join('');
    }

    const rgBody = document.getElementById('maRegimeBody');
    if (rgBody) {
      const rgEntries = Object.entries(s.regime_calibration_group2 || {});
      rgBody.innerHTML = rgEntries.length === 0
        ? '<tr><td colspan="7" class="muted">Chưa có dữ liệu hiệu chuẩn Regime.</td></tr>'
        : rgEntries.map(([sym, d]) => `
            <tr>
              <td><strong>${esc(sym)}</strong></td>
              <td style="font-family:var(--font-mono);">${esc(d.ref_atr_15m ?? '-')}</td>
              <td style="font-family:var(--font-mono);">${esc(d.rolling_med ?? '-')} / ${esc(d.rolling_p85 ?? '-')}</td>
              <td style="font-family:var(--font-mono);">${esc(d.scale ?? '-')}x</td>
              <td style="font-family:var(--font-mono);">${esc(d.dyn_min ?? '-')} – ${esc(d.dyn_max ?? '-')}</td>
              <td style="font-family:var(--font-mono);">${esc(d.floor_pct ?? 0)}% / ${esc(d.struct_pct ?? 0)}% / ${esc(d.ceil_pct ?? 0)}%</td>
              <td class="muted">${esc(d.recommendation || d.status || '-')}</td>
            </tr>
          `).join('');
    }

    const mdBody = document.getElementById('maMarkdownBody');
    if (mdBody) mdBody.innerHTML = renderMarkdown(payload.markdown || '');

    const patchBox = document.getElementById('maPatchJson');
    const patchSum = document.getElementById('maPatchSummary');
    const approveBtn = document.getElementById('maApproveRestartBtn');
    const pPatch = payload.pending_patch || null;
    if (patchBox) {
      patchBox.value = pPatch ? JSON.stringify(pPatch, null, 2) : '';
    }
    if (patchSum) {
      const planCnt = pPatch && pPatch.plan_overrides ? Object.keys(pPatch.plan_overrides).length : 0;
      const flowCnt = pPatch && Array.isArray(pPatch.flow_mode_changes) ? pPatch.flow_mode_changes.length : 0;
      if (pPatch && (planCnt > 0 || flowCnt > 0)) {
        patchSum.innerHTML = `<span class="rpt-pos">Tìm thấy đề xuất hiệu chỉnh:</span> ${esc(pPatch.summary || '')} (<strong>${planCnt}</strong> mã Plan · <strong>${flowCnt}</strong> luồng)`;
      } else {
        patchSum.innerHTML = 'Chưa có hiệu chỉnh cấu hình tự động trong báo cáo đang xem (hoặc AI khuyến nghị giữ nguyên kiến trúc).';
      }
    }
    if (approveBtn) {
      approveBtn.disabled = false;
    }

    if (activeTab === 'overview') {
      requestAnimationFrame(() => {
        drawSymbolChart(s);
        drawExitChart(s);
      });
    }
  }

  let isLoadingAudit = false;

  async function loadMonthlyAudit(fileName) {
    if (isLoadingAudit && !fileName) return;
    isLoadingAudit = true;
    const st = document.getElementById('maStatusText');
    if (st) st.textContent = 'Đang tải dữ liệu...';
    try {
      const q = fileName ? `?file=${encodeURIComponent(fileName)}` : '';
      const res = await fetchWithTimeout(`/api/monthly-audit${q}`, { cache: 'no-store' }, 15000);
      if (!res.ok) {
        if (st) st.textContent = `Lỗi tải báo cáo (${res.status})`;
        return;
      }
      const data = await res.json();
      renderAll(data);
      if (st) st.textContent = '';
    } catch (err) {
      if (st) st.textContent = err && err.name === 'AbortError' ? 'Quá thời gian chờ tải báo cáo tháng.' : 'Lỗi kết nối API báo cáo tháng.';
    } finally {
      isLoadingAudit = false;
    }
  }

  document.querySelectorAll('#maScreenNav .screen-tab').forEach(btn => {
    btn.addEventListener('click', () => {
      const tab = btn.getAttribute('data-tab');
      if (!tab) return;
      activeTab = tab;
      document.querySelectorAll('#maScreenNav .screen-tab').forEach(b => b.classList.toggle('active', b === btn));
      document.querySelectorAll('.screen-panel').forEach(p => p.classList.toggle('active', p.id === `ma-tab-${tab}`));
      if (tab === 'overview' && lastPayload) {
        requestAnimationFrame(() => {
          drawSymbolChart(lastPayload.summary || {});
          drawExitChart(lastPayload.summary || {});
        });
      }
    });
  });

  document.querySelectorAll('#maScoreFilterBar .rpt-chip').forEach(btn => {
    btn.addEventListener('click', () => {
      scoreFilter = btn.getAttribute('data-filter') || 'all';
      document.querySelectorAll('#maScoreFilterBar .rpt-chip').forEach(b => b.classList.toggle('active', b === btn));
      renderScorecard();
    });
  });

  const fileSel = document.getElementById('maFileSelect');
  if (fileSel) {
    fileSel.addEventListener('change', () => loadMonthlyAudit(fileSel.value));
  }

  const runBtn = document.getElementById('maRunAuditBtn');
  const runAiBtn = document.getElementById('maRunAiAuditBtn');
  const runDailyAiBtn = document.getElementById('maRunDailyAiBtn');
  const toggleLlmBtn = document.getElementById('maToggleLlmBtn');
  const llmPanel = document.getElementById('maLlmPanel');
  const llmModel = document.getElementById('maLlmModel');
  const llmStatus = document.getElementById('maLlmKeyStatus');
  const llmFeedback = document.getElementById('maLlmFeedback');
  const saveLlmBtn = document.getElementById('maSaveLlmBtn');

  function applyLlmUi(cfg) {
    if (!cfg) return;
    if (llmModel) llmModel.value = cfg.model || 'gemini-4-carbon';
    if (llmStatus) {
      llmStatus.textContent = 'Trạng thái: Sẵn sàng (agy CLI)';
      llmStatus.style.color = '#a7f3d0';
    }
    if (toggleLlmBtn) {
      toggleLlmBtn.textContent = `🤖 AI: ${cfg.model || 'agy CLI'}`;
    }
  }

  async function loadLlmConfig() {
    try {
      const res = await fetchWithTimeout('/api/monthly-audit/llm-config', { cache: 'no-store' }, 10000);
      if (!res.ok) return;
      applyLlmUi(await res.json());
    } catch (_) {}
  }

  if (toggleLlmBtn && llmPanel) {
    toggleLlmBtn.addEventListener('click', () => {
      llmPanel.style.display = llmPanel.style.display === 'none' ? 'block' : 'none';
    });
  }

  if (saveLlmBtn) {
    saveLlmBtn.addEventListener('click', async () => {
      if (llmFeedback) llmFeedback.textContent = 'Đang lưu cấu hình...';
      try {
        const res = await fetch('/api/monthly-audit/llm-config', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: llmModel?.value || '',
          }),
        });
        if (!res.ok) {
          if (llmFeedback) llmFeedback.textContent = `Lỗi lưu cấu hình (${res.status}).`;
          return;
        }
        const cfg = await res.json();
        applyLlmUi(cfg);
        if (llmFeedback) llmFeedback.textContent = `✓ Đã lưu model agy: ${cfg.model}.`;
      } catch (_) {
        if (llmFeedback) llmFeedback.textContent = 'Lỗi kết nối khi lưu cấu hình agy.';
      }
    });
  }

  async function executeMonthlyRun(withAi) {
    const st = document.getElementById('maStatusText');
    if (runBtn) runBtn.disabled = true;
    if (runAiBtn) runAiBtn.disabled = true;
    if (withAi && runAiBtn) runAiBtn.textContent = '⏳ Đang kiểm toán + AI...';
    if (!withAi && runBtn) runBtn.textContent = '⏳ Đang chạy 30d...';
    if (st) st.textContent = withAi ? 'Đang tổng hợp số liệu & gọi AI viết Mục 8...' : 'Đang tổng hợp số liệu Read-Only...';
    try {
      const res = await fetch(`/api/monthly-audit/run?days=30&with_ai=${withAi ? 'true' : 'false'}`, { method: 'POST' });
      if (!res.ok) {
        if (st) st.textContent = `Không thể chạy kiểm toán (${res.status}).`;
        return;
      }
      const data = await res.json();
      renderAll(data);
      const aiRes = data.ai_result || {};
      if (withAi) {
        if (aiRes.status === 'ok') {
          if (st) st.textContent = `✓ ${aiRes.message}`;
          const mdTab = document.querySelector('#maScreenNav .screen-tab[data-tab="markdown"]');
          if (mdTab) mdTab.click();
        } else {
          if (st) st.textContent = `⚠️ ${aiRes.message || 'Chưa chạy được AI.'}`;
          if (aiRes.status === 'skipped' && llmPanel) llmPanel.style.display = 'block';
        }
      } else if (st) {
        st.textContent = '✓ Đã cập nhật số liệu báo cáo tháng.';
      }
    } catch (_) {
      if (st) st.textContent = 'Lỗi khi gọi API chạy kiểm toán tháng.';
    } finally {
      if (runBtn) { runBtn.disabled = false; runBtn.textContent = '🔄 Chạy Số liệu (30d)'; }
      if (runAiBtn) { runAiBtn.disabled = false; runAiBtn.textContent = '🤖 Chạy + AI Phân tích (Mục 8)'; }
    }
  }

  async function executeDailyAiRun() {
    const st = document.getElementById('maStatusText');
    const dailyCard = document.getElementById('maDailyAiCard');
    const dailyBody = document.getElementById('maDailyAiBody');
    const dailyMeta = document.getElementById('maDailyAiMeta');
    if (runBtn) runBtn.disabled = true;
    if (runAiBtn) runAiBtn.disabled = true;
    if (runDailyAiBtn) {
      runDailyAiBtn.disabled = true;
      runDailyAiBtn.textContent = '⏳ Đang gọi AI Daily...';
    }
    if (st) st.textContent = 'Đang gọi agy CLI phân tích & thẩm định kết quả Daily mới nhất (Read-Only)...';
    try {
      const res = await fetch('/api/daily-audit/run-ai', { method: 'POST' });
      if (!res.ok) {
        if (st) st.textContent = `Không thể chạy AI Daily (${res.status}).`;
        return;
      }
      const data = await res.json();
      const aiRes = data.ai_result || {};
      if (aiRes.status === 'ok') {
        if (st) st.textContent = `✓ ${aiRes.message}`;
        if (dailyMeta) dailyMeta.textContent = `${aiRes.provider || 'agy'} · ${aiRes.model || '-'}`;
        if (dailyBody) dailyBody.innerHTML = renderMarkdown(data.markdown || aiRes.markdown || '');
        if (dailyCard) dailyCard.style.display = 'block';
        const mdTab = document.querySelector('#maScreenNav .screen-tab[data-tab="markdown"]');
        if (mdTab) mdTab.click();
      } else if (st) {
        st.textContent = `⚠️ ${aiRes.message || 'Chưa chạy được AI Daily.'}`;
      }
    } catch (_) {
      if (st) st.textContent = 'Lỗi khi gọi API AI Daily.';
    } finally {
      if (runBtn) runBtn.disabled = false;
      if (runAiBtn) runAiBtn.disabled = false;
      if (runDailyAiBtn) {
        runDailyAiBtn.disabled = false;
        runDailyAiBtn.textContent = '⚡ AI Daily';
      }
    }
  }

  if (runBtn) runBtn.addEventListener('click', () => executeMonthlyRun(false));
  if (runAiBtn) runAiBtn.addEventListener('click', () => executeMonthlyRun(true));
  if (runDailyAiBtn) runDailyAiBtn.addEventListener('click', () => executeDailyAiRun());

  const approveRestartBtn = document.getElementById('maApproveRestartBtn');
  if (approveRestartBtn) {
    approveRestartBtn.addEventListener('click', async () => {
      const patchBox = document.getElementById('maPatchJson');
      const fb = document.getElementById('maApproveFeedback');
      let parsed = null;
      try {
        const raw = (patchBox?.value || '').trim();
        if (!raw) {
          if (fb) fb.textContent = '⚠️ Chưa có nội dung JSON hiệu chỉnh để áp dụng.';
          return;
        }
        parsed = JSON.parse(raw);
      } catch (_) {
        if (fb) fb.textContent = '❌ JSON hiệu chỉnh không hợp lệ. Vui lòng kiểm tra lại cú pháp.';
        return;
      }

      const planCnt = parsed.plan_overrides ? Object.keys(parsed.plan_overrides).length : 0;
      const flowCnt = Array.isArray(parsed.flow_mode_changes) ? parsed.flow_mode_changes.length : 0;
      if (!confirm(`Xác nhận áp dụng ${planCnt} Plan overrides & ${flowCnt} chuyển đổi luồng, đồng thời KHỞI ĐỘNG LẠI server app?`)) {
        return;
      }

      approveRestartBtn.disabled = true;
      approveRestartBtn.textContent = '⏳ Đang áp dụng & Restart...';
      if (fb) fb.textContent = 'Đang ghi cấu hình và khởi động lại server...';

      try {
        const res = await fetch('/api/monthly-audit/approve', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ patch: parsed, restart: true }),
        });
        if (!res.ok) {
          if (fb) fb.textContent = `❌ Lỗi áp dụng (${res.status}).`;
          approveRestartBtn.disabled = false;
          approveRestartBtn.textContent = '✅ Approve & Restart App';
          return;
        }
        const data = await res.json();
        if (fb) fb.textContent = `✓ Đã áp dụng ${data.total_applied || 0} mục. Đang chờ server khởi động lại...`;

        let tries = 0;
        const pollTimer = setInterval(async () => {
          tries += 1;
          try {
            const ping = await fetch('/api/monthly-audit', { cache: 'no-store' });
            if (ping.ok) {
              clearInterval(pollTimer);
              if (fb) fb.textContent = '✓ Server đã khởi động lại thành công! Đang tải lại dữ liệu...';
              approveRestartBtn.disabled = false;
              approveRestartBtn.textContent = '✅ Approve & Restart App';
              await loadMonthlyAudit();
            }
          } catch (_) {}
          if (tries >= 25) {
            clearInterval(pollTimer);
            if (fb) fb.textContent = '⚠️ Server đang khởi động lại hơi lâu, bạn thử F5 lại trang sau vài giây.';
            approveRestartBtn.disabled = false;
            approveRestartBtn.textContent = '✅ Approve & Restart App';
          }
        }, 1200);
      } catch (_) {
        if (fb) fb.textContent = '⚠️ Mất kết nối khi server restart — đang chờ server lên lại...';
      }
    });
  }

  window.addEventListener('resize', () => {
    if (activeTab === 'overview' && lastPayload) {
      drawSymbolChart(lastPayload.summary || {});
      drawExitChart(lastPayload.summary || {});
    }
  }, { passive: true });

  loadLlmConfig();
  loadMonthlyAudit();
})();
