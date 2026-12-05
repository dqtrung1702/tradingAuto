    const palette = { buy:'#58b592', sell:'#d45342', neutral:'#d4a853' };
    let chart, candleSeries;
    let priceLines = [];
    let fibLines = [];
    let markers = [];
    let strongLines = [];
    let poolLines = [];
    let snapshot = null;
    let activeTf = null;
    const DEFAULT_CANDLE_LIMIT = 100;
    let candleLimit = DEFAULT_CANDLE_LIMIT; // null = dùng toàn bộ số nến sẵn có của TF
    const MAX_CANDLE_LIMIT = 1000000;
    let userRangeMain = null;
    let userAdjustedMain = false;
    let suppressRangeEventMain = false;
    let showFib = true;
    try {
      const storedFib = localStorage.getItem('showFibLines');
      if (storedFib !== null) showFib = storedFib === '1';
    } catch (e) {}
    const showOB = true;  // luôn hiển thị Order Block
    let poolTf = null;
    let lastCandleTime = 0;
    let poolChart, poolCandle;
    let poolTrendSeries = {};
    let latestPools = [];
    let userRangePool = null;
    let userAdjustedPool = false;
    let suppressRangeEventPool = false;
    function syncCandleInputs(val) {
      const ids = ['candleLimit', 'poolCandleLimit'];
      ids.forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        el.value = val === null ? '' : String(val);
      });
    }

    function activeSymCode() {
      return paperStatus?.selected_symbol || snapshot?.symbol || document.getElementById('paperSymbol')?.value || 'BTCUSDc';
    }

    function symbolDigits(sym) {
      const s = String(sym || activeSymCode()).toUpperCase();
      if (s.includes('BTC') || s.includes('XAU') || s.includes('GOLD')) return 2;
      if (s.includes('JPY')) return 3;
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
      return '🪙';
    }

    function manualSlTpOffset(sym) {
      const s = String(sym || activeSymCode()).toUpperCase();
      if (s.includes('BTC')) return 350.0;
      if (s.includes('XAU') || s.includes('GOLD')) return 12.0;
      if (s.includes('JPY')) return 0.250;
      return 0.00200;
    }

    function applySeriesPriceFormat(series, sym) {
      if (!series) return;
      const digits = symbolDigits(sym);
      const minMove = Number((10 ** (-digits)).toFixed(digits));
      try {
        series.applyOptions({ priceFormat: { type: 'price', precision: digits, minMove } });
      } catch (e) {}
    }

    function enableWheelOnlyOnPriceScale(chartInstance, el) {
      if (!chartInstance || !el) return;
    }

    function initChart() {
      const chartEl = document.getElementById('chart');
      chart = LightweightCharts.createChart(chartEl, {
        layout:{ background:{ color:'transparent' }, textColor:'#efe6d5', fontFamily:'Be Vietnam Pro' },
        grid:{ vertLines:{ color:'rgba(212,168,83,0.06)' }, horzLines:{ color:'rgba(212,168,83,0.06)' } },
        rightPriceScale:{ borderColor:'rgba(212,168,83,0.18)', scaleMargins:{ top:0.2, bottom:0.15 } },
        timeScale:{ borderColor:'rgba(212,168,83,0.18)', timeVisible:true, secondsVisible:false, barSpacing: 14, rightOffset: 8 },
        crosshair:{ mode: LightweightCharts.CrosshairMode.Normal },
        // Lăn chuột chỉ zoom trục giá (đã được filter ở listener), giữ chuột kéo để pan theo trục thời gian
        handleScroll: { mouseWheel: false, pressedMouseMove: true },
        // Tắt zoom bằng cuộn; cho phép kéo trục giá/time để co giãn
        handleScale: { mouseWheel: false, pinch: false, axisPressedMouseMove: { price: true, time: true } },
      });
      candleSeries = chart.addCandlestickSeries({
        upColor: palette.buy, downColor: palette.sell,
        borderUpColor: palette.buy, borderDownColor: palette.sell,
        wickUpColor: palette.buy, wickDownColor: palette.sell,
      });
      chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (suppressRangeEventMain) return;
        userRangeMain = range;
        userAdjustedMain = true;
      });
      enableWheelOnlyOnPriceScale(chart, chartEl);
    }

    function setCandles(candles) {
      if (!candles || !candles.length) return;
      applySeriesPriceFormat(candleSeries, activeSymCode());
      const effLimit = Number.isFinite(candleLimit)
        ? Math.max(10, Math.min(candles.length, candleLimit))
        : candles.length;
      const data = candles.slice(-effLimit).map(c => ({
        time: Math.floor(new Date(c.datetime).getTime()/1000),
        open: Number(c.open), high: Number(c.high), low: Number(c.low), close: Number(c.close)
      }));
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
    }

    function clearPriceLines() {
      priceLines.forEach(l => candleSeries.removePriceLine(l));
      priceLines = [];
    }
    function clearFibLines() {
      fibLines.forEach(l => candleSeries.removePriceLine(l));
      fibLines = [];
    }
    function clearStrongLines() {
      strongLines.forEach(l => candleSeries.removePriceLine(l));
      strongLines = [];
    }
    function clearPoolLines() {
      poolLines.forEach(l => poolCandle && poolCandle.removePriceLine(l));
      poolLines = [];
    }
    function clearPoolTrendlines() {
      if (!poolChart) return;
      Object.values(poolTrendSeries || {}).forEach(series => {
        try {
          poolChart.removeSeries(series);
        } catch (e) {
          console.warn('Không thể gỡ trendline:', e);
        }
      });
      poolTrendSeries = {};
    }

    function computeTrendline(candles, opts = {}) {
      if (!Array.isArray(candles) || candles.length < 2) return null;
      const selector = typeof opts.valueSelector === 'function'
        ? opts.valueSelector
        : (c) => Number(c.close);
      const points = candles
        .map(c => ({
          t: Math.floor(new Date(c.datetime).getTime() / 1000),
          y: selector(c),
        }))
        .filter(p => Number.isFinite(p.t) && Number.isFinite(p.y));
      if (points.length < 2) return null;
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
      if (denom === 0) return null;
      const slope = num / denom;
      const intercept = meanY - slope * meanX;
      const startX = points[0].t;
      const endX = points[points.length - 1].t;
      const startVal = intercept + slope * startX;
      const endVal = intercept + slope * endX;
      const line = [
        { time: startX, value: startVal },
        { time: endX, value: endVal },
      ];
      return {
        line,
        anchors: [
          { time: startX, value: startVal },
          { time: endX, value: endVal },
        ],
      };
    }

    function computeConservativeTrendline(candles, side) {
      // side: 'high' -> đường kháng cự; 'low' -> đường hỗ trợ
      const base = computeTrendline(candles, {
        valueSelector: side === 'high' ? (c) => Number(c.high) : (c) => Number(c.low),
      });
      if (!base || !base.line || base.line.length < 2) return base;
      const points = (candles || []).map(c => ({
        x: Math.floor(new Date(c.datetime).getTime() / 1000),
        y: side === 'high' ? Number(c.high) : Number(c.low),
      }));
      if (points.length < 2) return base;
      const x1 = base.line[0].time;
      const x2 = base.line[base.line.length - 1].time;
      const y1 = base.line[0].value;
      const y2 = base.line[base.line.length - 1].value;
      const slope = (y2 - y1) / Math.max(x2 - x1, 1e-9);
      const intercept = y1 - slope * x1;
      if (side === 'high') {
        const maxResidual = Math.max(...points.map(p => p.y - (slope * p.x + intercept)), 0);
        if (maxResidual > 0) {
          base.line = base.line.map(pt => ({ ...pt, value: pt.value + maxResidual }));
          base.anchors = base.anchors.map(pt => ({ ...pt, value: pt.value + maxResidual }));
        }
      } else if (side === 'low') {
        const minResidual = Math.min(...points.map(p => p.y - (slope * p.x + intercept)), 0);
        if (minResidual < 0) {
          base.line = base.line.map(pt => ({ ...pt, value: pt.value + minResidual }));
          base.anchors = base.anchors.map(pt => ({ ...pt, value: pt.value + minResidual }));
        }
      }
      return base;
    }

    function renderPoolTrendLegend(items, selectedTf) {
      const el = document.getElementById('poolTrendLegend');
      if (!el) return;
      el.innerHTML = '';
      el.style.color = 'var(--muted)';
      if (!items || !items.length) {
        const tfTxt = selectedTf ? ` (${selectedTf})` : '';
        el.textContent = `Trendline${tfTxt}: chưa đủ dữ liệu hoặc khung không hỗ trợ.`;
        return;
      }
      const title = document.createElement('span');
      title.textContent = `Trendline theo TF${selectedTf ? ` ${selectedTf}` : ''}:`;
      el.appendChild(title);
      items.forEach(({ label, color }) => {
        const span = document.createElement('span');
        span.style.display = 'inline-flex';
        span.style.alignItems = 'center';
        span.style.gap = '6px';
        span.style.fontSize = '12px';
        span.style.color = 'var(--muted)';
        const swatch = document.createElement('span');
        swatch.style.width = '12px';
        swatch.style.height = '3px';
        swatch.style.borderRadius = '6px';
        swatch.style.background = color;
        const txt = document.createElement('span');
        txt.textContent = label.toUpperCase();
        span.appendChild(swatch);
        span.appendChild(txt);
        el.appendChild(span);
      });
    }

    function renderPoolTrendlines(selectedTf, candlesOverride) {
      renderPoolTrendLegend([], selectedTf);
      clearPoolTrendlines();
      const tfSel = selectedTf || poolTf;
      if (!poolChart || !snapshot || !snapshot.timeframes || !tfSel) return;
      const trendMap = {
        '1w': { color: '#22d3ee', aliases: ['1w', 'W'] },
        '1d': { color: '#f97316', aliases: ['1d', '1day', '1D', 'D'] },
        '4h': { color: '#38bdf8', aliases: ['4h'] },
        '1h': { color: '#84cc16', aliases: ['1h'] },
        '45min': { color: '#c084fc', aliases: ['45min'] },
        '20min': { color: '#eab308', aliases: ['20min'] },
        '9min': { color: '#14b8a6', aliases: ['9min'] },
      };
      const keys = Object.keys(snapshot.timeframes || {});
      const legendItems = [];
      const addLineSeries = (key, color, res, labelTxt, markerLabel) => {
        if (!res || !res.line) return;
        const series = poolChart.addLineSeries({
          color,
          lineWidth: 3,
          priceLineVisible: false,
          lastValueVisible: true,
          crosshairMarkerVisible: false,
          lineStyle: LightweightCharts.LineStyle.Solid,
        });
        series.setData(res.line);
        const startAnchor = res.anchors && res.anchors[0];
        const endAnchor = res.anchors && res.anchors[res.anchors.length - 1];
        const markerData = [];
        if (startAnchor) {
          markerData.push({
            time: startAnchor.time,
            position: 'belowBar',
            color,
            shape: 'circle',
            text: `${markerLabel} START`,
          });
        }
        if (endAnchor) {
          markerData.push({
            time: endAnchor.time,
            position: 'aboveBar',
            color,
            shape: 'circle',
            text: `${markerLabel} END`,
          });
        }
        if (markerData.length) {
          series.setMarkers(markerData);
        }
        poolTrendSeries[key] = series;
        legendItems.push({ label: labelTxt, color });
      };
      const entry = Object.entries(trendMap).find(([, info]) => (info.aliases || []).includes(tfSel));
      if (!entry) {
        renderPoolTrendLegend([], tfSel);
        return;
      }
      const [label, info] = entry;
      const dataKey = (info.aliases || []).find(a => keys.includes(a));
      if (!dataKey) {
        renderPoolTrendLegend([], tfSel);
        return;
      }
      const allCandles = Array.isArray(candlesOverride) ? candlesOverride : snapshot.timeframes[dataKey];
      if (!Array.isArray(allCandles) || !allCandles.length) {
        renderPoolTrendLegend([], tfSel);
        return;
      }
      const effLimit = Number.isFinite(candleLimit)
        ? Math.max(10, Math.min(allCandles.length, candleLimit))
        : allCandles.length;
      const candlesTf = allCandles.slice(-effLimit);
      addLineSeries(label, info.color, computeTrendline(candlesTf), label, label.toUpperCase());
      // Conservative TL: dùng high (downtrend) và low (uptrend)
      addLineSeries(
        `${label}-ctl-high`,
        '#fb7185',
        computeConservativeTrendline(candlesTf, 'high'),
        `${label} CTL High`,
        `${label.toUpperCase()} CTL-H`
      );
      addLineSeries(
        `${label}-ctl-low`,
        '#22c55e',
        computeConservativeTrendline(candlesTf, 'low'),
        `${label} CTL Low`,
        `${label.toUpperCase()} CTL-L`
      );
      renderPoolTrendLegend(legendItems, tfSel);
    }

    function tfToSeconds(tf) {
      const map = {
        '9min': 540,
        '20min': 1200,
        '45min': 2700,
        '1h': 3600,
        '4h': 14400,
        '6h': 21600,
        '1d': 86400,
        '1day': 86400,
        '1D': 86400,
        'D': 86400,
        '1w': 604800,
        'W': 604800,
        '1M': 2592000,
        '1month': 2592000,
      };
      return map[tf] || 3600;
    }

    function renderMarkers(reversals, breakouts, tf, divergences) {
      if (!candleSeries) return;
      let mapped = [];
      // không offset để marker bám đúng nến
      let belowOffset = 0;
      let aboveOffset = 0;
      if (Array.isArray(reversals)) {
        mapped = mapped.concat(
          reversals.slice(0, 2).map(r => ({
            time: Math.floor(new Date(r.time).getTime()/1000),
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
            .map(b => {
              const t = Math.floor(new Date(b.time).getTime()/1000);
              return { ...b, _ts: t };
            })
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
            let label = '';
            if (d.type === 'regular_bearish') label = `🔻 Phân kỳ đỉnh [${indText}]: ĐẢO CHIỀU GIẢM ➔ Canh BÁN`;
            else if (d.type === 'hidden_bearish') label = `🔻 Phân kỳ ẩn giảm [${indText}]: TIẾP DIỄN GIẢM ➔ BÁN theo trend`;
            else if (d.type === 'regular_bullish') label = `🟢 Phân kỳ đáy [${indText}]: ĐẢO CHIỀU TĂNG ➔ Canh MUA`;
            else if (d.type === 'hidden_bullish') label = `🟢 Phân kỳ ẩn tăng [${indText}]: TIẾP DIỄN TĂNG ➔ MUA theo trend`;
            else label = `Phân kỳ [${indText}]`;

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
      if (!zones) return;
      const sorted = [...zones].sort((a,b) => a.lower - b.lower);
      const listEl = document.getElementById('zoneList');
      listEl.innerHTML = '';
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
        // Không vẽ đè Fib dạng vùng zone vì renderFibs() đã vẽ các đường Fib riêng
        if (z.kind === 'fib') return;
        // Bỏ các đường điểm xoay đỉnh đáy (swing / pivot) trên tab phân tích vì đã có bên tab pool
        if (z.kind === 'swing' || z.kind === 'pivot') return;
        if (!showOB && z.kind === 'orderblock') return;
        const color = kindColor[z.kind] || palette[z.bias] || palette.neutral;
        priceLines.push(candleSeries.createPriceLine({
          price: z.lower, color, lineStyle: LightweightCharts.LineStyle.Dotted, lineWidth:1, title: `${z.label||z.kind} - đáy`
        }));
        priceLines.push(candleSeries.createPriceLine({
          price: z.upper, color, lineStyle: LightweightCharts.LineStyle.Solid, lineWidth:2, title: `${z.label||z.kind} - đỉnh`
        }));
        const li = document.createElement('li');
        li.className = z.bias === 'buy' ? 'zone-buy' : z.bias === 'sell' ? 'zone-sell' : '';
        const biasText = z.bias === 'buy' ? 'mua' : z.bias === 'sell' ? 'bán' : 'trung lập';
        li.textContent = `${fmtPrice(z.lower)}–${fmtPrice(z.upper)} ${z.label || z.kind} [${z.kind}] (${biasText})`;
        listEl.appendChild(li);
      });
    }

    function renderFibs(fibs, weeklyFibs) {
      clearFibLines();
      clearStrongLines();
      const ul = document.getElementById('fibList');
      const ulWeek = document.getElementById('weeklyFibList');
      if (ul) ul.innerHTML = '';
      if (ulWeek) ulWeek.innerHTML = '';
      if (!fibs && !weeklyFibs) return;
      const describe = (kind, price) => {
        if (kind === 'Hồi quy') return `Nếu đang MUA: chờ hồi về ${price} để gom; nếu đang BÁN: chờ hồi lên ${price} để bán.`;
        return `Mục tiêu chốt lời/mở rộng sóng quanh ${price}.`;
      };
      const addLines = (list, color, targetUl, width=1, withLine=true) => {
        if (!list || !targetUl) return;
        list.forEach(f => {
          if (withLine && showFib) {
            fibLines.push(candleSeries.createPriceLine({
              price: f.price, color, lineStyle: LightweightCharts.LineStyle.Dashed, lineWidth:width
            }));
          }
          const li = document.createElement('li');
          const ptxt = fmtPrice(f.price);
          const reason = f.reason || describe(f.kind, ptxt);
          li.textContent = `${f.label}: ${ptxt} (${f.kind}) – ${reason}`;
          targetUl.appendChild(li);
        });
      };
      addLines(fibs || [], 'rgba(77,163,255,0.7)', ul); // xanh thường
      // Weekly: chỉ hiện trong danh sách, không vẽ line trên chart để tránh rối
      addLines(weeklyFibs || [], 'rgba(255,184,108,0.9)', ulWeek, 1, false);
    }

    function renderStrongLevels(strongLevels) {
      clearStrongLines();
      const listEl = document.getElementById('strongLevelList');
      if (listEl) listEl.innerHTML = '';
      if (!Array.isArray(strongLevels)) return;
      strongLevels.forEach(s => {
        const isSupport = s.direction === 'support';
        const color = isSupport ? '#22c55e' : '#ff2d55';
        strongLines.push(candleSeries.createPriceLine({
          price: Number(s.price),
          color,
          lineWidth: 3,
          lineStyle: LightweightCharts.LineStyle.Dashed,
          title: `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${fmtPrice(s.price)}`
        }));
        if (listEl) {
          const li = document.createElement('li');
          li.style.color = color;
          li.style.padding = '6px 8px';
          li.style.border = `1px solid ${color}`;
          li.style.borderRadius = '8px';
          li.style.background = isSupport ? 'rgba(34,197,94,0.12)' : 'rgba(255,45,85,0.12)';
          li.textContent = `${isSupport ? 'Hỗ trợ' : 'Kháng cự'}: ${fmtPrice(s.price)} (${s.label||s.kind||''})`;
          listEl.appendChild(li);
        }
      });
    }

    function renderAnnotations(annos) {
      const ul = document.getElementById('annoList');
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
        { key:'wick_touch', label:'Nến râu dài: giá thử phá vùng nhưng bị từ chối (pinbar/hammer/shooting star)' },
        { key:'structure_flip', label:'Đổi cấu trúc khung nhỏ sau khi chạm vùng' },
        { key:'sweep_reject', label:'Quét xuyên nhưng đóng trong vùng' },
        { key:'range_contraction', label:'Đà suy yếu / biên độ co lại trong vùng' },
        { key:'compression', label:'Độ nén thấp, dễ nhảy mạnh (VAR)' },
        { key:'volume_fade', label:'Volume hạ nhiệt sau spike' },
        { key:'structure_break', label:'Phá đáy/đỉnh vi mô nhịp trước' },
        { key:'volume_spike', label:'Spike khối lượng/tick rồi lùi lại' },
        { key:'volume_reject', label:'Quét VAH/VAL rồi đóng trong value area' },
        { key:'trend_align', label:'Bias vùng trùng hướng EMA' },
        { key:'trend_counter', label:'Bias vùng ngược EMA' },
        { key:'failed_break', label:'Đóng cửa vượt vùng 1–2 nến (phản ứng thất bại)' },
        { key:'reversal_signal', label:'Nến đảo chiều/engulfing gần mép vùng' },
        { key:'bos_volume', label:'Break cấu trúc khung nhỏ kèm volume cao' },
        { key:'time_in_zone', label:'Giá nằm trong vùng lâu (>=4/10 bar)' },
        { key:'confluence', label:'Trùng Fib/Order Block' },
        { key:'divergence_signal', label:'Có phân kỳ RSI / MACD xác nhận hướng vùng' },
      ];
      // Retest: hiển thị trạng thái riêng
      const liRetest = document.createElement('li');
      if (f.retest_success) {
        liRetest.textContent = '✅ Retest mép vùng thành công';
      } else if (f.retest_fail) {
        liRetest.textContent = '✅ Retest mép vùng thất bại';
      } else {
        liRetest.textContent = '❌ Chưa có retest mép vùng';
      }
      ul.appendChild(liRetest);
      items.forEach(it => {
        const li = document.createElement('li');
        const ok = !!f[it.key];
        const biasHint = biasTxt ? ` (nghiêng ${biasTxt})` : '';
        li.textContent = `${ok ? '✅' : '❌'} ${it.label}${biasHint}`;
        ul.appendChild(li);
      });
    }

    function renderPlanAlerts(alerts) {
      const ul = document.getElementById('planAlertList');
      if (!ul) return;
      ul.innerHTML = '';
      if (!alerts || !alerts.length) {
        const li = document.createElement('li');
        li.textContent = 'Không có cảnh báo theo plan.';
        li.style.color = '#8292b4';
        ul.appendChild(li);
        return;
      }
      alerts.slice(0, 12).forEach(txt => {
        const li = document.createElement('li');
        li.textContent = txt;
        ul.appendChild(li);
      });
    }

    function renderPlanKeys(keys) {
      const ul = document.getElementById('planKeyList');
      if (!ul) return;
      ul.innerHTML = '';
      if (!keys || !keys.length) {
        const li = document.createElement('li');
        li.textContent = 'Chưa có key map tuần.';
        li.style.color = '#8292b4';
        ul.appendChild(li);
        return;
      }
      keys.forEach(k => {
        const li = document.createElement('li');
        const kind = k.kind === 'buy' ? 'BUY' : k.kind === 'sell' ? 'SELL' : 'PLAN';
        li.textContent = `[${kind}] ${k.level ?? k.price ?? '-'}: ${k.note || ''}`;
        ul.appendChild(li);
      });
    }

    function updateBadges(snap) {
      const liveBias = (latestAutoStatus && latestAutoStatus.bias) ? latestAutoStatus.bias : snap.bias;
      const sym = snap.symbol || paperStatus?.selected_symbol || 'BTCUSDc';
      const symbolBadge = document.getElementById('activeSymbolBadge');
      if (symbolBadge) {
        symbolBadge.textContent = `${symbolEmoji(sym)} Symbol: ${sym}`;
      }
      const regimeTopBadge = document.getElementById('regimeBadge');
      if (regimeTopBadge) {
        regimeTopBadge.textContent = `Trạng thái: ${snap.market_regime || '-'}`;
      }
      const rsiTopBadge = document.getElementById('rsiBadge');
      if (rsiTopBadge) {
        const rsiVal = snap.rsi_current;
        rsiTopBadge.textContent = rsiVal !== null && rsiVal !== undefined ? `RSI(14): ${rsiVal}` : 'RSI(14): -';
      }
      document.getElementById('biasBadge').textContent = `Xu hướng chính: ${liveBias}`;
      if (!latestAutoStatus) {
        document.getElementById('trendBadge').textContent = `H4/H1: ${snap.trend_h4} / ${snap.trend_h1}`;
      }
      const price = snap.last_price ? fmtPrice(snap.last_price, sym) : '-';
      document.getElementById('priceBadge').textContent = `Giá hiện tại: ${price}`;
      const sweepEl = document.getElementById('sweepNote');
      if (snap.sweep_note && snap.sweep_note.note) {
        sweepEl.style.display = 'block';
        sweepEl.textContent = snap.sweep_note.note;
      } else {
        sweepEl.style.display = 'none';
      }
    }

    const ANALYSIS_TIMEFRAMES = [
      '1min', '2min', '3min', '4min', '5min', '6min',
      '9min', '10min', '12min', '15min', '20min', '30min',
      '45min', '1h', '2h', '3h', '4h', '6h', '8h', '12h',
      '1d', '1w', '1M'
    ];

    function buildTfSwitch(timeframes) {
      const tfSwitch = document.getElementById('tfSwitch');
      tfSwitch.innerHTML = '';
      const order = ANALYSIS_TIMEFRAMES;
      const available = Object.keys(timeframes || {}).filter(tf => Array.isArray(timeframes[tf]) && timeframes[tf].length > 0);
      const tfs = [
        ...order.filter(tf => available.includes(tf)),
        ...available.filter(tf => !order.includes(tf))
      ];
      if (tfs.length === 0) {
        tfSwitch.innerHTML = '<span style="color:#ff7e67;font-weight:600;">Không có dữ liệu timeframes</span>';
        candleSeries.setData([]);
        candleSeries.setMarkers([]);
        return;
      }
      const selectedTf = (activeTf && tfs.includes(activeTf))
        ? activeTf
        : (tfs.includes('9min') ? '9min' : (tfs.includes('3min') ? '3min' : tfs[0]));
      const candleInput = document.getElementById('candleLimit');
      const updateAnalysisIndicators = (targetTf) => {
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
            let divLabel = isBuy ? `🟢 Phân kỳ đáy [${indText}] ➔ ĐẢO CHIỀU TĂNG (Canh MUA)` : `🔻 Phân kỳ đỉnh [${indText}] ➔ ĐẢO CHIỀU GIẢM (Canh BÁN)`;
            if (firstDiv.type === 'hidden_bullish') {
              divLabel = `🟢 Phân kỳ ẩn tăng [${indText}] ➔ TIẾP DIỄN TĂNG (MUA theo trend)`;
            } else if (firstDiv.type === 'hidden_bearish') {
              divLabel = `🔻 Phân kỳ ẩn giảm [${indText}] ➔ TIẾP DIỄN GIẢM (BÁN theo trend)`;
            }
            divPill.textContent = divLabel;
            divPill.style.display = 'inline-block';
            divPill.style.color = isBuy ? '#22c55e' : '#ff2d55';
            divPill.style.borderColor = isBuy ? '#16a34a' : '#e11d48';
            divPill.style.backgroundColor = isBuy ? 'rgba(34, 197, 94, 0.15)' : 'rgba(255, 45, 85, 0.15)';
          } else {
            divPill.style.display = 'none';
          }
        }
      };

      tfs.forEach(tf => {
        const btn = document.createElement('button');
        btn.textContent = tf.endsWith('min') ? tf.replace('min', 'm') : tf;
        btn.dataset.tf = tf;
        btn.title = tf;
        btn.onclick = () => {
          activeTf = tf;
          document.querySelectorAll('#tfSwitch button').forEach(b => b.classList.toggle('active', b.dataset.tf === tf));
          const total = (timeframes[tf] || []).length;
          if (!Number.isFinite(candleLimit) || candleLimit > total) {
            candleLimit = total;
            syncCandleInputs(candleLimit);
          }
          setCandles(timeframes[tf]);
          const zones = snapshot?.zones_by_tf?.[tf] || snapshot?.zones;
          const fibs = snapshot?.fib_levels_by_tf?.[tf] || snapshot?.fib_levels;
          const strong = snapshot?.strong_levels_by_tf?.[tf] || snapshot?.strong_levels;
          renderZones(zones);
          renderFibs(fibs, snapshot?.weekly_fib_levels);
          renderStrongLevels(strong);
          const ann = snapshot?.annotations_by_tf?.[tf] || snapshot?.annotations;
          renderAnnotations(ann);
          renderReactions(snapshot?.reaction_flags);
          const revs = snapshot?.last_reversals_by_tf?.[tf] || snapshot?.last_reversals || [];
          const br = snapshot?.breakouts_by_tf?.[tf] || snapshot?.breakouts || [];
          const divs = snapshot?.divergences_by_tf?.[tf] || [];
          renderMarkers(revs, br, tf, divs);
          updateAnalysisIndicators(tf);
        };
        tfSwitch.appendChild(btn);
      });
      activeTf = selectedTf;
      const btnDefault = [...tfSwitch.querySelectorAll('button')].find(b => b.dataset.tf === selectedTf);
      if (btnDefault) btnDefault.classList.add('active');
      const totalDefault = (timeframes[selectedTf] || []).length;
      if (!Number.isFinite(candleLimit) || candleLimit > totalDefault) {
        candleLimit = totalDefault;
        syncCandleInputs(candleLimit);
      }
      setCandles(timeframes[selectedTf]);
      const zonesInit = snapshot?.zones_by_tf?.[selectedTf] || snapshot?.zones;
      const fibsInit = snapshot?.fib_levels_by_tf?.[selectedTf] || snapshot?.fib_levels;
      const strongInit = snapshot?.strong_levels_by_tf?.[selectedTf] || snapshot?.strong_levels;
      renderZones(zonesInit);
      renderFibs(fibsInit, snapshot?.weekly_fib_levels);
      renderStrongLevels(strongInit);
      const annInit = snapshot?.annotations_by_tf?.[selectedTf] || snapshot?.annotations;
      renderAnnotations(annInit);
      renderReactions(snapshot?.reaction_flags);
      renderPlanAlerts(snapshot?.plan_alerts_all || snapshot?.plan_alerts);
      renderPlanKeys(snapshot?.plan_keys);
      const revsInit = snapshot?.last_reversals_by_tf?.[selectedTf] || snapshot?.last_reversals || [];
      const brInit = snapshot?.breakouts_by_tf?.[selectedTf] || snapshot?.breakouts || [];
      const divsInit = snapshot?.divergences_by_tf?.[selectedTf] || snapshot?.divergences || [];
      renderMarkers(revsInit, brInit, selectedTf, divsInit);
      updateAnalysisIndicators(selectedTf);
      // giữ nguyên số nến đã chọn
      syncCandleInputs(candleLimit);
    }

    function setupCandleLimitInput() {
      const inputs = [
        { id: 'candleLimit' },
        { id: 'poolCandleLimit' },
      ].map(({ id }) => ({ id, el: document.getElementById(id) }))
       .filter(x => x.el);
      const buttons = [
        { id: 'applyLimit', inputId: 'candleLimit' },
        { id: 'applyPoolLimit', inputId: 'poolCandleLimit' },
      ].map(({ id, inputId }) => ({ el: document.getElementById(id), inputId }))
       .filter(x => x.el);

      function apply(fromInput) {
        const val = parseInt(fromInput.value, 10);
        if (Number.isFinite(val) && val >= 10 && val <= MAX_CANDLE_LIMIT) {
          candleLimit = val;
        } else if (fromInput.value.trim() === '') {
          candleLimit = null; // all
        } else {
          return;
        }
        syncCandleInputs(candleLimit);
        if (snapshot && snapshot.timeframes) {
          const tfList = Object.keys(snapshot.timeframes);
          const tf = activeTf && snapshot.timeframes[activeTf] ? activeTf : tfList[0];
          if (tf) {
            activeTf = tf;
            setCandles(snapshot.timeframes[tf]);
            renderMarkers(snapshot.last_reversals, snapshot.breakouts, tf, snapshot?.divergences_by_tf?.[tf] || snapshot?.divergences || []);
          }
        }
        if (fromInput.id === 'poolCandleLimit' || activeScreen === 'pools') {
          const selectedTf = poolTf || activeTf || '9min';
          if (!snapshot || !latestPools || !latestPools.length) {
            loadSnapshot().then(() => loadPools(selectedTf));
          } else {
            loadPools(selectedTf);
          }
        } else if (snapshot && poolChart) {
          renderPoolChart(poolTf || activeTf || '9min', latestPools);
        }
      }

      inputs.forEach(({ el }) => {
        el.addEventListener('change', () => apply(el));
        el.addEventListener('keyup', (e) => {
          if (e.key === 'Enter') apply(el);
        });
      });
      buttons.forEach(({ el, inputId }) => {
        el.addEventListener('click', () => {
          const targetInput = inputs.find(inp => inp.id === inputId)?.el || inputs[0]?.el;
          if (targetInput) apply(targetInput);
        });
      });

      const poolCountEl = document.getElementById('poolCountLimit');
      if (poolCountEl) {
        poolCountEl.addEventListener('change', () => {
          if (poolChart) {
            renderPoolChart(poolTf || activeTf || '9min', latestPools);
          }
        });
      }

      // sync initial values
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
        try { localStorage.setItem('showFibLines', showFib ? '1' : '0'); } catch (e) {}
        updateBtn();
        if (!showFib) {
          clearFibLines();
        } else {
          const currentTf = activeTf || '9min';
          const fibs = snapshot?.fib_levels_by_tf?.[currentTf] || snapshot?.fib_levels;
          renderFibs(fibs, snapshot?.weekly_fib_levels);
        }
      });
    }

    let activeScreen = 'trading';
    let snapshotLoadedRevision = -1;
    let poolsLoadedRevision = -1;

    async function loadSnapshot() {
      const revision = paperSelectionRevision;
      try {
        const res = await fetch('/api/snapshot');
        if (!res.ok) {
          const txt = await res.text();
          throw new Error(txt || `Lỗi tải dữ liệu (${res.status})`);
        }
        const snap = await res.json();
        if (revision !== paperSelectionRevision) return;
        snapshot = snap;
        snapshotLoadedRevision = revision;
        if (activeScreen === 'analysis') {
          if (!chart) initChart();
          buildTfSwitch(snap.timeframes);
          const currentTf = activeTf || Object.keys(snap.timeframes || {})[0];
          const zones = snap.zones_by_tf?.[currentTf] || snap.zones;
          const fibs = snap.fib_levels_by_tf?.[currentTf] || snap.fib_levels;
          const strong = snap.strong_levels_by_tf?.[currentTf] || snap.strong_levels;
          const ann = snap.annotations_by_tf?.[currentTf] || snap.annotations;
          renderZones(zones);
          renderFibs(fibs, snap.weekly_fib_levels);
          renderStrongLevels(strong);
          renderAnnotations(ann);
          renderReactions(snap.reaction_flags);
          const revs = snap.last_reversals_by_tf?.[currentTf] || snap.last_reversals || [];
          renderMarkers(revs, snap.breakouts, currentTf, snap?.divergences_by_tf?.[currentTf] || snap?.divergences || []);
        }
        updateBadges(snap);
        const errBox = document.getElementById('errorBox');
        errBox.style.display = 'none';
        errBox.textContent = '';
      } catch (e) {
        if (revision !== paperSelectionRevision) return;
        console.error('Không tải được snapshot', e);
        clearAnalysisView();
        const errBox = document.getElementById('errorBox');
        errBox.style.display = 'block';
        errBox.textContent = 'Không tải được snapshot: ' + (e?.message || e);
      }
    }

    setupCandleLimitInput();
    setupToggleFibButton();
    setInterval(() => {
      if (sharedSymbolReady && activeScreen === 'analysis') {
        loadSnapshot();
      }
    }, 20000);

    function clearAnalysisView() {
      snapshot = null;
      latestPools = [];
      snapshotLoadedRevision = -1;
      poolsLoadedRevision = -1;
      if (candleSeries) {
        candleSeries.setData([]);
        candleSeries.setMarkers([]);
      }
      if (poolCandle) poolCandle.setData([]);
      clearPriceLines();
      clearFibLines();
      clearStrongLines();
      clearPoolLines();
      clearPoolTrendlines();
      renderZones([]);
      renderFibs([], []);
      renderStrongLevels([]);
      renderAnnotations([]);
      renderReactions({});
      renderPlanAlerts([]);
      renderPlanKeys([]);
      renderMarkers([], [], activeTf);
    }

    async function loadPools(tf) {
      const revision = paperSelectionRevision;
      const cardEl = document.getElementById('poolDashboardCard');
      const tableWrap = document.getElementById('poolTableWrap');
      const err = document.getElementById('poolError');
      const body = document.getElementById('poolBody');
      const stateEl = document.getElementById('poolState');
      if (err) { err.textContent = ''; }
      if (body) { body.innerHTML = ''; }
      try {
        const res = await fetch(`/api/liquidity-pools?tf=${encodeURIComponent(tf||poolTf||'9min')}`);
        if (!res.ok) throw new Error(await res.text());
        const data = await res.json();
        if (revision !== paperSelectionRevision) return;
        const availTfs = Array.isArray(data.available_timeframes) ? data.available_timeframes : [];
        poolTf = data.timeframe || tf || poolTf;
        renderPoolTfSwitch(availTfs);
        const pools = (data.pools || []).filter(
          p => Number.isFinite(Number(p.lower)) && Number.isFinite(Number(p.upper)) && Number(p.upper) >= Number(p.lower)
        );
        latestPools = pools;
        const state = data.state || {};
        if (!availTfs.length && !pools.length) {
          if (cardEl) cardEl.style.display = 'none';
          renderPoolChart(poolTf, []);
          return;
        }
        if (cardEl) cardEl.style.display = '';
        if (tableWrap) {
          tableWrap.style.display = pools.length ? '' : 'none';
        }
        if (body && pools.length) {
          const kindMap = {
            swing: 'Swing (Đỉnh/Đáy)',
            pivot: 'Điểm xoay (Pivot)',
            accumulation: 'Range tích luỹ',
            distribution: 'Vùng phân phối',
            sweep: 'Quét thanh khoản',
            orderblock: 'Order Block',
            impulse: 'Nến xung lực',
            fib: 'Fibonacci',
          };
          const biasMap = {
            buy: '<span style="color:#7ce7ac;font-weight:600;">Mua</span>',
            sell: '<span style="color:#ff7e67;font-weight:600;">Bán</span>',
            neutral: '<span class="muted">Trung lập</span>',
          };
          pools.slice(0, 20).forEach(p => {
            const tr = document.createElement('tr');
            const kindLabel = p.label || kindMap[p.kind] || p.kind;
            const distAtrTxt =
              p.distance_atr !== null && p.distance_atr !== undefined && Number.isFinite(Number(p.distance_atr))
                ? `${Number(p.distance_atr).toFixed(2)} ATR`
                : '-';
            tr.innerHTML = `
              <td>${kindLabel}</td>
              <td>${fmtPrice(p.lower)}–${fmtPrice(p.upper)}</td>
              <td>${biasMap[p.bias] || p.bias || '-'}</td>
              <td>${fmtPrice(p.distance_abs || 0)}</td>
              <td>${distAtrTxt}</td>
              <td>${p.hit_count ?? 0}</td>
              <td>${p.in_range ? '<span style="color:#7ce7ac;font-weight:600;">Trong vùng</span>' : '<span class="muted">Chờ chạm</span>'}</td>
            `;
            body.appendChild(tr);
          });
        }
        if (stateEl) {
          const parts = [];
          if (poolTf) parts.push(`[${poolTf}]`);
          if (Number.isFinite(Number(state.last_price)) && Number(state.last_price) > 0) {
            parts.push(`Giá: ${fmtPrice(state.last_price)}`);
          }
          if (Number.isFinite(Number(state.atr_current)) && Number(state.atr_current) > 0) {
            parts.push(`ATR: ${fmtPrice(state.atr_current)}`);
          }
          if (Number.isFinite(Number(state.tick_vs_avg)) && Number(state.tick_vs_avg) > 0) {
            parts.push(`Dòng tiền (Tick vs TB): ${Number(state.tick_vs_avg).toFixed(2)}x`);
          }
          if (!pools.length) {
            parts.push('Chưa có vùng thanh khoản đủ điều kiện ở khung này');
          }
          stateEl.textContent = parts.join(' • ');
          stateEl.style.display = parts.length ? '' : 'none';
        }
        poolsLoadedRevision = revision;
        if (activeScreen === 'pools') {
          renderPoolChart(poolTf, pools);
        }
      } catch (e) {
        if (revision !== paperSelectionRevision) return;
        latestPools = [];
        clearPoolLines();
        clearPoolTrendlines();
        if (poolCandle) poolCandle.setData([]);
        if (tableWrap) tableWrap.style.display = 'none';
        if (err) err.textContent = 'Không tải được pools: ' + (e?.message || e);
      }
    }

    function renderPoolTfSwitch(tfs) {
      const targets = ['poolTfSwitch', 'poolChartTfSwitch']
        .map(id => document.getElementById(id))
        .filter(Boolean);
      if (!targets.length) return;
      const order = ['9min','20min','45min','1h','4h','6h','1d','1day','1D','D','1w','W','1M'];
      const tfIdx = (tf) => {
        const i = order.indexOf(tf);
        return i >= 0 ? i : order.length;
      };
      const list = Array.isArray(tfs)
        ? [...tfs].sort((a,b)=>tfIdx(a)-tfIdx(b))
        : ['9min','20min','45min','1h','4h','1d'];
      targets.forEach(wrap => {
        wrap.innerHTML = '';
        wrap.style.display = list.length ? 'flex' : 'none';
        list.forEach(tf => {
          const btn = document.createElement('button');
          btn.textContent = tf;
          btn.className = 'pill';
          btn.style.cursor = 'pointer';
          btn.onclick = () => {
            poolTf = tf;
            renderPoolTfSwitch(list);
            loadPools(tf);
          };
          if (tf === poolTf) btn.style.background = 'rgba(124,231,172,0.2)';
          wrap.appendChild(btn);
        });
      });
    }

    renderPoolTfSwitch();

    function initPoolChart() {
      const el = document.getElementById('poolChart');
      if (!el || poolChart) return;
      poolChart = LightweightCharts.createChart(el, {
        layout:{ background:{ color:'transparent' }, textColor:'#dfe7ff', fontFamily:'Space Grotesk' },
        grid:{ vertLines:{ color:'rgba(255,255,255,0.04)' }, horzLines:{ color:'rgba(255,255,255,0.04)' } },
        rightPriceScale:{ borderColor:'rgba(255,255,255,0.08)', scaleMargins:{ top:0.1, bottom:0.1 } },
        timeScale:{ borderColor:'rgba(255,255,255,0.08)', timeVisible:true, secondsVisible:false },
        handleScroll: { mouseWheel: false, pressedMouseMove: true },
        // Tắt zoom bằng cuộn; cho phép kéo trục giá/time để co giãn
        handleScale: { mouseWheel: false, pinch: false, axisPressedMouseMove: { price: true, time: true } },
      });
      poolCandle = poolChart.addCandlestickSeries({
        upColor: '#7ce7ac', downColor: '#ff7e67',
        borderUpColor: '#7ce7ac', borderDownColor: '#ff7e67',
        wickUpColor: '#7ce7ac', wickDownColor: '#ff7e67',
      });
      poolChart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (suppressRangeEventPool) return;
        userRangePool = range;
        userAdjustedPool = true;
      });
      enableWheelOnlyOnPriceScale(poolChart, el);
    }

    function renderPoolChart(tf, pools) {
      if (!snapshot || !snapshot.timeframes) {
        clearPoolTrendlines();
        renderPoolTrendLegend([], tf);
        return;
      }
      const candles = snapshot.timeframes[tf];
      if (!candles || !candles.length) {
        clearPoolTrendlines();
        renderPoolTrendLegend([], tf);
        return;
      }
      initPoolChart();
      applySeriesPriceFormat(poolCandle, activeSymCode());
      const effPoolLimit = Number.isFinite(candleLimit)
        ? Math.max(10, Math.min(candles.length, candleLimit))
        : candles.length;
      const dataSlice = candles.slice(-effPoolLimit);
      const data = dataSlice.map(c => ({
        time: Math.floor(new Date(c.datetime).getTime()/1000),
        open: Number(c.open), high: Number(c.high), low: Number(c.low), close: Number(c.close)
      }));
      suppressRangeEventPool = true;
      poolCandle.setData(data);
      suppressRangeEventPool = false;
      if (userAdjustedPool && userRangePool) {
        poolChart.timeScale().setVisibleLogicalRange(userRangePool);
      }
      renderPoolTrendlines(tf, dataSlice);
      clearPoolLines();
      if (Array.isArray(pools) && pools.length) {
        const countLimitEl = document.getElementById('poolCountLimit');
        const maxCount = countLimitEl ? (countLimitEl.value === 'all' ? Infinity : parseInt(countLimitEl.value, 10) || 8) : 8;
        const currentPrice = Number(snapshot?.last_price) || (data.length ? data[data.length - 1].close : null);

        let selectedPools = [];
        if (!Number.isFinite(maxCount) || pools.length <= maxCount) {
          selectedPools = [...pools];
        } else if (currentPrice !== null) {
          const half = Math.max(1, Math.floor(maxCount / 2));
          // Pools phía trên giá hiện tại (Kháng cự / BSL)
          const above = pools
            .filter(p => Number(p.upper) >= currentPrice)
            .sort((a, b) => Math.abs(Number(a.lower) - currentPrice) - Math.abs(Number(b.lower) - currentPrice))
            .slice(0, half);
          // Pools phía dưới giá hiện tại (Hỗ trợ / SSL)
          const below = pools
            .filter(p => Number(p.lower) <= currentPrice)
            .sort((a, b) => Math.abs(currentPrice - Number(b.upper)) - Math.abs(currentPrice - Number(a.upper)))
            .slice(0, half);

          selectedPools = [...above, ...below];
          if (selectedPools.length < maxCount) {
            const seen = new Set(selectedPools.map(p => `${p.lower}-${p.upper}`));
            for (const p of pools) {
              const k = `${p.lower}-${p.upper}`;
              if (!seen.has(k)) {
                selectedPools.push(p);
                seen.add(k);
                if (selectedPools.length >= maxCount) break;
              }
            }
          }
        } else {
          selectedPools = pools.slice(0, maxCount);
        }

        selectedPools.forEach(p => {
          const isRangeBlock = ['orderblock', 'accumulation', 'distribution'].includes(p.kind);
          if (isRangeBlock) {
            // Vùng có bề dày khối (Order Block / Range tích lũy/phân phối): vẽ 2 biên
            const color = p.bias === 'buy' ? '#22c55e' : p.bias === 'sell' ? '#ff2d55' : '#4da3ff';
            poolLines.push(poolCandle.createPriceLine({
              price: Number(p.lower),
              color,
              lineStyle: LightweightCharts.LineStyle.Dotted,
              lineWidth: 1,
              title: `${p.label} - đáy`,
            }));
            poolLines.push(poolCandle.createPriceLine({
              price: Number(p.upper),
              color,
              lineStyle: LightweightCharts.LineStyle.Solid,
              lineWidth: 2,
              title: `${p.label} - đỉnh`,
            }));
          } else {
            // Điểm xoay Swing / Pool thanh khoản: vẽ đúng 1 đường then chốt
            if (p.bias === 'sell') {
              // BSL: Thanh khoản tập trung tại đỉnh cao nhất (Peak)
              poolLines.push(poolCandle.createPriceLine({
                price: Number(p.upper),
                color: '#ff2d55',
                lineStyle: LightweightCharts.LineStyle.Solid,
                lineWidth: 2,
                title: `${p.label} (BSL)`,
              }));
            } else if (p.bias === 'buy') {
              // SSL: Thanh khoản tập trung tại đáy thấp nhất (Trough)
              poolLines.push(poolCandle.createPriceLine({
                price: Number(p.lower),
                color: '#22c55e',
                lineStyle: LightweightCharts.LineStyle.Solid,
                lineWidth: 2,
                title: `${p.label} (SSL)`,
              }));
            } else {
              const mid = (Number(p.lower) + Number(p.upper)) / 2;
              poolLines.push(poolCandle.createPriceLine({
                price: mid,
                color: '#4da3ff',
                lineStyle: LightweightCharts.LineStyle.Solid,
                lineWidth: 1,
                title: `${p.label}`,
              }));
            }
          }
        });
      }
    }

    let paperStatus = null;
    let sharedSymbolReady = false;
    let paperSymbolsReady = false;
    let cachedSymbols = null;
    let paperPreviewRequest = null;
    let paperLoadPromise = null;
    let paperLoadRevision = null;
    let paperSelectionRevision = 0;

    async function paperRequest(url, options = {}) {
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

    let manualSlEdited = false;
    let manualTpEdited = false;

    function getCurrentManualReferencePrice() {
      const side = document.getElementById('paperSide')?.value || 'buy';
      if (paperStatus) {
        const quotePrice = Number(side === 'buy' ? paperStatus.ask : paperStatus.bid);
        if (Number.isFinite(quotePrice) && quotePrice > 0) return quotePrice;
      }
      const fallback = Number(snapshot?.last_price);
      return Number.isFinite(fallback) && fallback > 0 ? fallback : null;
    }

    function updateHeaderFromRealtime() {
      if (paperStatus) {
        const sym = paperStatus.selected_symbol || activeSymCode();
        const bid = Number(paperStatus.bid);
        const ask = Number(paperStatus.ask);
        if (Number.isFinite(bid) && bid > 0) {
          const txt = Number.isFinite(ask) && ask > 0
            ? `${fmtPrice(bid, sym)} / ${fmtPrice(ask, sym)}`
            : fmtPrice(bid, sym);
          document.getElementById('priceBadge').textContent = `Giá hiện tại: ${txt}`;
        }
      }
      if (latestAutoStatus) {
        const bias = latestAutoStatus.bias || '-';
        const localBias = latestAutoStatus.local_bias || '-';
        document.getElementById('biasBadge').textContent = `Xu hướng chính: ${bias}`;
        document.getElementById('trendBadge').textContent = `Setup/Macro: ${localBias} / ${bias}`;
      }
    }

    function syncManualSlTp(force = false) {
      if (!force && paperPreviewRequest) return;
      const refPrice = getCurrentManualReferencePrice();
      if (refPrice === null) return;
      const sym = document.getElementById('paperSymbol')?.value || activeSymCode();
      const offset = manualSlTpOffset(sym);
      const digits = symbolDigits(sym);
      const side = document.getElementById('paperSide')?.value || 'buy';
      const slInput = document.getElementById('paperStopLoss');
      const tpInput = document.getElementById('paperTakeProfit');
      if (!slInput || !tpInput) return;
      const sl = Math.max(0.00001, side === 'buy' ? refPrice - offset : refPrice + offset);
      const tp = Math.max(0.00001, side === 'buy' ? refPrice + offset : refPrice - offset);
      if (force || !manualSlEdited || slInput.value.trim() === '') {
        slInput.value = sl.toFixed(digits);
      }
      if (force || !manualTpEdited || tpInput.value.trim() === '') {
        tpInput.value = tp.toFixed(digits);
      }
    }

    function paperPayload() {
      syncManualSlTp(false);
      const slVal = document.getElementById('paperStopLoss').value.trim();
      const tpVal = document.getElementById('paperTakeProfit').value.trim();
      return {
        symbol: document.getElementById('paperSymbol').value,
        side: document.getElementById('paperSide').value,
        volume: document.getElementById('paperVolume').value,
        stop_loss: slVal === '' ? null : slVal,
        take_profit: tpVal === '' ? null : tpVal,
      };
    }

    function clearPaperPreview() {
      paperPreviewRequest = null;
      document.getElementById('paperOpen').disabled = true;
      document.getElementById('paperPreviewResult').textContent = '';
    }

    function appendPaperCell(row, value) {
      const cell = document.createElement('td');
      cell.textContent = value === null || value === undefined ? '-' : String(value);
      row.appendChild(cell);
      return cell;
    }

    function updateSubtabButtons(targetSymbol) {
      const subtabs = document.querySelectorAll('.paper-subtab');
      subtabs.forEach(btn => {
        const sym = btn.getAttribute('data-symbol');
        if (sym && sym.toLowerCase() === (targetSymbol || '').toLowerCase()) {
          btn.classList.add('active');
        } else {
          btn.classList.remove('active');
        }
      });
      const symbolBadge = document.getElementById('activeSymbolBadge');
      if (symbolBadge && targetSymbol) {
        const lower = targetSymbol.toLowerCase();
        let icon = '🪙';
        if (lower.includes('btc')) icon = '🟡';
        else if (lower.includes('gbp')) icon = '💷';
        else if (lower.includes('eurusd')) icon = '💶';
        else if (lower.includes('eurjpy')) icon = '💴';
        else if (lower.includes('usdjpy')) icon = '💵';
        symbolBadge.textContent = `${icon} Symbol: ${targetSymbol}`;
      }
      if (targetSymbol) {
        const up = targetSymbol.toUpperCase();
        const shortPfx = up.startsWith('BTC') ? 'BTC' : up.startsWith('XAU') ? 'XAU' : up.startsWith('GBP') ? 'GBP' : up.startsWith('EUR') ? 'EUR' : 'JPY';
        const l1Lbl = document.getElementById('navLblL1');
        const l2Lbl = document.getElementById('navLblL2');
        const peerTab = document.getElementById('tab-experimental');
        const peerLbl = document.getElementById('navLblPeerFlows');
        const peerBdg = document.getElementById('navBadgePeerFlows');
        const f1Code = up.startsWith('BTC') ? 'B1' : 'L1';
        const f2Code = up.startsWith('BTC') ? 'B2' : 'L2';
        if (l1Lbl) l1Lbl.textContent = `🎯 ${shortPfx} ${f1Code}`;
        if (l2Lbl) l2Lbl.textContent = `🌊 ${shortPfx} ${f2Code}`;
        if (peerTab) {
          if (up === 'BTCUSDC') {
            peerTab.style.display = '';
            if (peerLbl) peerLbl.textContent = '⚡ BTC B3–B5';
            if (peerBdg) peerBdg.textContent = 'EMA21 • OB Breaker • FVG';
          } else if (up === 'XAUUSDC') {
            peerTab.style.display = '';
            if (peerLbl) peerLbl.textContent = '⚡ XAU L4–L10';
            if (peerBdg) peerBdg.textContent = 'OB • FVG • SFP • EMA • BO';
          } else {
            peerTab.style.display = 'none';
            if (activeScreen === 'experimental') switchScreen('trading');
          }
        }
      }
    }

    function switchSymbolTab(targetSymbol) {
      const select = document.getElementById('paperSymbol');
      if (!select) return;
      if (select.value !== targetSymbol) {
        select.value = targetSymbol;
        select.dispatchEvent(new Event('change'));
      }
      updateSubtabButtons(targetSymbol);
    }

    function renderPaperSymbols(symbols, selectedSymbol) {
      const select = document.getElementById('paperSymbol');
      select.replaceChildren();
      symbols.forEach(item => {
        const option = document.createElement('option');
        option.value = item.symbol;
        option.disabled = !item.supported;
        option.textContent = item.supported
          ? item.symbol
          : `${item.symbol} — chưa hỗ trợ: ${item.reason || 'metadata không hợp lệ'}`;
        if (!item.supported) option.title = item.reason || '';
        select.appendChild(option);
      });
      if (symbols.some(item => item.symbol === selectedSymbol)) {
        select.value = selectedSymbol;
      }
      updateSubtabButtons(selectedSymbol);
    }

    function accountUnit() {
      return (paperStatus?.trading_mode === 'live' && paperStatus?.account_currency)
        ? String(paperStatus.account_currency).toUpperCase()
        : 'USD';
    }

    function renderPaperAccount(account) {
      const target = document.getElementById('paperAccount');
      target.replaceChildren();
      const unit = accountUnit();
      const isLive = paperStatus?.trading_mode === 'live';
      [
        ['Số dư', `${account.balance} ${unit}`],
        ['Equity', `${account.equity} ${unit}`],
        ['Margin đã dùng', `${account.margin_used} ${unit}`],
        ['Margin khả dụng', `${account.margin_available} ${unit}`],
        [isLive ? 'Đòn bẩy MT5' : 'Đòn bẩy ảo', `1:${account.leverage}`],
      ].forEach(([label, value]) => {
        const stat = document.createElement('span');
        stat.className = 'stat';
        const strong = document.createElement('strong');
        strong.textContent = `${label}: ${value}`;
        stat.appendChild(strong);
        target.appendChild(stat);
      });
    }

    function renderPaperPositions(positions) {
      const body = document.getElementById('paperPositions');
      body.replaceChildren();
      const unit = accountUnit();
      positions.forEach(position => {
        const row = document.createElement('tr');
        appendPaperCell(row, position.symbol);
        const originLabel = String(position.origin || '').startsWith('auto') ? '🤖 Auto' : '👤 Manual';
        appendPaperCell(row, originLabel);
        appendPaperCell(row, String(position.side || '').toUpperCase());
        appendPaperCell(row, position.volume);
        appendPaperCell(row, position.entry_price);
        appendPaperCell(row, position.stop_loss);
        appendPaperCell(row, position.take_profit);
        let pnlDisplay = position.unrealized_pnl ?? position.quote_error ?? '-';
        const pnlNum = Number(position.unrealized_pnl);
        if (Number.isFinite(pnlNum)) {
          pnlDisplay = (unit === 'USC' || unit === 'CENT')
            ? `${pnlNum >= 0 ? '+' : ''}${pnlNum.toFixed(2)} USD (${pnlNum >= 0 ? '+' : ''}${Math.round(pnlNum * 100)} ${unit})`
            : `${pnlNum >= 0 ? '+' : ''}${pnlNum.toFixed(2)} USD`;
        }
        const pnlCell = appendPaperCell(row, pnlDisplay);
        if (Number.isFinite(pnlNum)) {
          pnlCell.style.color = pnlNum >= 0 ? '#7ce7ac' : '#ff7e67';
          pnlCell.style.fontWeight = '600';
        }
        const action = document.createElement('td');
        const closeButton = document.createElement('button');
        closeButton.type = 'button';
        closeButton.className = 'paper-button danger';
        closeButton.textContent = 'Đóng';
        closeButton.addEventListener('click', async () => {
          closeButton.disabled = true;
          try {
            await paperRequest(`/api/paper/positions/${encodeURIComponent(position.position_id)}/close`, {
              method: 'POST',
            });
            document.getElementById('paperError').textContent = '';
            await loadPaper();
          } catch (error) {
            document.getElementById('paperError').textContent = `Không đóng được vị thế: ${error.message}`;
            closeButton.disabled = false;
          }
        });
        action.appendChild(closeButton);
        row.appendChild(action);
        body.appendChild(row);
      });
    }

    function renderPendingOrders(orders) {
      const section = document.getElementById('pendingOrdersSection');
      const body = document.getElementById('paperPendingOrders');
      if (!section || !body) return;
      body.replaceChildren();
      if (!Array.isArray(orders) || orders.length === 0) {
        section.style.display = 'none';
        return;
      }
      section.style.display = 'block';
      orders.forEach(order => {
        const row = document.createElement('tr');
        appendPaperCell(row, order.symbol);
        const originLabel = String(order.origin || '').startsWith('auto') ? '🤖 Auto' : '👤 Manual';
        appendPaperCell(row, originLabel);
        appendPaperCell(row, order.order_type || order.side);
        appendPaperCell(row, order.volume);
        appendPaperCell(row, order.price_open);
        appendPaperCell(row, order.stop_loss);
        appendPaperCell(row, order.take_profit);
        const action = document.createElement('td');
        const cancelBtn = document.createElement('button');
        cancelBtn.type = 'button';
        cancelBtn.className = 'paper-button danger';
        cancelBtn.textContent = 'Hủy lệnh';
        cancelBtn.addEventListener('click', async () => {
          cancelBtn.disabled = true;
          try {
            await paperRequest(`/api/paper/orders/${encodeURIComponent(order.order_id)}/cancel`, {
              method: 'POST',
            });
            document.getElementById('paperError').textContent = '';
            await loadPaper();
          } catch (error) {
            document.getElementById('paperError').textContent = `Không hủy được lệnh chờ: ${error.message}`;
            cancelBtn.disabled = false;
          }
        });
        action.appendChild(cancelBtn);
        row.appendChild(action);
        body.appendChild(row);
      });
    }

    function renderPaperHistory(trades) {
      const body = document.getElementById('paperHistory');
      if (!body) return;
      body.replaceChildren();
      const reasons = {
        manual: 'Đóng thủ công',
        stop_loss: 'Stop Loss',
        take_profit: 'Take Profit',
        trailing_profit: '🛡️ Khóa lãi (Trailing SL)',
        break_even: '⚖️ Hòa vốn (BE)',
      };
      trades.forEach(trade => {
        const row = document.createElement('tr');
        appendPaperCell(row, trade.symbol);
        appendPaperCell(row, trade.side);
        appendPaperCell(row, trade.volume);
        appendPaperCell(row, trade.entry_price);
        appendPaperCell(row, trade.exit_price);
        const key = trade.outcome || trade.reason;
        appendPaperCell(row, reasons[key] || reasons[trade.reason] || trade.reason);
        appendPaperCell(row, trade.realized_pnl);
        body.appendChild(row);
      });
    }

    let autoEnableAction = 'enable';
    let autoControlPending = false;
    let autoControlRevision = 0;
    let latestAutoStatus = null;

    function renderAutoStatus(status) {
      latestAutoStatus = status;
      if (status.bias) {
        const biasBadge = document.getElementById('biasBadge');
        if (biasBadge) biasBadge.textContent = `Xu hướng chính: ${status.bias}`;
      }
      const unit = accountUnit();
      const fmtGate = (g) => {
        if (!g || typeof g !== 'object') return g || '-';
        const badgeMap = {
          antitrap_shield: '🛡️ Chặn Bẫy',
          news_blackout: '📰 Khóa Tin Đỏ',
          htf_wall_room: '🧱 Cản Cực Trị Tháng',
          circuit_breaker: '⏸ Cắt Mạch Tạm Nghỉ',
          filled: '⚡ Đã Khớp Lệnh',
          risk_reward: '⚖️ R:R Hẹp',
        };
        const prefix = badgeMap[g.gate] || (g.gate ? `[${g.gate}]` : '');
        const flow = g.measurements?.flow ? ` (${g.measurements.flow})` : '';
        return `${prefix}${flow}: ${g.reason || '-'}`.trim();
      };
      const fmtFunnel = (fn) => {
        if (!fn || typeof fn !== 'object') return '-';
        const entries = Object.entries(fn).filter(([, v]) => Number(v) > 0);
        return entries.length ? entries.map(([k, v]) => `${k}: ${v}`).join(' · ') : 'Chưa có thống kê phiên';
      };
      const fmtDiag = (dg) => {
        if (!dg || typeof dg !== 'object') return '-';
        if (Array.isArray(dg)) return dg.length ? `${dg.length} mục kiểm định OK` : 'Ổn định';
        const parts = Object.entries(dg).slice(0, 4).map(([k, v]) => {
          if (v && typeof v === 'object') {
            const bars = v.clean_bars ?? v.bars ?? v.count;
            return bars !== undefined ? `${k}: ${bars} nến` : `${k}: OK`;
          }
          return `${k}: ${v}`;
        });
        return parts.length ? parts.join(' · ') : 'Ổn định';
      };
      const paramsSymEl = document.getElementById('autoParamsSymbol');
      if (paramsSymEl) paramsSymEl.textContent = status.symbol || '-';
      const allParamsGrid = document.getElementById('autoAllParamsGrid');
      if (allParamsGrid) {
        const tp = status.trading_params || null;
        if (!tp) {
          allParamsGrid.innerHTML = '<span class="muted" style="font-size:12px;">Đang tải tham số...</span>';
        } else {
          const b = (v) => (v ? 'Bật' : 'Tắt');
          const items = [
            ['Luồng 1 (Live)', b(tp.enable_luong_1)],
            ['Loại POI L1', tp.l1_ob_only ? 'Chỉ Strong OB' : 'OB + FVG'],
            ['L1 POI Stack', `${tp.l1_poi_stack_size} tầng`],
            ['L1 Max Touch', `${tp.l1_max_prior_touches} lần`],
            ['L1 Discount Cap', `${tp.l1_discount_pullback_cap} DR`],
            ['L1 Max Chase', `${tp.l1_max_chase_atr}x ATR`],
            ['L1 Max MSS Body', `${tp.l1_max_mss_body_atr}x ATR`],
            ['L1 Retest Breath / Runaway', `${tp.l1_retest_breathing_atr}x / ${tp.l1_expire_runaway_atr}x ATR`],
            ['L1 SFP không MSS', b(tp.l1_allow_sfp_without_mss)],
            ['Khiên FVG Mồi', b(tp.enable_fvg_inducement_shield)],
            ['Cuối tuần đòi MSS', b(tp.weekend_require_mss)],
            ['HTF Wall Room Min', `${tp.htf_wall_room_min_rr}R`],
            ['Risk / Lệnh', `${tp.trade_risk_pct}%`],
            ['Max Vị thế / luồng', `${tp.max_open_per_flow ?? 1} lệnh`],
            ['R:R L1 (Chính / Min / Max)', `${tp.primary_rr}R / ${tp.min_opposing_rr}R / ${tp.max_opposing_rr}R`],
            ['Break-Even Trigger', `${tp.break_even_trigger_r}R`],
            ['Trần Buffer SL thực tế', `${tp.effective_buffer_cap_atr}x ATR`],
            ['SL Dist (AbsMin / Min / Max)', `${tp.sl_abs_min_dist} / ${tp.sl_min_dist} / ${tp.sl_max_dist}`],
            ['US Session SL Mult', `${tp.us_session_max_sl_mult}x`],
            ['TP Range (Floor / Ceiling)', `${tp.tp_floor} / ${tp.tp_ceiling}`],
            ['Anti-Trap Shield (Live)', b(tp.live_antitrap_shield)],
            ['News Blackout (Live)', b(tp.live_news_blackout)],
          ];
          allParamsGrid.innerHTML = items
            .map(([k, v]) => `<span class="stat" style="font-size:12px;"><strong>${k}:</strong> ${v}</span>`)
            .join('');
        }
      }

      const l2ParamsSymEl = document.getElementById('l2ParamsSymbol');
      if (l2ParamsSymEl) l2ParamsSymEl.textContent = status.symbol || '-';
      const l2AllParamsGrid = document.getElementById('l2AllParamsGrid');
      if (l2AllParamsGrid) {
        const tp = status.trading_params || null;
        if (!tp) {
          l2AllParamsGrid.innerHTML = '<span class="muted" style="font-size:12px;">Đang tải tham số...</span>';
        } else {
          const b = (v) => (v ? 'Bật' : 'Tắt');
          const l2Items = [
            ['Trạng thái Luồng 2', `${b(tp.l2_enabled)} (${tp.l2_execution_mode})`],
            ['L2 Min Score (Base / Avoid)', `${tp.l2_base_min_pool_score}đ / ${tp.l2_avoid_zone_min_score}đ`],
            ['L2 Counter Setup', b(tp.l2_allow_counter_setup)],
            ['Anti-Trap Shield (Paper)', b(tp.paper_antitrap_shield)],
            ['News Blackout (Paper)', b(tp.paper_news_blackout)],
            ['Risk / Lệnh', `${tp.trade_risk_pct}%`],
            ['Max Vị thế / luồng L2', `${tp.max_open_per_flow ?? 1} lệnh`],
            ['Break-Even Trigger', `${tp.break_even_trigger_r}R`],
            ['Trần Buffer SL thực tế', `${tp.effective_buffer_cap_atr}x ATR`],
            ['SL Dist (AbsMin / Min / Max)', `${tp.sl_abs_min_dist} / ${tp.sl_min_dist} / ${tp.sl_max_dist}`],
            ['US Session SL Mult', `${tp.us_session_max_sl_mult}x`],
            ['TP Range (Floor / Ceiling)', `${tp.tp_floor} / ${tp.tp_ceiling}`],
          ];
          l2AllParamsGrid.innerHTML = l2Items
            .map(([k, v]) => `<span class="stat" style="font-size:12px;"><strong>${k}:</strong> ${v}</span>`)
            .join('');
        }
      }

      [
        ['mode', status.mode],
        ['symbol', status.symbol],
        ['bias', status.bias],
        ['setup_stage', status.poi_status ? `${status.setup_stage.toUpperCase()} (${status.poi_status})` : status.setup_stage],
        ['sfp_status', status.sfp_status],
        ['day_pnl', status.day_pnl !== null && status.day_pnl !== undefined ? `${status.day_pnl} ${unit}` : '-'],
        ['daily_loss_limit', status.daily_loss_limit !== null && status.daily_loss_limit !== undefined ? `${status.daily_loss_limit} ${unit}` : '-'],
        ['entry_block_reason', status.entry_block_reason],
        ['history_state', status.history_state],
        ['history_attempt', status.history_attempt],
        ['history_progress', status.history_progress],
        ['history_error', status.history_error],
        ['local_bias', status.local_bias],
        ['displacement_mult', status.displacement_mult],
        ['buffer_atr_mult', status.buffer_atr_mult !== undefined ? `${status.buffer_atr_mult}x` : '0.8x'],
        ['swing_left', status.swing_left !== undefined ? `${status.swing_left} nến` : '2 nến'],
        ['target_rr', '1:1.5 - 1:2.5 (Chốt 50% + Runner)'],
        ['trigger_atr', status.trigger_atr !== null && status.trigger_atr !== undefined ? `${status.trigger_atr} (${status.trigger_tf || '3m'})` : '-'],
        ['displacement_threshold', status.displacement_threshold !== null && status.displacement_threshold !== undefined ? `${status.displacement_threshold} giá (${status.displacement_mult}x ATR)` : '-'],
        ['setup_atr', status.setup_atr !== null && status.setup_atr !== undefined ? `${status.setup_atr} (${status.setup_tf || '9m'})` : '-'],
        ['latest_gate', status.latest_gate],
        ['fills_per_hour', status.fills_per_hour],
        ['funnel_counts', status.funnel_counts],
        ['diagnostics', status.diagnostics],
      ].forEach(([field, value]) => {
        const el = document.getElementById(`auto-${field}`);
        if (el) {
          if (field === 'latest_gate' && value && typeof value === 'object') {
            el.textContent = fmtGate(value);
            el.title = JSON.stringify(value);
          } else if (field === 'funnel_counts' && value && typeof value === 'object') {
            el.textContent = fmtFunnel(value);
            el.title = JSON.stringify(value);
          } else if (field === 'diagnostics' && value && typeof value === 'object') {
            el.textContent = fmtDiag(value);
            el.title = JSON.stringify(value);
          } else {
            el.textContent =
              value === null || value === undefined || value === ''
                ? '-'
                : (typeof value === 'object' ? JSON.stringify(value) : String(value));
          }
          if (field === 'setup_stage') {
            el.style.color = '#4da3ff';
            el.style.fontWeight = '600';
          }
        }
      });
      const dispInput = document.getElementById('autoDisplacementMult');
      if (dispInput && status.displacement_mult !== undefined && !dispInput.matches(':focus')) {
        dispInput.value = status.displacement_mult;
      }
      const bufferInput = document.getElementById('autoBufferAtrMult');
      if (bufferInput && status.buffer_atr_mult !== undefined && !bufferInput.matches(':focus')) {
        bufferInput.value = status.buffer_atr_mult;
      }
      const swingInput = document.getElementById('autoSwingLeft');
      if (swingInput && status.swing_left !== undefined && !swingInput.matches(':focus')) {
        swingInput.value = status.swing_left;
      }
      const setInputIfIdle = (id, val) => {
        const el = document.getElementById(id);
        if (el && val !== undefined && !el.matches(':focus')) {
          el.value = val === null ? '' : val;
        }
      };
      const l2Toggle = document.getElementById('l2EnabledToggle');
      if (l2Toggle && status.l2_enabled !== undefined && !l2Toggle.matches(':focus')) {
        l2Toggle.checked = Boolean(status.l2_enabled);
      }
      setInputIfIdle('l2TriggerTf', status.l2_trigger_tf);
      setInputIfIdle('l2SetupTf', status.l2_setup_tf);
      setInputIfIdle('l2MacroTf', status.l2_macro_tf);
      setInputIfIdle('l2BufferAtrMult', status.l2_buffer_atr_mult);
      setInputIfIdle('l2SwingLeft', status.l2_swing_left);
      setInputIfIdle('l2MaxPenetrationAtr', status.max_penetration_atr);
      setInputIfIdle('l2MinPenetrationAtr', status.l2_min_penetration_atr);
      setInputIfIdle('l2MinWickBodyRatio', status.min_wick_body_ratio);
      setInputIfIdle('l2EqhToleranceAtr', status.eqh_tolerance_atr);
      setInputIfIdle('l2PrimaryRr', status.l2_primary_rr);
      setInputIfIdle('l2MinOpposingRr', status.l2_min_opposing_rr);
      setInputIfIdle('l2MaxOpposingRr', status.l2_max_opposing_rr);
      setInputIfIdle('l2MinPoolScore', status.l2_min_pool_score);
      const l2CounterEl = document.getElementById('l2AllowCounterSetup');
      if (l2CounterEl && !l2CounterEl.matches(':focus')) {
        l2CounterEl.value = status.l2_allow_counter_setup === null || status.l2_allow_counter_setup === undefined
          ? 'default'
          : (status.l2_allow_counter_setup ? 'true' : 'false');
      }
      const l1SymLbl = document.getElementById('l1ActiveSymbolLabel');
      if (l1SymLbl && status.symbol) {
        l1SymLbl.textContent = status.symbol;
      }
      const l2SymLbl = document.getElementById('l2ActiveSymbolLabel');
      if (l2SymLbl && status.symbol) {
        l2SymLbl.textContent = status.symbol;
      }
      const l2PresetEl = document.getElementById('l2PresetSelect');
      const l2PresetVal = status.l2_timeframe_preset;
      if (l2PresetEl && l2PresetVal && !l2PresetEl.matches(':focus')) {
        const hasL2Opt = Array.from(l2PresetEl.options).some(o => o.value === l2PresetVal);
        l2PresetEl.value = hasL2Opt ? l2PresetVal : 'custom';
      }
      const maxPenStat = document.getElementById('auto-max_penetration_atr');
      if (maxPenStat && status.max_penetration_atr !== undefined) {
        maxPenStat.textContent = status.max_penetration_atr;
      }
      const minWickStat = document.getElementById('auto-min_wick_body_ratio');
      if (minWickStat && status.min_wick_body_ratio !== undefined) {
        minWickStat.textContent = status.min_wick_body_ratio;
      }
      const eqhTolStat = document.getElementById('auto-eqh_tolerance_atr');
      if (eqhTolStat && status.eqh_tolerance_atr !== undefined) {
        eqhTolStat.textContent = status.eqh_tolerance_atr;
      }
      const bypassToggle = document.getElementById('bypassDailyLossToggle');
      if (bypassToggle && status.bypass_daily_loss !== undefined && !bypassToggle.matches(':focus')) {
        bypassToggle.checked = Boolean(status.bypass_daily_loss);
      }
      const bypassStat = document.getElementById('auto-bypass_daily_loss');
      if (bypassStat) {
        const isLiveMode = paperStatus?.trading_mode === 'live';
        bypassStat.textContent = status.bypass_daily_loss
          ? (isLiveMode ? 'BẬT (Bỏ qua giới hạn lỗ phiên Live)' : 'BẬT (Bypass & Reset $500 Paper)')
          : 'Tắt';
        bypassStat.style.color = status.bypass_daily_loss ? '#e74c3c' : 'inherit';
        bypassStat.style.fontWeight = status.bypass_daily_loss ? 'bold' : 'normal';
      }
      const triggerSelect = document.getElementById('autoTriggerTf');
      const setupSelect = document.getElementById('autoSetupTf');
      const macroSelect = document.getElementById('autoMacroTf');
      const presetSelect = document.getElementById('autoPresetSelect');
      if (triggerSelect && status.trigger_tf && !triggerSelect.matches(':focus')) {
        triggerSelect.value = status.trigger_tf;
      }
      if (setupSelect && status.setup_tf && !setupSelect.matches(':focus')) {
        setupSelect.value = status.setup_tf;
      }
      if (macroSelect && status.macro_tf && !macroSelect.matches(':focus')) {
        macroSelect.value = status.macro_tf;
      }
      if (presetSelect && status.timeframe_preset && !presetSelect.matches(':focus')) {
        const hasOpt = Array.from(presetSelect.options).some(o => o.value === status.timeframe_preset);
        presetSelect.value = hasOpt ? status.timeframe_preset : 'custom';
      }
      const tfStatEl = document.getElementById('auto-timeframe_preset');
      if (tfStatEl) {
        const tr = status.trigger_tf || '3min';
        const st = status.setup_tf || '9min';
        const mc = status.macro_tf || '1h';
        const lbl = status.timeframe_preset_label ? ` — ${status.timeframe_preset_label}` : '';
        tfStatEl.textContent = `${tr} / ${st} / ${mc}${lbl}`;
      }
      const historyLabels = {
        checking: 'Đang kiểm tra',
        backfilling: 'Đang backfill',
        ready: 'Đã đủ dữ liệu',
        unavailable: 'Chưa đủ dữ liệu',
      };
      document.getElementById('auto-history_state').textContent =
        historyLabels[status.history_state] || String(status.history_state || '-');
      document.getElementById('auto-history_attempt').textContent =
        `${status.history_attempt ?? 0}/4`;
      const enableButton = document.getElementById('autoEnable');
      const enableButtonState = {
        off: { label: 'Enable auto', action: 'enable', disabled: false },
        running: { label: 'Auto đang chạy', action: 'enable', disabled: true },
        paused: { label: 'Tiếp tục auto', action: 'resume', disabled: false },
        blocked: { label: 'Auto bị chặn', action: 'enable', disabled: true },
      }[status.mode];
      if (!enableButtonState) {
        throw new Error(`Trạng thái auto không hợp lệ: ${status.mode}`);
      }
      enableButton.textContent = enableButtonState.label;
      enableButton.disabled = enableButtonState.disabled || autoControlPending;
      autoEnableAction = enableButtonState.action;
      document.getElementById('autoPause').disabled =
        autoControlPending || status.mode === 'off' || status.mode === 'paused';
    }

    async function controlAuto(action) {
      if (autoControlPending) return;

      autoControlPending = true;
      autoControlRevision += 1;
      const enableButton = document.getElementById('autoEnable');
      const pauseButton = document.getElementById('autoPause');
      const error = document.getElementById('autoError');
      if (latestAutoStatus) {
        renderAutoStatus(latestAutoStatus);
      } else {
        enableButton.disabled = true;
        pauseButton.disabled = true;
      }
      error.textContent = '';
      try {
        const symbolSelect = document.getElementById('paperSymbol');
        const currentSymbol = symbolSelect ? symbolSelect.value : (paperStatus?.selected_symbol || 'BTCUSDc');
        const status = await paperRequest('/api/paper/auto/control', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ action, symbol: currentSymbol }),
        });
        renderAutoStatus(status);
        document.getElementById('autoStatusError').textContent = '';
      } catch (requestError) {
        error.textContent = `Không thể cập nhật auto: ${requestError.message}`;
      } finally {
        autoControlPending = false;
        autoControlRevision += 1;
        if (latestAutoStatus) renderAutoStatus(latestAutoStatus);
      }
    }

    async function loadPaper() {
      const revision = paperSelectionRevision;
      if (paperLoadPromise) {
        const activeLoad = paperLoadPromise;
        const activeRevision = paperLoadRevision;
        const result = await activeLoad;
        if (revision !== paperSelectionRevision) return false;
        return activeRevision === paperSelectionRevision ? result : loadPaper();
      }

      paperLoadRevision = revision;
      const load = refreshPaper(revision);
      const trackedLoad = load.finally(() => {
        if (paperLoadPromise === trackedLoad) {
          paperLoadPromise = null;
          paperLoadRevision = null;
        }
      });
      paperLoadPromise = trackedLoad;
      return trackedLoad;
    }

    async function refreshPaper(revision) {
      try {
        const status = await paperRequest('/api/paper/status');
        if (revision !== paperSelectionRevision) return false;
        paperStatus = status;
        syncManualSlTp(false);
        const modeBadge = document.getElementById('tradingModeBadge');
        const openBtnEl = document.getElementById('paperOpen');
        if (modeBadge) {
          if (status.trading_mode === 'live') {
            const acc = status.account_login ? ` #${status.account_login}` : '';
            const ccy = status.account_currency ? ` · ${status.account_currency}` : '';
            modeBadge.textContent = `🔴 LIVE TRADING (MT5${acc}${ccy})`;
            modeBadge.style.color = '#f87171';
            modeBadge.style.borderColor = '#ef4444';
            modeBadge.style.backgroundColor = 'rgba(239, 68, 68, 0.15)';
            if (openBtnEl) openBtnEl.textContent = '🚀 Gửi lệnh Thị trường MT5 (Live)';
          } else {
            modeBadge.textContent = '🟢 Paper Trading (Giả lập)';
            modeBadge.style.color = '#34d399';
            modeBadge.style.borderColor = '#10b981';
            modeBadge.style.backgroundColor = 'rgba(16, 185, 129, 0.15)';
            if (openBtnEl) openBtnEl.textContent = 'Xác nhận mở Paper Trade';
          }
        }
        const connection = document.getElementById('paperConnection');
        connection.textContent = status.connected ? 'MT5: đã kết nối' : 'MT5: mất kết nối';
        const age = status.quote_age_seconds;
        document.getElementById('paperQuoteAge').textContent =
          age === null || age === undefined ? 'Báo giá: chưa có' : `Báo giá: ${Number(age).toFixed(1)} giây`;
        document.getElementById('paperStatusMessage').textContent =
          status.recovery_error || status.symbol_error ||
          (status.recovery_complete
            ? (status.trading_mode === 'live' ? 'Hệ thống Live MT5 sẵn sàng giao dịch 24/7.' : 'Paper trading sẵn sàng khi báo giá còn mới.')
            : 'Đang phục hồi lịch sử MT5.');
        document.getElementById('paperPreview').disabled = !status.can_open;
        if (!status.can_open) clearPaperPreview();

        const errors = [];
        let symbols = cachedSymbols;
        if (!symbols) {
          try {
            symbols = await paperRequest('/api/paper/symbols');
            if (revision !== paperSelectionRevision) return false;
            cachedSymbols = symbols;
            renderPaperSymbols(symbols, status.selected_symbol);
          } catch (error) {
            if (revision !== paperSelectionRevision) return false;
            paperSymbolsReady = false;
            errors.push(`Không tải được danh sách symbol: ${error.message}`);
          }
        }
        paperSymbolsReady = Boolean(
          symbols && symbols.some(item => item.symbol === status.selected_symbol && item.supported)
        );
        const select = document.getElementById('paperSymbol');
        if (select && select.value !== status.selected_symbol && symbols?.some(s => s.symbol === status.selected_symbol)) {
          select.value = status.selected_symbol;
        }

        const autoStatusRevision = autoControlRevision;
        const currentSym = status.selected_symbol || (select ? select.value : 'BTCUSDc');
        const autoStatusUrl = currentSym
          ? `/api/paper/auto/status?symbol=${encodeURIComponent(currentSym)}`
          : '/api/paper/auto/status';
        const [accountResult, positionsResult, ordersResult, autoStatusResult] =
          await Promise.allSettled([
            paperRequest('/api/paper/account'),
            paperRequest('/api/paper/positions'),
            paperRequest('/api/paper/orders'),
            paperRequest(autoStatusUrl),
          ]);
        if (revision !== paperSelectionRevision) return false;
        if (accountResult.status === 'fulfilled') renderPaperAccount(accountResult.value);
        if (positionsResult.status === 'fulfilled') renderPaperPositions(positionsResult.value);
        if (ordersResult.status === 'fulfilled') renderPendingOrders(ordersResult.value);
        if (autoStatusResult.status === 'fulfilled') {
          if (
            autoStatusRevision === autoControlRevision &&
            !autoControlPending
          ) {
            renderAutoStatus(autoStatusResult.value);
            document.getElementById('autoStatusError').textContent = '';
          }
        } else if (
          autoStatusRevision === autoControlRevision &&
          !autoControlPending
        ) {
          document.getElementById('autoStatusError').textContent =
            `Không tải được trạng thái auto: ${autoStatusResult.reason.message}`;
        }
        updateHeaderFromRealtime();
        [accountResult, positionsResult].forEach(result => {
          if (result.status === 'rejected') errors.push(result.reason.message);
        });
        document.getElementById('paperError').textContent = errors.join(' · ');
        return Boolean(paperStatus && paperSymbolsReady);
      } catch (error) {
        if (revision !== paperSelectionRevision) return false;
        paperSymbolsReady = false;
        document.getElementById('paperError').textContent = `Lỗi kết nối giao dịch: ${error.message}`;
        return false;
      }
    }

    async function switchScreen(screen) {
      activeScreen = screen;
      document.querySelectorAll('#screenNav .screen-tab').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.screen === screen);
      });
      document.querySelectorAll('.screen-panel').forEach(panel => {
        panel.classList.toggle('active', panel.dataset.screen === screen);
      });
      if (!sharedSymbolReady) return;
      if (screen === 'analysis') {
        if (snapshotLoadedRevision !== paperSelectionRevision || !snapshot) {
          await loadSnapshot();
        } else {
          if (!chart) initChart();
          buildTfSwitch(snapshot.timeframes);
        }
        const chartEl = document.getElementById('chart');
        if (chart && chartEl && chartEl.clientWidth > 0) {
          chart.applyOptions({ width: chartEl.clientWidth });
        }
      } else if (screen === 'pools') {
        if (snapshotLoadedRevision !== paperSelectionRevision || !snapshot) {
          await loadSnapshot();
        }
        if (poolsLoadedRevision !== paperSelectionRevision) {
          await loadPools(poolTf || activeTf || '9min');
        } else {
          renderPoolChart(poolTf || activeTf || '9min', latestPools);
        }
        const poolChartEl = document.getElementById('poolChart');
        if (poolChart && poolChartEl && poolChartEl.clientWidth > 0) {
          poolChart.applyOptions({ width: poolChartEl.clientWidth });
        }
      } else if (screen === 'luong2') {
        await loadLuong2();
      } else if (screen === 'experimental') {
        await loadExperimentalFlows();
      } else if (screen === 'plan') {
        await loadPlanManager();
      }
    }

    document.querySelectorAll('#screenNav .screen-tab').forEach(btn => {
      btn.addEventListener('click', () => {
        if (btn.dataset.screen) switchScreen(btn.dataset.screen);
      });
    });

    const refreshSnapshotBtn = document.getElementById('refreshSnapshotBtn');
    if (refreshSnapshotBtn) {
      refreshSnapshotBtn.addEventListener('click', () => {
        if (sharedSymbolReady) loadSnapshot();
      });
    }
    const refreshPoolsBtn = document.getElementById('refreshPoolsBtn');
    if (refreshPoolsBtn) {
      refreshPoolsBtn.addEventListener('click', async () => {
        if (!sharedSymbolReady) return;
        const originalText = refreshPoolsBtn.textContent;
        refreshPoolsBtn.disabled = true;
        refreshPoolsBtn.textContent = 'Đang tải...';
        try {
          await loadSnapshot();
          await loadPools(poolTf || activeTf || '9min');
        } finally {
          refreshPoolsBtn.disabled = false;
          refreshPoolsBtn.textContent = originalText;
        }
      });
    }

    document.getElementById('paperSymbol').addEventListener('change', async event => {
      const revision = ++paperSelectionRevision;
      sharedSymbolReady = false;
      manualSlEdited = false;
      manualTpEdited = false;
      clearPaperPreview();
      try {
        const result = await paperRequest('/api/paper/watch', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ symbol: event.target.value }),
        });
        if (revision !== paperSelectionRevision) return;
        const confirmedRevision = ++paperSelectionRevision;
        paperStatus = { ...(paperStatus || {}), selected_symbol: result.selected_symbol };
        event.target.value = result.selected_symbol;
        updateSubtabButtons(result.selected_symbol);
        sharedSymbolReady = false;
        clearAnalysisView();
        sharedSymbolReady = true;
        const screenTasks = [];
        if (activeScreen === 'analysis') {
          screenTasks.push(loadSnapshot());
        } else if (activeScreen === 'pools') {
          screenTasks.push(loadSnapshot().then(() => loadPools(poolTf || activeTf || '9min')));
        } else if (activeScreen === 'plan') {
          screenTasks.push(loadPlanManager());
        } else if (activeScreen === 'experimental') {
          screenTasks.push(loadExperimentalFlows());
        } else if (activeScreen === 'luong2') {
          screenTasks.push(loadLuong2());
        }
        const [statusReady] = await Promise.all([loadPaper(), ...screenTasks]);
        if (
          !statusReady ||
          confirmedRevision !== paperSelectionRevision ||
          paperStatus?.selected_symbol !== result.selected_symbol
        ) return;
      } catch (error) {
        if (revision !== paperSelectionRevision) return;
        document.getElementById('paperError').textContent = `Không chọn được symbol: ${error.message}`;
      }
    });

    document.querySelectorAll('.paper-subtab').forEach(btn => {
      btn.addEventListener('click', () => {
        const sym = btn.getAttribute('data-symbol');
        if (sym) {
          switchSymbolTab(sym);
        }
      });
    });

    document.getElementById('autoEnable').addEventListener(
      'click',
      () => controlAuto(autoEnableAction)
    );
    document.getElementById('autoPause').addEventListener(
      'click',
      () => controlAuto('pause')
    );
    const PRESET_MAP = {
      '15m_1h_4h': ['15min', '1h', '4h'],
      '9m_45m_3h': ['9min', '45min', '3h'],
      '5m_15m_1h': ['5min', '15min', '1h'],
      '5m_15m_4h': ['5min', '15min', '4h'],
      '3m_9m_1h': ['3min', '9min', '1h'],
    };
    const bindPresetSelect = (selectId, trigId, setupId, macroId) => {
      const sel = document.getElementById(selectId);
      if (!sel) return;
      sel.addEventListener('change', () => {
        const pair = PRESET_MAP[sel.value];
        if (pair) {
          const tEl = document.getElementById(trigId);
          const sEl = document.getElementById(setupId);
          const mEl = document.getElementById(macroId);
          if (tEl) tEl.value = pair[0];
          if (sEl) sEl.value = pair[1];
          if (mEl) mEl.value = pair[2];
        }
      });
    };
    bindPresetSelect('autoPresetSelect', 'autoTriggerTf', 'autoSetupTf', 'autoMacroTf');
    bindPresetSelect('l2PresetSelect', 'l2TriggerTf', 'l2SetupTf', 'l2MacroTf');

    const bypassDailyLossToggle = document.getElementById('bypassDailyLossToggle');
    if (bypassDailyLossToggle) {
      bypassDailyLossToggle.addEventListener('change', async (e) => {
        const isBypass = e.target.checked;
        const isLive = paperStatus?.trading_mode === 'live';
        const confirmMsg = isBypass
          ? (isLive
              ? "BẬT Bypass Session Loss trên tài khoản LIVE MT5? Bot sẽ tạm bỏ qua giới hạn lỗ phiên 8% để tiếp tục mở lệnh (số dư MT5 giữ nguyên)."
              : "BẬT Bypass Session Loss (Paper)? Số dư giả lập sẽ được đặt lại về 500 USD và bỏ qua giới hạn lỗ phiên.")
          : "Tắt chế độ Bypass Session Loss? Hệ thống sẽ áp dụng lại giới hạn lỗ phiên 8% bình thường.";
        if (!confirm(confirmMsg)) {
          e.target.checked = !isBypass;
          return;
        }
        bypassDailyLossToggle.disabled = true;
        try {
          const symbolSelect = document.getElementById('paperSymbol');
          const currentSymbol = symbolSelect ? symbolSelect.value : (paperStatus?.selected_symbol || 'BTCUSDc');
          const status = await paperRequest('/api/paper/auto/bypass-daily-loss', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ bypass: isBypass, reset_capital: isBypass, symbol: currentSymbol }),
          });
          renderAutoStatus(status);
          await loadPaper();
        } catch (error) {
          alert(`Thao tác thất bại: ${error.message}`);
          e.target.checked = !isBypass;
        } finally {
          bypassDailyLossToggle.disabled = false;
        }
      });
    }
    document.getElementById('applyCustomTfBtn').addEventListener('click', async () => {
      const applyBtn = document.getElementById('applyCustomTfBtn');
      const trigger = document.getElementById('autoTriggerTf').value;
      const setup = document.getElementById('autoSetupTf').value;
      const macro = document.getElementById('autoMacroTf').value;
      const dispInput = document.getElementById('autoDisplacementMult');
      const dispVal = dispInput ? parseFloat(dispInput.value) : 0.5;
      const bufferInput = document.getElementById('autoBufferAtrMult');
      const bufferVal = bufferInput ? parseFloat(bufferInput.value) : 0.8;
      const swingInput = document.getElementById('autoSwingLeft');
      const swingVal = swingInput ? parseInt(swingInput.value, 10) : 2;
      const symbolSelect = document.getElementById('paperSymbol');
      const currentSymbol = symbolSelect ? symbolSelect.value : (paperStatus?.selected_symbol || 'BTCUSDc');
      const origText = applyBtn.textContent;
      applyBtn.textContent = 'Đang nạp nến & đồng bộ...';
      applyBtn.disabled = true;
      const errBox = document.getElementById('autoError');
      const okBox = document.getElementById('autoSuccess');
      if (errBox) errBox.textContent = '';
      if (okBox) okBox.textContent = `⏳ Đang tải nến và đồng bộ cấu hình Luồng 1 cho ${currentSymbol}...`;
      try {
        const status = await paperRequest('/api/paper/auto/timeframes', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            symbol: currentSymbol,
            trigger_tf: trigger,
            setup_tf: setup,
            macro_tf: macro,
            displacement_mult: Number.isFinite(dispVal) && dispVal > 0 ? dispVal : 0.5,
            buffer_atr_mult: Number.isFinite(bufferVal) && bufferVal > 0 ? bufferVal : 0.8,
            swing_left: Number.isInteger(swingVal) && swingVal >= 1 ? swingVal : 2,
          }),
        });
        renderAutoStatus(status);
        if (okBox) {
          okBox.textContent = `✓ Đã áp dụng thành công cho ${currentSymbol}! Xu hướng chính: ${status.bias || '-'}`;
          setTimeout(() => {
            if (okBox && okBox.textContent.startsWith('✓')) okBox.textContent = '';
          }, 4500);
        }
        if (activeScreen === 'analysis') {
          loadSnapshot();
        }
      } catch (err) {
        if (okBox) okBox.textContent = '';
        if (errBox) errBox.textContent = `Không thể áp dụng cấu hình: ${err.message}`;
      } finally {
        applyBtn.textContent = origText;
        applyBtn.disabled = false;
      }
    });

    ['paperSide', 'paperVolume', 'paperStopLoss', 'paperTakeProfit'].forEach(id => {
      document.getElementById(id).addEventListener('input', clearPaperPreview);
      document.getElementById(id).addEventListener('change', clearPaperPreview);
    });
    document.getElementById('paperSide').addEventListener('change', () => {
      manualSlEdited = false;
      manualTpEdited = false;
      syncManualSlTp(true);
    });
    document.getElementById('paperStopLoss').addEventListener('input', event => {
      manualSlEdited = event.target.value.trim() !== '';
    });
    document.getElementById('paperTakeProfit').addEventListener('input', event => {
      manualTpEdited = event.target.value.trim() !== '';
    });

    document.getElementById('paperPreview').addEventListener('click', async () => {
      clearPaperPreview();
      try {
        const payload = paperPayload();
        const preview = await paperRequest('/api/paper/preview', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        if (preview.stop_loss) {
          document.getElementById('paperStopLoss').value = preview.stop_loss;
          payload.stop_loss = preview.stop_loss;
        }
        if (preview.take_profit) {
          document.getElementById('paperTakeProfit').value = preview.take_profit;
          payload.take_profit = preview.take_profit;
        }
        paperPreviewRequest = payload;
        document.getElementById('paperPreviewResult').textContent =
          `Giá vào ${preview.entry_price} · SL ${preview.stop_loss} · TP ${preview.take_profit} · Margin ước tính ${preview.margin_required} ${accountUnit()}`;
        document.getElementById('paperOpen').disabled = !paperStatus?.can_open;
        document.getElementById('paperError').textContent = '';
      } catch (error) {
        document.getElementById('paperError').textContent = `Lệnh không hợp lệ: ${error.message}`;
      }
    });

    document.getElementById('paperOpen').addEventListener('click', async () => {
      if (!paperPreviewRequest || !paperStatus?.can_open) return;
      document.getElementById('paperOpen').disabled = true;
      try {
        await paperRequest('/api/paper/positions', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(paperPreviewRequest),
        });
        manualSlEdited = false;
        manualTpEdited = false;
        clearPaperPreview();
        await loadPaper();
        syncManualSlTp(true);
      } catch (error) {
        document.getElementById('paperError').textContent = `Không gửi được lệnh giao dịch: ${error.message}`;
      }
    });

    const exportHistoryBtn = document.getElementById('exportHistoryMdBtn');
    if (exportHistoryBtn) {
      exportHistoryBtn.addEventListener('click', async () => {
        try {
          exportHistoryBtn.disabled = true;
          exportHistoryBtn.textContent = 'Đang xuất file...';
          const res = await paperRequest('/api/paper/history/export', { method: 'POST' });
          exportHistoryBtn.textContent = '✅ Đã lưu reports/trade_history.md';
          setTimeout(() => {
            exportHistoryBtn.textContent = '📁 Xuất lại file .md';
            exportHistoryBtn.disabled = false;
          }, 3500);
        } catch (err) {
          alert('Lỗi xuất file: ' + err.message);
          exportHistoryBtn.disabled = false;
          exportHistoryBtn.textContent = '📁 Xuất lại file .md';
        }
      });
    }

    // =====================================================================
    // BẢNG QUẢN LÝ & CHỈNH SỬA PLAN THANH KHOẢN + KHIÊN TIN ĐỎ (TAB PLAN)
    // =====================================================================
    function currentPlanSymbol() {
      const sel = document.getElementById('paperSymbol');
      return (sel && sel.value) ? sel.value : (paperStatus?.selected_symbol || 'BTCUSDc');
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
          : `📐 <b>${sym}:</b> Bấm <i>"🔄 Tự tính lại Plan 5 mã"</i> để nạp Dealing Range & các mốc D1/W1/M1 chuyên biệt mới nhất.`;
      }

      // Render Key Levels table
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
          const srcCell = appendPaperCell(tr, srcLabel);
          if (isPers) {
            srcCell.style.color = '#fbbf24';
            srcCell.style.fontWeight = '600';
          } else if (isDailyAnchor) {
            srcCell.style.color = '#38bdf8';
            srcCell.style.fontWeight = '600';
          }
          const sideCell = appendPaperCell(tr, kl.side === 'sell' ? '🔴 BSL (Đỉnh)' : '🟢 SSL (Đáy)');
          sideCell.style.color = kl.side === 'sell' ? '#ff7e67' : '#7ce7ac';
          sideCell.style.fontWeight = '600';

          const pxCell = appendPaperCell(tr, fmtPrice(kl.price, sym));
          pxCell.style.fontFamily = 'monospace';
          pxCell.style.fontWeight = '700';

          const niceLbl = kl.label || KIND_LABELS[kl.kind] || kl.kind;
          appendPaperCell(tr, `${niceLbl} [${kl.source_tf || '1d'}]`);
          appendPaperCell(tr, `${kl.base_score ?? 3.2}đ`);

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
              const updated = await paperRequest('/api/plan/key-level', {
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
              const updated = await paperRequest('/api/plan/key-level/toggle', {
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
              const updated = await paperRequest('/api/plan/key-level/delete', {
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

      // Render Avoid Zones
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
              const updated = await paperRequest('/api/plan/avoid-zone/delete', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ symbol: sym, index: idx }),
              });
              renderPlanData(updated);
            });
            item.append(txt, rm);
            azBox.appendChild(item);
          });
        }
      }

      // Render News Blackout Windows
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
          appendPaperCell(tr, w.manual ? '📌 Thủ công' : '🤖 Auto');
          appendPaperCell(tr, w._wtype === 'thin' ? `🏖️ ${w.title}` : w.title);
          appendPaperCell(tr, (w.currencies || []).join(', '));
          appendPaperCell(tr, `${w.start_vn} → ${w.end_vn}`);
          const stCell = appendPaperCell(tr, w.active_now ? '🔴 ĐANG KHÓA' : '⏳ Đã lên lịch');
          stCell.style.color = w.active_now ? '#ff7e67' : '#fbbf24';
          stCell.style.fontWeight = '600';

          const delTd = document.createElement('td');
          const dBtn = document.createElement('button');
          dBtn.type = 'button';
          dBtn.className = 'paper-button danger';
          dBtn.style.padding = '3px 7px';
          dBtn.textContent = '✕';
          dBtn.addEventListener('click', async () => {
            const updated = await paperRequest(`/api/plan/news-blackout/delete?symbol=${encodeURIComponent(sym)}`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ window_type: w._wtype, index: w._index }),
            });
            renderPlanData(updated);
            flashPlanMsg('Đã gỡ cửa sổ khóa tin.');
          });
          delTd.appendChild(dBtn);
          tr.appendChild(delTd);
          nwBody.appendChild(tr);
        });
      }
    }

    async function loadPlanManager() {
      try {
        const sym = currentPlanSymbol();
        const data = await paperRequest(`/api/plan?symbol=${encodeURIComponent(sym)}`);
        renderPlanData(data);
      } catch (e) {
        flashPlanMsg(`Không tải được Plan: ${e.message}`, true);
      }
    }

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
          const updated = await paperRequest('/api/plan/key-level', {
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
          const updated = await paperRequest('/api/plan/avoid-zone', {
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
          const updated = await paperRequest(`/api/plan/news-blackout?symbol=${encodeURIComponent(sym)}`, {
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
          const updated = await paperRequest(`/api/plan/news-blackout?symbol=${encodeURIComponent(sym)}`, {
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
        planRebuildAutoBtn.textContent = '⏳ Đang tính lại 5 mã & quét lịch tin...';
        try {
          const sym = currentPlanSymbol();
          const updated = await paperRequest(`/api/plan/rebuild?symbol=${encodeURIComponent(sym)}`, { method: 'POST' });
          renderPlanData(updated);
          flashPlanMsg('✓ Đã làm mới toàn bộ mốc Auto 5 mã (giữ nguyên 100% mốc Ghim 📌 của bạn)!');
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
        const sym = currentPlanSymbol();
        const updated = await paperRequest(`/api/plan/restore-hidden?symbol=${encodeURIComponent(sym)}`, { method: 'POST' });
        renderPlanData(updated);
        flashPlanMsg(`✓ Đã khôi phục các mốc Auto đã ẩn cho ${sym}!`);
      });
    }

    const L2_SYMBOLS = ['BTCUSDc', 'XAUUSDc', 'EURUSDc', 'USDJPYc', 'GBPUSDc'];

    function renderLuong2Screen(l2Data, radarStatuses) {
      const errEl = document.getElementById('l2Error');
      const statsEl = document.getElementById('l2AccountStats');
      const radarEl = document.getElementById('l2RadarBody');
      const openEl = document.getElementById('l2OpenPositions');
      const histEl = document.getElementById('l2ClosedHistory');
      if (!statsEl || !radarEl || !openEl || !histEl) return;

      if (errEl) errEl.textContent = '';
      statsEl.replaceChildren();
      if (!l2Data || !l2Data.enabled) {
        const s = document.createElement('span');
        s.className = 'stat';
        s.textContent = 'Luồng 2 Paper đang tắt (L2_PAPER_MODE = False).';
        statsEl.appendChild(s);
      } else {
        const pnl = Number(l2Data.realized_pnl || 0);
        const total = Number(l2Data.wins || 0) + Number(l2Data.losses || 0);
        const wr = total > 0 ? `${Math.round((Number(l2Data.wins || 0) / total) * 100)}%` : '-';
        [
          ['Số dư ảo', `${Number(l2Data.balance || 0).toFixed(2)} USC`],
          ['Equity ảo', `${Number(l2Data.equity || 0).toFixed(2)} USC`],
          ['Margin đã dùng', `${Number(l2Data.margin_used || 0).toFixed(2)} USC`],
          ['Margin khả dụng', `${Number(l2Data.margin_available || 0).toFixed(2)} USC`],
          ['Đòn bẩy Paper', `1:${l2Data.leverage || 500}`],
          ['Thành tích', `${l2Data.wins || 0}W / ${l2Data.losses || 0}L (WR ${wr})`],
          ['Lãi/Lỗ đã chốt', `${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)} USC`],
        ].forEach(([lbl, val]) => {
          const st = document.createElement('span');
          st.className = 'stat';
          const strong = document.createElement('strong');
          strong.textContent = `${lbl}: ${val}`;
          st.appendChild(strong);
          statsEl.appendChild(st);
        });
      }

      radarEl.replaceChildren();
      (radarStatuses || []).forEach(st => {
        if (!st) return;
        const row = document.createElement('tr');
        appendPaperCell(row, st.symbol || '-');
        const l2Tr = st.l2_trigger_tf || '-';
        const l2St = st.l2_setup_tf || '-';
        const l2Mc = st.l2_macro_tf || '-';
        appendPaperCell(row, `${l2Tr} / ${l2St} / ${l2Mc}`);
        appendPaperCell(row, `${st.l2_bias || '-'} / ${st.local_bias || '-'}`);
        const sfpCell = appendPaperCell(row, st.sfp_status || '-');
        sfpCell.style.color = String(st.sfp_status || '').includes('✅') ? '#00e676' : '#cbd5e1';
        sfpCell.style.fontWeight = '500';
        radarEl.appendChild(row);
      });

      openEl.replaceChildren();
      const openList = Array.isArray(l2Data?.open_positions) ? l2Data.open_positions : [];
      if (openList.length === 0) {
        const r = document.createElement('tr');
        const td = document.createElement('td');
        td.colSpan = 8;
        td.className = 'muted';
        td.textContent = 'Chưa có vị thế Luồng 2 Paper nào đang mở.';
        r.appendChild(td);
        openEl.appendChild(r);
      } else {
        openList.forEach(pos => {
          const row = document.createElement('tr');
          appendPaperCell(row, pos.symbol);
          appendPaperCell(row, String(pos.side || '').toUpperCase());
          appendPaperCell(row, pos.volume);
          appendPaperCell(row, pos.entry_price);
          appendPaperCell(row, pos.stop_loss);
          appendPaperCell(row, pos.take_profit);
          const pnlNum = Number(pos.unrealized_pnl);
          const pnlTxt = Number.isFinite(pnlNum) ? `${pnlNum >= 0 ? '+' : ''}${pnlNum.toFixed(2)} USD (${pnlNum >= 0 ? '+' : ''}${Math.round(pnlNum * 100)} USC)` : '-';
          const pnlCell = appendPaperCell(row, pnlTxt);
          if (Number.isFinite(pnlNum)) {
            pnlCell.style.color = pnlNum >= 0 ? '#7ce7ac' : '#ff7e67';
            pnlCell.style.fontWeight = '600';
          }
          const tdAct = document.createElement('td');
          const closeBtn = document.createElement('button');
          closeBtn.type = 'button';
          closeBtn.className = 'paper-button danger';
          closeBtn.textContent = 'Đóng Paper';
          closeBtn.addEventListener('click', async () => {
            closeBtn.disabled = true;
            try {
              await paperRequest(`/api/l2-paper/positions/${encodeURIComponent(pos.position_id)}/close`, { method: 'POST' });
              await loadLuong2();
            } catch (e) {
              if (errEl) errEl.textContent = `Không đóng được lệnh Paper L2: ${e.message}`;
              closeBtn.disabled = false;
            }
          });
          tdAct.appendChild(closeBtn);
          row.appendChild(tdAct);
          openEl.appendChild(row);
        });
      }

      histEl.replaceChildren();
      const trades = Array.isArray(l2Data?.recent_trades) ? l2Data.recent_trades : [];
      if (trades.length === 0) {
        const r = document.createElement('tr');
        const td = document.createElement('td');
        td.colSpan = 8;
        td.className = 'muted';
        td.textContent = 'Chưa có lệnh Luồng 2 Paper nào đóng.';
        r.appendChild(td);
        histEl.appendChild(r);
      } else {
        const reasons = { manual: 'Đóng tay', stop_loss: 'Stop Loss', take_profit: 'Take Profit' };
        trades.forEach(tr => {
          const p = tr.position || {};
          const row = document.createElement('tr');
          appendPaperCell(row, p.symbol || '-');
          appendPaperCell(row, String(p.side || '').toUpperCase());
          appendPaperCell(row, p.volume ?? '-');
          appendPaperCell(row, p.entry_price ?? '-');
          appendPaperCell(row, tr.exit_price ?? '-');
          appendPaperCell(row, reasons[tr.reason] || tr.reason || '-');
          const rpnl = Number(tr.realized_pnl);
          const rpnlCell = appendPaperCell(row, Number.isFinite(rpnl) ? `${rpnl >= 0 ? '+' : ''}${rpnl.toFixed(2)}` : '-');
          if (Number.isFinite(rpnl)) {
            rpnlCell.style.color = rpnl >= 0 ? '#7ce7ac' : '#ff7e67';
            rpnlCell.style.fontWeight = '600';
          }
          const dt = tr.closed_at_msc ? new Date(Number(tr.closed_at_msc)).toLocaleString('vi-VN') : '-';
          appendPaperCell(row, dt);
          histEl.appendChild(row);
        });
      }
    }

    const EXP_TRIG_TFS = ['1min', '2min', '3min', '5min', '9min', '15min', '30min', '45min', '1h'];
    const EXP_SETUP_TFS = ['5min', '9min', '15min', '20min', '30min', '45min', '1h', '3h', '4h'];
    const EXP_MACRO_TFS = ['15min', '30min', '45min', '1h', '2h', '3h', '4h', '1d'];

    function _makeExpSelect(id, options, val) {
      const sel = document.createElement('select');
      sel.id = id;
      options.forEach(opt => {
        const o = document.createElement('option');
        o.value = opt;
        o.textContent = opt.replace('min', 'm');
        sel.appendChild(o);
      });
      if (val) sel.value = val;
      sel.addEventListener('change', () => { sel.dataset.dirty = '1'; });
      return sel;
    }

    function _makeExpNumber(id, val, min, max, step) {
      const inp = document.createElement('input');
      inp.type = 'number';
      inp.id = id;
      inp.min = String(min);
      inp.max = String(max);
      inp.step = String(step);
      if (val !== undefined && val !== null) inp.value = String(val);
      inp.addEventListener('input', () => { inp.dataset.dirty = '1'; });
      return inp;
    }

    function _makeExpField(labelTxt, controlEl) {
      const lbl = document.createElement('label');
      lbl.className = 'paper-field';
      lbl.appendChild(document.createTextNode(labelTxt));
      lbl.appendChild(controlEl);
      return lbl;
    }

    function buildExperimentalFlowCard(flow) {
      const fid = flow.flow_id;
      const card = document.createElement('div');
      card.className = 'flow-config-card';
      card.id = `exp-card-${fid}`;
      card.style.borderColor = 'rgba(251,191,36,0.30)';
      card.style.background = 'rgba(251,191,36,0.035)';

      // Header
      const header = document.createElement('div');
      header.className = 'flow-config-header';
      const title = document.createElement('span');
      title.className = 'flow-config-title';
      title.style.color = '#fbbf24';
      title.textContent = `⚡ ${flow.name || fid}`;
      const rightBox = document.createElement('div');
      rightBox.style.cssText = 'display:flex;align-items:center;gap:8px;flex-wrap:wrap;';

      const balBadge = document.createElement('span');
      balBadge.className = 'flow-config-badge';
      balBadge.id = `exp-${fid}-balance`;
      balBadge.style.cssText = 'background:rgba(16,185,129,0.14);color:#6ee7b7;border-color:rgba(16,185,129,0.35);';

      const poiBadge = document.createElement('span');
      poiBadge.className = 'flow-config-badge';
      poiBadge.style.cssText = 'background:rgba(251,191,36,0.14);color:#fde68a;border-color:rgba(251,191,36,0.35);';
      poiBadge.textContent = `${flow.poi_kind} · ${flow.db_path}`;

      const togLbl = document.createElement('label');
      togLbl.className = 'paper-toggle';
      const togInp = document.createElement('input');
      togInp.type = 'checkbox';
      togInp.id = `exp-${fid}-enabled`;
      togInp.checked = Boolean(flow.enabled);
      togInp.addEventListener('change', () => { togInp.dataset.dirty = '1'; });
      const track = document.createElement('span');
      track.className = 'paper-switch-track';
      const thumb = document.createElement('span');
      thumb.className = 'paper-switch-thumb';
      track.appendChild(thumb);
      const togTxt = document.createElement('span');
      togTxt.className = 'paper-toggle-label';
      togTxt.textContent = `Bật ${fid}`;
      togLbl.append(togInp, track, togTxt);

      rightBox.append(balBadge, poiBadge, togLbl);
      header.append(title, rightBox);
      card.appendChild(header);

      // 3 Groups
      const groups = document.createElement('div');
      groups.className = 'flow-config-groups';

      const g1 = document.createElement('div');
      g1.className = 'flow-config-group';
      g1.innerHTML = `<div class="flow-config-group-title">1. Khung thời gian (${fid})</div>`;
      const f1 = document.createElement('div');
      f1.className = 'flow-config-fields';
      f1.append(
        _makeExpField('Symbol', _makeExpSelect(`exp-${fid}-symbol`, ['XAUUSDc', 'BTCUSDc', 'GBPUSDc', 'EURUSDc', 'USDJPYc'], flow.symbol)),
        _makeExpField('Trigger TF', _makeExpSelect(`exp-${fid}-trigger_tf`, EXP_TRIG_TFS, flow.trigger_tf)),
        _makeExpField('Setup TF', _makeExpSelect(`exp-${fid}-setup_tf`, EXP_SETUP_TFS, flow.setup_tf)),
        _makeExpField('Macro TF', _makeExpSelect(`exp-${fid}-macro_tf`, EXP_MACRO_TFS, flow.macro_tf)),
      );
      g1.appendChild(f1);

      const g2 = document.createElement('div');
      g2.className = 'flow-config-group';
      g2.innerHTML = `<div class="flow-config-group-title">2. Tín hiệu &amp; Bộ lọc (${fid})</div>`;
      const f2 = document.createElement('div');
      f2.className = 'flow-config-fields';
      f2.append(
        _makeExpField('Displacement (ATR)', _makeExpNumber(`exp-${fid}-displacement_mult`, flow.displacement_mult, 0.1, 3.0, 0.05)),
        _makeExpField('Swing Left', _makeExpNumber(`exp-${fid}-swing_left`, flow.swing_left, 1, 10, 1)),
        _makeExpField('Max Chase (ATR)', _makeExpNumber(`exp-${fid}-max_chase_atr`, flow.max_chase_atr, 0.5, 10.0, 0.1)),
        _makeExpField('Max MSS Body', _makeExpNumber(`exp-${fid}-max_mss_body_atr`, flow.max_mss_body_atr, 0.5, 5.0, 0.05)),
      );
      g2.appendChild(f2);

      const g3 = document.createElement('div');
      g3.className = 'flow-config-group';
      g3.innerHTML = `<div class="flow-config-group-title">3. Quản trị Lệnh &amp; TTL (${fid})</div>`;
      const f3 = document.createElement('div');
      f3.className = 'flow-config-fields';
      f3.append(
        _makeExpField('SL Buffer (ATR)', _makeExpNumber(`exp-${fid}-buffer_atr_mult`, flow.buffer_atr_mult, 0.1, 3.0, 0.05)),
        _makeExpField('Primary R:R', _makeExpNumber(`exp-${fid}-primary_rr`, flow.primary_rr, 0.5, 5.0, 0.1)),
        _makeExpField('Zone TTL (bars)', _makeExpNumber(`exp-${fid}-zone_ttl_bars`, flow.zone_ttl_bars, 4, 200, 1)),
        _makeExpField('Retest Win (bars)', _makeExpNumber(`exp-${fid}-retest_window_bars`, flow.retest_window_bars, 2, 60, 1)),
      );
      g3.appendChild(f3);

      groups.append(g1, g2, g3);
      card.appendChild(groups);

      // Footer
      const footer = document.createElement('div');
      footer.className = 'flow-config-footer';
      const saveBtn = document.createElement('button');
      saveBtn.type = 'button';
      saveBtn.className = 'paper-button primary';
      saveBtn.id = `exp-${fid}-save`;
      saveBtn.textContent = `Áp dụng ${fid}`;

      const statusSpan = document.createElement('span');
      statusSpan.className = 'muted';
      statusSpan.id = `exp-${fid}-live_status`;
      statusSpan.style.fontSize = '12px';

      const msgSpan = document.createElement('span');
      msgSpan.className = 'paper-success';
      msgSpan.id = `exp-${fid}-msg`;
      msgSpan.style.margin = '0';

      saveBtn.addEventListener('click', async () => {
        const errEl = document.getElementById('expError');
        if (errEl) errEl.textContent = '';
        saveBtn.disabled = true;
        try {
          const payload = {
            enabled: Boolean(document.getElementById(`exp-${fid}-enabled`)?.checked),
            symbol: document.getElementById(`exp-${fid}-symbol`)?.value,
            trigger_tf: document.getElementById(`exp-${fid}-trigger_tf`)?.value,
            setup_tf: document.getElementById(`exp-${fid}-setup_tf`)?.value,
            macro_tf: document.getElementById(`exp-${fid}-macro_tf`)?.value,
            displacement_mult: parseFloat(document.getElementById(`exp-${fid}-displacement_mult`)?.value || '0.5'),
            swing_left: parseInt(document.getElementById(`exp-${fid}-swing_left`)?.value || '2', 10),
            max_chase_atr: parseFloat(document.getElementById(`exp-${fid}-max_chase_atr`)?.value || '3.5'),
            max_mss_body_atr: parseFloat(document.getElementById(`exp-${fid}-max_mss_body_atr`)?.value || '1.65'),
            buffer_atr_mult: parseFloat(document.getElementById(`exp-${fid}-buffer_atr_mult`)?.value || '0.8'),
            primary_rr: parseFloat(document.getElementById(`exp-${fid}-primary_rr`)?.value || '1.8'),
            zone_ttl_bars: parseInt(document.getElementById(`exp-${fid}-zone_ttl_bars`)?.value || '48', 10),
            retest_window_bars: parseInt(document.getElementById(`exp-${fid}-retest_window_bars`)?.value || '12', 10),
          };
          await paperRequest(`/api/paper/experimental-flows/${encodeURIComponent(fid)}/config`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
          });
          card.querySelectorAll('input, select').forEach(el => { delete el.dataset.dirty; });
          await loadExperimentalFlows();
          msgSpan.textContent = `✓ Đã lưu độc lập ${fid}!`;
          setTimeout(() => { if (msgSpan.textContent.startsWith('✓')) msgSpan.textContent = ''; }, 3000);
        } catch (e) {
          if (errEl) errEl.textContent = `Lỗi lưu ${fid}: ${e.message}`;
        } finally {
          saveBtn.disabled = false;
        }
      });

      footer.append(saveBtn, msgSpan, statusSpan);
      card.appendChild(footer);
      return card;
    }

    function syncExperimentalFlowCard(flow) {
      const fid = flow.flow_id;
      const syncCtrl = (field, val) => {
        const el = document.getElementById(`exp-${fid}-${field}`);
        if (!el || el.matches(':focus') || el.dataset.dirty === '1') return;
        if (el.type === 'checkbox') el.checked = Boolean(val);
        else if (val !== undefined && val !== null) el.value = String(val);
      };
      ['enabled', 'symbol', 'trigger_tf', 'setup_tf', 'macro_tf', 'displacement_mult', 'swing_left',
       'max_chase_atr', 'max_mss_body_atr', 'buffer_atr_mult', 'primary_rr', 'zone_ttl_bars', 'retest_window_bars']
        .forEach(k => syncCtrl(k, flow[k]));
      const balEl = document.getElementById(`exp-${fid}-balance`);
      if (balEl) {
        const pnl = Number(flow.realized_pnl || 0);
        balEl.textContent = `Số dư: ${Number(flow.balance || 0).toFixed(2)} USC • ${flow.wins || 0}W/${flow.losses || 0}L (${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)})`;
      }
      const stEl = document.getElementById(`exp-${fid}-live_status`);
      if (stEl) stEl.textContent = `Bias: ${flow.bias || '-'} | ${flow.status || '-'}`;
    }

    function _renderFlowGroupSection(flows, ids) {
      const cardsWrap = document.getElementById(ids.cards);
      if (cardsWrap) {
        flows.forEach(f => {
          let card = document.getElementById(`exp-card-${f.flow_id}`);
          if (!card) {
            card = buildExperimentalFlowCard(f);
            cardsWrap.appendChild(card);
          } else if (card.parentElement !== cardsWrap) {
            cardsWrap.appendChild(card);
          }
          syncExperimentalFlowCard(f);
        });
      }

      const bodyEl = document.getElementById(ids.body);
      if (bodyEl) {
        bodyEl.replaceChildren();
        if (flows.length === 0) {
          const r = document.createElement('tr');
          const td = document.createElement('td');
          td.colSpan = 8;
          td.className = 'muted';
          td.textContent = `Chưa có luồng ${ids.label} nào được nạp.`;
          r.appendChild(td);
          bodyEl.appendChild(r);
        } else {
          flows.forEach(f => {
            const row = document.createElement('tr');
            appendPaperCell(row, f.name || f.flow_id);
            appendPaperCell(row, f.poi_kind || '-');
            appendPaperCell(row, `${f.trigger_tf} / ${f.setup_tf} / ${f.macro_tf}`);
            appendPaperCell(row, f.bias || '-');
            appendPaperCell(row, f.status || '-');
            appendPaperCell(row, Number.isFinite(Number(f.balance)) ? Number(f.balance).toFixed(2) : '-');
            const pnl = Number(f.realized_pnl || 0);
            const wlCell = appendPaperCell(row, `${f.wins || 0}W / ${f.losses || 0}L (${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)})`);
            wlCell.style.color = pnl >= 0 ? '#7ce7ac' : '#ff7e67';
            const tdAct = document.createElement('td');
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = f.enabled ? 'paper-button primary' : 'paper-button';
            btn.style.padding = '3px 9px';
            btn.style.fontSize = '11px';
            btn.textContent = f.enabled ? 'Đang bật' : 'Đã tắt';
            btn.addEventListener('click', async () => {
              btn.disabled = true;
              try {
                await paperRequest(`/api/paper/experimental-flows/${encodeURIComponent(f.flow_id)}/config`, {
                  method: 'POST',
                  headers: { 'Content-Type': 'application/json' },
                  body: JSON.stringify({ enabled: !f.enabled }),
                });
                await loadExperimentalFlows();
              } finally {
                btn.disabled = false;
              }
            });
            tdAct.appendChild(btn);
            row.appendChild(tdAct);
            bodyEl.appendChild(row);
          });
        }
      }

      const openEl = document.getElementById(ids.open);
      if (openEl) {
        openEl.replaceChildren();
        const openRows = [];
        flows.forEach(f => {
          (f.open_positions || []).forEach(p => openRows.push({ flow_id: f.flow_id, ...p }));
        });
        if (openRows.length === 0) {
          const r = document.createElement('tr');
          const td = document.createElement('td');
          td.colSpan = 9;
          td.className = 'muted';
          td.textContent = `Chưa có vị thế nào đang mở trên ${ids.label}.`;
          r.appendChild(td);
          openEl.appendChild(r);
        } else {
          openRows.forEach(p => {
            const row = document.createElement('tr');
            appendPaperCell(row, p.flow_id);
            appendPaperCell(row, p.symbol);
            appendPaperCell(row, String(p.side || '').toUpperCase());
            appendPaperCell(row, p.volume);
            appendPaperCell(row, p.entry_price);
            appendPaperCell(row, p.stop_loss);
            appendPaperCell(row, p.take_profit);
            const upnl = Number(p.unrealized_pnl);
            const upnlCell = appendPaperCell(row, Number.isFinite(upnl) ? `${upnl >= 0 ? '+' : ''}${upnl.toFixed(2)}` : '-');
            if (Number.isFinite(upnl)) {
              upnlCell.style.color = upnl >= 0 ? '#7ce7ac' : '#ff7e67';
              upnlCell.style.fontWeight = '600';
            }
            const tdAct = document.createElement('td');
            const closeBtn = document.createElement('button');
            closeBtn.type = 'button';
            closeBtn.className = 'paper-button danger';
            closeBtn.textContent = 'Đóng lệnh';
            closeBtn.addEventListener('click', async () => {
              closeBtn.disabled = true;
              try {
                await paperRequest(
                  `/api/paper/experimental-flows/${encodeURIComponent(p.flow_id)}/positions/${encodeURIComponent(p.position_id)}/close`,
                  { method: 'POST' }
                );
                await loadExperimentalFlows();
              } catch (e) {
                const errEl = document.getElementById(ids.error);
                if (errEl) errEl.textContent = `Không đóng được lệnh ${p.flow_id}: ${e.message}`;
                closeBtn.disabled = false;
              }
            });
            tdAct.appendChild(closeBtn);
            row.appendChild(tdAct);
            openEl.appendChild(row);
          });
        }
      }

      const histEl = document.getElementById(ids.history);
      if (histEl) {
        histEl.replaceChildren();
        const histRows = [];
        flows.forEach(f => {
          (f.history || []).forEach(h => histRows.push({ flow_id: f.flow_id, ...h }));
        });
        histRows.sort((a, b) => Number(b.closed_at_msc || 0) - Number(a.closed_at_msc || 0));
        if (histRows.length === 0) {
          const r = document.createElement('tr');
          const td = document.createElement('td');
          td.colSpan = 8;
          td.className = 'muted';
          td.textContent = `Chưa có lệnh đóng nào trên ${ids.label}.`;
          r.appendChild(td);
          histEl.appendChild(r);
        } else {
          histRows.slice(0, 50).forEach(h => {
            const row = document.createElement('tr');
            appendPaperCell(row, h.flow_id);
            appendPaperCell(row, h.symbol || '-');
            appendPaperCell(row, String(h.side || '').toUpperCase());
            appendPaperCell(row, h.entry_price ?? '-');
            appendPaperCell(row, h.exit_price ?? '-');
            appendPaperCell(row, h.reason || '-');
            const rpnl = Number(h.realized_pnl || 0);
            const c = appendPaperCell(row, `${rpnl >= 0 ? '+' : ''}${rpnl.toFixed(2)}`);
            c.style.color = rpnl >= 0 ? '#7ce7ac' : '#ff7e67';
            appendPaperCell(row, h.closed_at_msc ? new Date(Number(h.closed_at_msc)).toLocaleString('vi-VN') : '-');
            histEl.appendChild(row);
          });
        }
      }
    }

    function renderExperimentalScreen(expData) {
      const allFlows = Array.isArray(expData?.flows) ? expData.flows : [];
      const curSym = String(activeSymCode() || 'BTCUSDc').toUpperCase();
      const flows = allFlows.filter(f => String(f?.symbol || '').toUpperCase() === curSym);
      const grpLabel = curSym === 'BTCUSDC' ? 'BTCUSDc (B3–B5)' : (curSym === 'XAUUSDC' ? 'XAUUSDc (L4–L10)' : curSym);

      const titleEl = document.getElementById('expTitle');
      if (titleEl) titleEl.textContent = `⚡ NHÓM ${curSym} — CÁC LUỒNG ĐỘC LẬP (${flows.map(f => f.flow_id).join(', ') || 'Không có'})`;
      const ovTitle = document.getElementById('expOverviewTitle');
      if (ovTitle) ovTitle.textContent = `📡 Bảng Tổng Quan Luồng Độc Lập Của ${grpLabel}`;
      const opTitle = document.getElementById('expOpenTitle');
      if (opTitle) opTitle.textContent = `🟢 Vị thế đang mở (${grpLabel})`;
      const hiTitle = document.getElementById('expHistTitle');
      if (hiTitle) hiTitle.textContent = `📜 Lịch sử lệnh đã đóng (${grpLabel})`;

      const cardsWrap = document.getElementById('experimentalFlowCards');
      if (cardsWrap) {
        const wantedIds = new Set(flows.map(f => `exp-card-${f.flow_id}`));
        Array.from(cardsWrap.children).forEach(ch => {
          if (!wantedIds.has(ch.id)) ch.remove();
        });
      }

      _renderFlowGroupSection(flows, {
        cards: 'experimentalFlowCards',
        body: 'experimentalFlowsBody',
        open: 'expOpenPositionsBody',
        history: 'expClosedHistoryBody',
        error: 'expError',
        label: grpLabel,
      });
    }

    async function loadExperimentalFlows() {
      try {
        const expData = await paperRequest('/api/paper/experimental-flows');
        renderExperimentalScreen(expData);
      } catch (e) {
        const errEl = document.getElementById('expError');
        if (errEl) errEl.textContent = `Lỗi tải các luồng độc lập: ${e.message}`;
      }
    }

    const refreshExpBtn = document.getElementById('refreshExpBtn');
    if (refreshExpBtn) refreshExpBtn.addEventListener('click', () => loadExperimentalFlows());

    async function loadLuong2() {
      try {
        const [l2Res, ...radarRes] = await Promise.allSettled([
          paperRequest('/api/l2-paper/status'),
          ...L2_SYMBOLS.map(s => paperRequest(`/api/paper/auto/status?symbol=${encodeURIComponent(s)}`)),
        ]);
        const l2Data = l2Res.status === 'fulfilled' ? l2Res.value : null;
        const radarList = radarRes.map(r => (r.status === 'fulfilled' ? r.value : null));
        renderLuong2Screen(l2Data, radarList);
      } catch (e) {
        const errEl = document.getElementById('l2Error');
        if (errEl) errEl.textContent = `Lỗi tải Luồng 2 Paper: ${e.message}`;
      }
    }

    const refreshL2Btn = document.getElementById('refreshL2Btn');
    if (refreshL2Btn) {
      refreshL2Btn.addEventListener('click', () => loadLuong2());
    }

    const applyL2ParamsBtn = document.getElementById('applyL2ParamsBtn');
    if (applyL2ParamsBtn) {
      applyL2ParamsBtn.addEventListener('click', async () => {
        const sym = document.getElementById('l2ActiveSymbolLabel')?.textContent?.trim() || paperStatus?.selected_symbol || 'BTCUSDc';
        const l2Enabled = document.getElementById('l2EnabledToggle')?.checked;
        const l2TriggerTf = document.getElementById('l2TriggerTf')?.value;
        const l2SetupTf = document.getElementById('l2SetupTf')?.value;
        const l2MacroTf = document.getElementById('l2MacroTf')?.value;
        const l2Buffer = parseFloat(document.getElementById('l2BufferAtrMult')?.value || '0.8');
        const l2Swing = parseInt(document.getElementById('l2SwingLeft')?.value || '2', 10);
        const maxPen = parseFloat(document.getElementById('l2MaxPenetrationAtr')?.value || '1.0');
        const minPen = parseFloat(document.getElementById('l2MinPenetrationAtr')?.value || '0.025');
        const minWick = parseFloat(document.getElementById('l2MinWickBodyRatio')?.value || '1.2');
        const eqhTol = parseFloat(document.getElementById('l2EqhToleranceAtr')?.value || '0.12');
        const primRr = parseFloat(document.getElementById('l2PrimaryRr')?.value || '1.6');
        const minOppRr = parseFloat(document.getElementById('l2MinOpposingRr')?.value || '1.3');
        const maxOppRr = parseFloat(document.getElementById('l2MaxOpposingRr')?.value || '2.0');
        const minPoolRaw = document.getElementById('l2MinPoolScore')?.value?.trim() || '';
        const counterRaw = document.getElementById('l2AllowCounterSetup')?.value || 'default';
        const payload = {
          symbol: sym,
          l2_enabled: typeof l2Enabled === 'boolean' ? l2Enabled : true,
          l2_trigger_tf: l2TriggerTf,
          l2_setup_tf: l2SetupTf,
          l2_macro_tf: l2MacroTf,
          l2_buffer_atr_mult: Number.isFinite(l2Buffer) && l2Buffer > 0 ? l2Buffer : 0.8,
          l2_swing_left: Number.isInteger(l2Swing) && l2Swing >= 1 ? l2Swing : 2,
          max_penetration_atr: Number.isFinite(maxPen) && maxPen > 0 ? maxPen : 1.0,
          l2_min_penetration_atr: Number.isFinite(minPen) && minPen >= 0 ? minPen : 0.025,
          min_wick_body_ratio: Number.isFinite(minWick) && minWick > 0 ? minWick : 1.2,
          eqh_tolerance_atr: Number.isFinite(eqhTol) && eqhTol > 0 ? eqhTol : 0.12,
          l2_primary_rr: Number.isFinite(primRr) && primRr > 0 ? primRr : 1.6,
          l2_min_opposing_rr: Number.isFinite(minOppRr) && minOppRr > 0 ? minOppRr : 1.3,
          l2_max_opposing_rr: Number.isFinite(maxOppRr) && maxOppRr > 0 ? maxOppRr : 2.0,
        };
        if (minPoolRaw === '') {
          payload.clear_l2_min_pool_score = true;
        } else {
          const parsedPool = parseFloat(minPoolRaw);
          if (Number.isFinite(parsedPool) && parsedPool > 0) {
            payload.l2_min_pool_score = parsedPool;
          }
        }
        if (counterRaw === 'default') {
          payload.clear_l2_allow_counter_setup = true;
        } else {
          payload.l2_allow_counter_setup = counterRaw === 'true';
        }
        const okEl = document.getElementById('l2SaveOk');
        const errEl = document.getElementById('l2Error');
        applyL2ParamsBtn.disabled = true;
        if (errEl) errEl.textContent = '';
        try {
          const st = await paperRequest('/api/paper/auto/l2-config', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
          });
          renderAutoStatus(st);
          await loadLuong2();
          if (okEl) {
            okEl.textContent = `✓ Đã lưu cấu hình ĐỘC LẬP Luồng 2 cho ${sym}!`;
            setTimeout(() => { if (okEl.textContent.startsWith('✓')) okEl.textContent = ''; }, 3500);
          }
        } catch (e) {
          if (errEl) errEl.textContent = `Lỗi lưu Luồng 2: ${e.message}`;
        } finally {
          applyL2ParamsBtn.disabled = false;
        }
      });
    }

    async function initializeDashboard() {
      const statusReady = await loadPaper();
      if (!statusReady) return;
      sharedSymbolReady = true;
      if (activeScreen === 'luong2') {
        await loadLuong2();
      } else if (activeScreen === 'experimental') {
        await loadExperimentalFlows();
      } else if (activeScreen === 'analysis') {
        await loadSnapshot();
      } else if (activeScreen === 'pools') {
        await loadSnapshot();
        await loadPools(poolTf || activeTf || '9min');
      }
    }

    initializeDashboard();
    setInterval(() => {
      if (document.hidden) return;
      if (sharedSymbolReady) {
        loadPaper();
        if (activeScreen === 'luong2') loadLuong2();
        if (activeScreen === 'experimental') loadExperimentalFlows();
      } else initializeDashboard();
    }, 4000);
    setInterval(() => {
      if (!document.hidden && sharedSymbolReady && activeScreen === 'plan') {
        loadPlanManager();
      }
    }, 15000);
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden && sharedSymbolReady) {
        loadPaper();
        if (activeScreen === 'luong2') loadLuong2();
        if (activeScreen === 'experimental') loadExperimentalFlows();
      }
    });

