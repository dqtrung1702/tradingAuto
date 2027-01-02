(function () {
  const canvas = document.getElementById('bgFireworks');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;

  let w = 0;
  let h = 0;
  const dpr = Math.min(2, window.devicePixelRatio || 1);

  const resize = () => {
    w = window.innerWidth || 1280;
    h = window.innerHeight || 720;
    canvas.width = Math.floor(w * dpr);
    canvas.height = Math.floor(h * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  };
  resize();
  window.addEventListener('resize', resize, { passive: true });

  const PALETTES = [
    ['#fef08a', '#f5c542', '#fbbf24'],
    ['#ddd6fe', '#a78bfa', '#c084fc'],
    ['#a5f3fc', '#38bdf8', '#818cf8'],
    ['#a7f3d0', '#34d399', '#fef08a'],
    ['#fecdd3', '#fb7185', '#f472b6'],
  ];

  const rockets = [];
  const sparks = [];

  const spawnRocket = (targetX, targetY) => {
    if (rockets.length > 6 || sparks.length > 420) return;
    const tx = targetX != null ? targetX : w * (0.08 + Math.random() * 0.84);
    const ty = targetY != null ? targetY : h * (0.10 + Math.random() * 0.44);
    const sx = tx + (Math.random() - 0.5) * 90;
    const sy = h + 10;
    const flight = 0.55 + Math.random() * 0.30;
    const vx = (tx - sx) / (flight * 60);
    const vy = (ty - sy) / (flight * 60) - 0.5 * 0.08 * (flight * 60);
    const pal = PALETTES[Math.floor(Math.random() * PALETTES.length)];
    rockets.push({ x: sx, y: sy, vx, vy, ty, pal, trail: [] });
  };

  const explode = (x, y, pal) => {
    const count = 34 + Math.floor(Math.random() * 24);
    const ring = Math.random() < 0.35;
    for (let i = 0; i < count; i++) {
      const angle = (Math.PI * 2 * i) / count + (Math.random() - 0.5) * 0.14;
      const speed = ring
        ? (2.2 + Math.random() * 1.1)
        : (1.0 + Math.random() * 3.4);
      const color = pal[i % pal.length];
      sparks.push({
        x,
        y,
        px: x,
        py: y,
        vx: Math.cos(angle) * speed,
        vy: Math.sin(angle) * speed,
        alpha: 1,
        decay: 0.011 + Math.random() * 0.010,
        size: 1.4 + Math.random() * 1.6,
        color,
        twinkle: Math.random() < 0.45,
      });
    }
    if (ring) {
      for (let j = 0; j < 18; j++) {
        const a2 = (Math.PI * 2 * j) / 18;
        const s2 = 1.2 + Math.random() * 0.5;
        sparks.push({
          x,
          y,
          px: x,
          py: y,
          vx: Math.cos(a2) * s2,
          vy: Math.sin(a2) * s2,
          alpha: 1,
          decay: 0.014 + Math.random() * 0.008,
          size: 1.3,
          color: '#ffffff',
          twinkle: true,
        });
      }
    }
  };

  let nextLaunch = performance.now() + 300;
  for (let i = 0; i < 2; i++) spawnRocket();

  const step = (now) => {
    ctx.clearRect(0, 0, w, h);

    if (!document.hidden && now >= nextLaunch) {
      spawnRocket();
      if (Math.random() < 0.38) spawnRocket();
      nextLaunch = now + 950 + Math.random() * 1200;
    }

    ctx.globalCompositeOperation = 'lighter';

    for (let i = rockets.length - 1; i >= 0; i--) {
      const r = rockets[i];
      r.trail.push({ x: r.x, y: r.y });
      if (r.trail.length > 7) r.trail.shift();

      r.x += r.vx;
      r.y += r.vy;
      r.vy += 0.08;

      for (let t = 0; t < r.trail.length; t++) {
        const pt = r.trail[t];
        const a = (t + 1) / r.trail.length * 0.6;
        ctx.fillStyle = r.pal[0];
        ctx.globalAlpha = a;
        ctx.beginPath();
        ctx.arc(pt.x, pt.y, 1.6, 0, Math.PI * 2);
        ctx.fill();
      }

      ctx.globalAlpha = 0.95;
      ctx.fillStyle = '#ffffff';
      ctx.beginPath();
      ctx.arc(r.x, r.y, 2.2, 0, Math.PI * 2);
      ctx.fill();

      if (r.vy >= 0 || r.y <= r.ty) {
        explode(r.x, r.y, r.pal);
        rockets.splice(i, 1);
      }
    }

    for (let i = sparks.length - 1; i >= 0; i--) {
      const s = sparks[i];
      s.px = s.x;
      s.py = s.y;
      s.vx *= 0.972;
      s.vy = s.vy * 0.972 + 0.048;
      s.x += s.vx;
      s.y += s.vy;
      s.alpha -= s.decay;

      if (s.alpha <= 0.02) {
        sparks.splice(i, 1);
        continue;
      }

      const flicker = s.twinkle && Math.random() < 0.25 ? 0.35 : 1;
      ctx.globalAlpha = Math.max(0, s.alpha * flicker * 0.85);
      ctx.strokeStyle = s.color;
      ctx.lineWidth = s.size;
      ctx.lineCap = 'round';
      ctx.beginPath();
      ctx.moveTo(s.px, s.py);
      ctx.lineTo(s.x, s.y);
      ctx.stroke();

      ctx.fillStyle = '#ffffff';
      ctx.globalAlpha = Math.max(0, s.alpha * flicker * 0.55);
      ctx.beginPath();
      ctx.arc(s.x, s.y, s.size * 0.55, 0, Math.PI * 2);
      ctx.fill();
    }

    ctx.globalAlpha = 1;
    ctx.globalCompositeOperation = 'source-over';
    requestAnimationFrame(step);
  };

  requestAnimationFrame(step);
})();
