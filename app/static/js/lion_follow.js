(function () {
  const lion = document.querySelector('.tet-lion-bg');
  if (!lion) return;
  const flipEl = lion.querySelector('.lion-flip');

  const vw = () => window.innerWidth || 1280;
  const vh = () => window.innerHeight || 720;

  let curX = vw() * 0.74;
  let curY = vh() * 0.62;
  let targetX = curX;
  let targetY = curY;
  let facingRight = false;
  let hasPointer = false;

  const updateTarget = (clientX, clientY) => {
    hasPointer = true;
    const w = lion.offsetWidth || 220;
    const h = lion.offsetHeight || 220;
    const winW = vw();
    const winH = vh();
    const gapX = Math.max(210, w * 1.05);
    const gapY = Math.max(110, h * 0.55);

    const preferRight = clientX < winW * 0.5;
    const preferDown = clientY < winH * 0.5;

    let tx = preferRight ? clientX + gapX : clientX - w - gapX;
    let ty = preferDown ? clientY + gapY : clientY - h - gapY;

    if (tx > winW - w - 12) tx = clientX - w - gapX;
    if (tx < 12) tx = clientX + gapX;
    if (ty > winH - h - 12) ty = clientY - h - gapY;
    if (ty < 12) ty = clientY + gapY;

    targetX = Math.max(12, Math.min(winW - w - 12, tx));
    targetY = Math.max(12, Math.min(winH - h - 12, ty));
  };

  window.addEventListener('pointermove', (e) => {
    updateTarget(e.clientX, e.clientY);
  }, { passive: true });

  window.addEventListener('resize', () => {
    const w = lion.offsetWidth || 220;
    const h = lion.offsetHeight || 220;
    targetX = Math.max(8, Math.min(vw() - w - 8, targetX));
    targetY = Math.max(8, Math.min(vh() - h - 8, targetY));
  }, { passive: true });

  let lastTs = performance.now();
  const tick = (now) => {
    const dt = Math.min(0.05, Math.max(0.008, (now - lastTs) / 1000));
    lastTs = now;

    if (!hasPointer) {
      const t = now / 1000;
      const w = lion.offsetWidth || 220;
      const h = lion.offsetHeight || 220;
      targetX = Math.max(12, Math.min(vw() - w - 12, vw() * 0.52 + Math.cos(t * 0.45) * (vw() * 0.28)));
      targetY = Math.max(12, Math.min(vh() - h - 12, vh() * 0.42 + Math.sin(t * 0.70) * (vh() * 0.24)));
    }

    const dx = targetX - curX;
    const dy = targetY - curY;
    const dist = Math.hypot(dx, dy);
    const ease = 1 - Math.exp(-5.5 * dt);

    curX += dx * ease;
    curY += dy * ease;

    if (Math.abs(dx) > 6) {
      facingRight = dx > 0;
    }

    const tilt = Math.max(-10, Math.min(10, dx * 0.06));
    lion.style.transform = `translate3d(${curX.toFixed(1)}px, ${curY.toFixed(1)}px, 0) rotate(${tilt.toFixed(1)}deg)`;

    if (flipEl) {
      flipEl.style.transform = facingRight ? 'scaleX(-1)' : 'scaleX(1)';
    }

    if (dist > 26) {
      lion.classList.add('is-running');
    } else {
      lion.classList.remove('is-running');
    }

    requestAnimationFrame(tick);
  };

  requestAnimationFrame(tick);
})();
