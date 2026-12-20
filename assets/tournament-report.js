(() => {
  const report = document.querySelector('.tournament-report');
  if (!report) return;

  report.addEventListener('click', event => {
    const link = event.target.closest('a[data-report-telegram]');
    const telegram = window.Telegram?.WebApp;
    if (link && telegram?.initData && telegram.openTelegramLink) {
      event.preventDefault();
      telegram.openTelegramLink(link.href);
    }
  });

  const photos = Array.from(report.querySelectorAll('a.report-photo'));
  if (!photos.length || typeof HTMLDialogElement === 'undefined' || !HTMLDialogElement.prototype.showModal) return;

  const viewer = document.createElement('dialog');
  viewer.className = 'report-viewer';
  viewer.setAttribute('aria-label','Просмотр фотографий турнира');
  viewer.innerHTML = `
    <div class="report-viewer-stage">
      <img alt="Фотография турнира" draggable="false">
    </div>
    <button class="report-viewer-close" type="button" data-action="close" aria-label="Закрыть" autofocus>×</button>
    <div class="report-viewer-controls">
      <button type="button" data-action="previous" aria-label="Предыдущая фотография">‹</button>
      <span class="report-viewer-count" aria-live="polite"></span>
      <button type="button" data-action="next" aria-label="Следующая фотография">›</button>
    </div>`;
  document.body.appendChild(viewer);

  const stage = viewer.querySelector('.report-viewer-stage');
  const image = viewer.querySelector('img');
  const count = viewer.querySelector('.report-viewer-count');
  const previous = viewer.querySelector('[data-action="previous"]');
  const next = viewer.querySelector('[data-action="next"]');
  viewer.querySelector('.report-viewer-controls').hidden = photos.length === 1;
  let index = 0;
  let scale = 1;
  let x = 0;
  let y = 0;
  let lastTap = null;
  const pointers = new Map();
  let gesture = null;

  function renderZoom() {
    const width = stage.clientWidth;
    const height = stage.clientHeight;
    const fit = image.naturalWidth && image.naturalHeight
      ? Math.min(width / image.naturalWidth, height / image.naturalHeight)
      : 0;
    const maxX = Math.max(0, (image.naturalWidth * fit * scale - width) / 2);
    const maxY = Math.max(0, (image.naturalHeight * fit * scale - height) / 2);
    x = Math.max(-maxX, Math.min(maxX, x));
    y = Math.max(-maxY, Math.min(maxY, y));
    image.style.transform = `translate3d(${x}px,${y}px,0) scale(${scale})`;
    stage.classList.toggle('is-zoomed', scale > 1);
  }

  function zoomAt(value, from, to = from) {
    const nextScale = Math.max(1, Math.min(5, value));
    const ratio = nextScale / scale;
    const centerX = stage.clientWidth / 2;
    const centerY = stage.clientHeight / 2;
    x = to.x - centerX - (from.x - centerX - x) * ratio;
    y = to.y - centerY - (from.y - centerY - y) * ratio;
    scale = nextScale;
    renderZoom();
  }

  function resetZoom() {
    scale = 1;
    x = 0;
    y = 0;
    lastTap = null;
    renderZoom();
  }

  function showPhoto(position) {
    if (position < 0 || position >= photos.length) return;
    index = position;
    image.src = photos[index].href;
    image.alt = photos[index].querySelector('img').alt;
    resetZoom();
    count.textContent = `${index + 1} / ${photos.length}`;
    previous.disabled = index === 0;
    next.disabled = index === photos.length - 1;
  }

  function bindPhoto(photo, position) {
    photo.addEventListener('click', event => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      showPhoto(position);
      viewer.showModal();
      document.documentElement.classList.add('report-viewer-open');
    });
  }

  photos.forEach(bindPhoto);
  report.querySelectorAll('.report-preview-photo').forEach(preview => {
    const position = photos.findIndex(photo => photo.href === preview.href);
    if (position !== -1) bindPhoto(preview, position);
  });
  viewer.querySelector('[data-action="close"]').addEventListener('click', () => viewer.close());
  previous.addEventListener('click', () => showPhoto(index - 1));
  next.addEventListener('click', () => showPhoto(index + 1));
  viewer.addEventListener('close', () => {
    document.documentElement.classList.remove('report-viewer-open');
    pointers.clear();
    gesture = null;
    resetZoom();
  });
  viewer.addEventListener('keydown', event => {
    if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
      event.preventDefault();
      showPhoto(index + (event.key === 'ArrowLeft' ? -1 : 1));
    }
    if (event.key === '+' || event.key === '=' || event.key === '-') {
      event.preventDefault();
      zoomAt(scale * (event.key === '-' ? 1/1.5 : 1.5), {x:stage.clientWidth/2, y:stage.clientHeight/2});
    }
    if (event.key === '0') resetZoom();
  });

  image.addEventListener('load', renderZoom);
  window.addEventListener('resize', renderZoom);
  stage.addEventListener('wheel', event => {
    event.preventDefault();
    zoomAt(scale * Math.exp(-event.deltaY * .002), {x:event.clientX, y:event.clientY});
  }, {passive:false});

  function point(event) {
    return {x:event.clientX, y:event.clientY};
  }
  function distance(a, b) {
    return Math.hypot(a.x - b.x, a.y - b.y);
  }
  function midpoint(a, b) {
    return {x:(a.x + b.x)/2, y:(a.y + b.y)/2};
  }

  stage.addEventListener('pointerdown', event => {
    if (event.button !== 0) return;
    const current = point(event);
    if (!pointers.size) gesture = {start:current, moved:false, multiple:false};
    else {
      gesture.multiple = true;
      lastTap = null;
    }
    pointers.set(event.pointerId, current);
    stage.setPointerCapture(event.pointerId);
  });

  stage.addEventListener('pointermove', event => {
    if (!pointers.has(event.pointerId)) return;
    const before = Array.from(pointers.values());
    const previousPoint = pointers.get(event.pointerId);
    const current = point(event);
    pointers.set(event.pointerId, current);
    if (distance(gesture.start, current) > 8) gesture.moved = true;
    if (before.length === 2) {
      const after = Array.from(pointers.values());
      const previousDistance = distance(...before);
      if (previousDistance > 0) zoomAt(scale * distance(...after) / previousDistance, midpoint(...before), midpoint(...after));
    } else if (before.length === 1 && scale > 1) {
      x += current.x - previousPoint.x;
      y += current.y - previousPoint.y;
      renderZoom();
    }
  });

  function finishPointer(event) {
    if (!pointers.delete(event.pointerId) || !gesture) return;
    if (event.type !== 'pointerup') gesture.multiple = true;
    if (pointers.size) return;
    const current = point(event);
    const dx = current.x - gesture.start.x;
    const dy = current.y - gesture.start.y;
    if (!gesture.multiple && gesture.moved && scale === 1 && Math.abs(dx) > 40 && Math.abs(dx) > Math.abs(dy)) {
      showPhoto(index + (dx < 0 ? 1 : -1));
    } else if (!gesture.multiple && !gesture.moved && distance(current, gesture.start) <= 8) {
      const now = performance.now();
      if (lastTap && now - lastTap.time < 350 && distance(lastTap, current) < 30) {
        zoomAt(scale > 1 ? 1 : 2.5, current);
        lastTap = null;
      } else lastTap = {...current, time:now};
    } else lastTap = null;
    gesture = null;
  }

  stage.addEventListener('pointerup', finishPointer);
  stage.addEventListener('pointercancel', finishPointer);
  stage.addEventListener('lostpointercapture', finishPointer);
})();
