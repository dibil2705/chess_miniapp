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
    <div class="report-viewer-head">
      <span class="report-viewer-title">Фотоотчёт</span>
      <button type="button" data-action="close" aria-label="Закрыть">×</button>
    </div>
    <img alt="Фотография турнира">
    <div class="report-viewer-controls">
      <button type="button" data-action="previous" aria-label="Предыдущая фотография">‹</button>
      <span class="report-viewer-count" aria-live="polite"></span>
      <button type="button" data-action="next" aria-label="Следующая фотография">›</button>
    </div>`;
  document.body.appendChild(viewer);

  const image = viewer.querySelector('img');
  const count = viewer.querySelector('.report-viewer-count');
  const previous = viewer.querySelector('[data-action="previous"]');
  const next = viewer.querySelector('[data-action="next"]');
  let index = 0;

  function showPhoto(position) {
    if (position < 0 || position >= photos.length) return;
    index = position;
    image.src = photos[index].href;
    image.alt = photos[index].querySelector('img').alt;
    count.textContent = `${index + 1} / ${photos.length}`;
    previous.disabled = index === 0;
    next.disabled = index === photos.length - 1;
  }

  photos.forEach((photo, position) => {
    photo.addEventListener('click', event => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      showPhoto(position);
      viewer.showModal();
    });
  });
  viewer.querySelector('[data-action="close"]').addEventListener('click', () => viewer.close());
  previous.addEventListener('click', () => showPhoto(index - 1));
  next.addEventListener('click', () => showPhoto(index + 1));
  viewer.addEventListener('keydown', event => {
    if (event.key === 'ArrowLeft') showPhoto(index - 1);
    if (event.key === 'ArrowRight') showPhoto(index + 1);
  });
  viewer.addEventListener('click', event => {
    if (event.target !== viewer) return;
    const bounds = viewer.getBoundingClientRect();
    if (event.clientX < bounds.left || event.clientX > bounds.right || event.clientY < bounds.top || event.clientY > bounds.bottom) viewer.close();
  });
  let touchStart = null;
  image.addEventListener('touchstart', event => {
    touchStart = event.touches.length === 1 ? event.touches[0] : null;
  }, {passive:true});
  image.addEventListener('touchend', event => {
    if (touchStart && event.changedTouches.length === 1) {
      const dx = event.changedTouches[0].clientX - touchStart.clientX;
      const dy = event.changedTouches[0].clientY - touchStart.clientY;
      if (Math.abs(dx) > 40 && Math.abs(dx) > Math.abs(dy)) showPhoto(index + (dx < 0 ? 1 : -1));
    }
    touchStart = null;
  }, {passive:true});
})();
