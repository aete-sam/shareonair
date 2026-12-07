// Shared by every page: the light / dark switch and the menu on small screens.
(() => {
  const root = document.documentElement;

  // Light / dark
  const setTheme = next => {
    root.classList.add('no-tr'); // swap colours instantly, no half-faded buttons
    root.dataset.theme = next;
    requestAnimationFrame(() => requestAnimationFrame(() => root.classList.remove('no-tr')));
    try { localStorage.setItem('theme', next); } catch {}
  };
  document.querySelectorAll('.theme-toggle').forEach(b => b.addEventListener('click', () => setTheme(root.dataset.theme === 'dark' ? 'light' : 'dark')));
  matchMedia('(prefers-color-scheme: dark)').addEventListener('change', e => {
    let saved = null; try { saved = localStorage.getItem('theme'); } catch {}
    if (!saved) root.dataset.theme = e.matches ? 'dark' : 'light';
  });

  // Highlight the page you're on
  const here = location.pathname === '/index.html' ? '/' : location.pathname.replace(/\/+$/, '') || '/';
  document.querySelectorAll('.nav a').forEach(a => {
    if (a.getAttribute('href') === here) a.setAttribute('aria-current', 'page'); else a.removeAttribute('aria-current');
  });

  // Menu button (small screens)
  const bar = document.querySelector('.topbar'), btn = document.getElementById('menuBtn');
  if (!bar || !btn) return;
  const setOpen = open => { bar.classList.toggle('open', open); btn.setAttribute('aria-expanded', String(open)); };
  btn.addEventListener('click', () => setOpen(!bar.classList.contains('open')));
  document.addEventListener('click', e => { if (!bar.contains(e.target)) setOpen(false); });
  document.addEventListener('keydown', e => { if (e.key === 'Escape') setOpen(false); });
})();
