// One mechanism for every sheet a button opens — the bell's notifications, the gear's page
// controls: one open at a time; its button's aria-expanded follows it; Escape (focus back to the
// button), a tap outside it or a link inside it puts it away; while one is open <html> carries
// .sheet-open (the stylesheet dims the page behind it on a phone), --sheet-top, the edge it hangs
// from (the bottom of the phone top bar or the page header its button lives in, else of the button), and
// --sheet-right, the gap from its button's right edge to the window's, to line a dropdown up with.
//
//   const sheet = FirestormSheet.attach(button, panel);   // panel starts hidden
//   sheet.open(); sheet.close(); sheet.isOpen;
//   window.addEventListener('firestorm:sheet', e => e.detail.open);   // anything else to tidy
(() => {
  if (window.FirestormSheet) return;
  const root = document.documentElement;
  let current = null;

  function hang(entry) {
    // The phone's top bar, or the page header the button sits in, so a sheet hangs below the header's rule rather
    // than over it; a button elsewhere is its own edge.
    const edge = entry.toggle.closest('.sidebar, .pane-head') || entry.toggle;
    root.style.setProperty('--sheet-top', `${Math.round(edge.getBoundingClientRect().bottom)}px`);
    const right = root.clientWidth - entry.toggle.getBoundingClientRect().right;
    root.style.setProperty('--sheet-right', `${Math.max(8, Math.round(right))}px`);
  }
  function close({ refocus = false } = {}) {
    const entry = current;
    if (!entry) return;
    current = null;
    entry.sheet.hidden = true;
    entry.toggle.setAttribute('aria-expanded', 'false');
    root.classList.remove('sheet-open');
    if (refocus) entry.toggle.focus();
    window.dispatchEvent(new CustomEvent('firestorm:sheet', { detail: { open: null, closed: entry.sheet } }));
  }
  function open(entry) {
    if (current === entry) return;
    close();
    current = entry;
    // Announce first: listeners tidy up (the phone menu collapses back into its bar), and only
    // then is the edge measured — measured first, a sheet opened over the full-screen menu would
    // hang from the bottom of the screen.
    window.dispatchEvent(new CustomEvent('firestorm:sheet', { detail: { open: entry.sheet } }));
    hang(entry);
    entry.sheet.hidden = false;
    entry.toggle.setAttribute('aria-expanded', 'true');
    root.classList.add('sheet-open');
  }
  function attach(toggle, sheet) {
    const entry = { toggle, sheet };
    sheet.hidden = true;
    sheet.classList.add('sheet');
    toggle.setAttribute('aria-expanded', 'false');
    toggle.addEventListener('click', () => (current === entry ? close() : open(entry)));
    sheet.addEventListener('click', event => {
      // Following a link leaves; in-page links and back/forward (bfcache) would otherwise return
      // to a sheet still covering the page.
      if (event.target.closest('a[href]')) close();
    });
    return {
      open: () => open(entry),
      close: () => current === entry && close(),
      get isOpen() { return current === entry; },
    };
  }

  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && current) close({ refocus: true });
  });
  document.addEventListener('click', event => {
    if (current && !current.sheet.contains(event.target) && !current.toggle.contains(event.target)) close();
  });
  window.addEventListener('pageshow', () => close());

  window.FirestormSheet = { attach, close: () => close() };
})();
