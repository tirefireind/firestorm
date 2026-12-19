// Every width gets the same two buttons for this view: the gear (⚙) and the bell (🔔). The gear holds
// what controls *this* view — a chat's End chat and tool display, a storm's Pause/Stop/Archive,
// anything a template marks data-page-control — and only shows up when the view has some; it opens
// and closes through sheets.js, the same as the bell's notifications.
//
// Phones get one top bar instead of the sidebar: [☰ + Firestorm mark] [this page's title] [⚙] [🔔].
// The menu (☰, and the mark) is navigation only — new, search, projects and their storms and chats,
// the console's pages. A storm's page tabs are navigation, never controls: they stay on the page, a
// strip under the bar on a phone.
// Wider windows keep the sidebar, and the page header reads [title] [storm tabs] [⚙] [🔔].
(() => {
  const toggle = document.querySelector('.sidebar-toggle');
  const sidebar = document.querySelector('.sidebar');
  const gear = document.querySelector('.page-toggle');
  const sheet = document.querySelector('.page-sheet');
  if (!toggle || !sidebar || !gear || !sheet) return;
  const body = document.body;
  const brand = sidebar.querySelector('.sidebar-brand');
  const phone = matchMedia('(max-width: 760px)');

  // The gear's sheet is a sheet like the bell's: sheets.js opens and closes both, one at a time.
  const pageSheet = window.FirestormSheet.attach(gear, sheet);

  // The menu is the full-screen navigation sheet; it and the button-opened sheets exclude each other.
  const menuOpen = () => body.classList.contains('sidebar-open');
  function menu(on) {
    if (on) window.FirestormSheet.close();
    body.classList.toggle('sidebar-open', on);
    toggle.setAttribute('aria-expanded', String(on));
    toggle.setAttribute('aria-label', on ? 'Close menu' : 'Open menu');
  }
  window.addEventListener('firestorm:sheet', event => {
    if (event.detail.open && menuOpen()) menu(false);
  });
  toggle.addEventListener('click', () => menu(!menuOpen()));
  // The mark is part of the menu's target on a phone; on a desktop it is still the way home.
  brand?.addEventListener('click', event => {
    if (!phone.matches) return;
    event.preventDefault();
    menu(!menuOpen());
  });
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && menuOpen()) menu(false);
  });
  // Following a link lands on a new page, but in-page links and back/forward restores (bfcache)
  // would otherwise come back with the menu still covering everything.
  sidebar.addEventListener('click', event => {
    const link = event.target.closest('a[href]');
    if (link && link !== brand) menu(false);
  });
  window.addEventListener('pageshow', () => menu(false));

  // Things moved for the phone layout, each with the spot to put it back.
  const moved = [];
  let titleSync = null;
  function move(node, parent, before = null) {
    moved.push({ node, parent: node.parentNode, next: node.nextSibling });
    parent.insertBefore(node, before);
  }
  function restore() {
    while (moved.length) {
      const { node, parent, next } = moved.pop();
      parent.insertBefore(node, next && next.parentNode === parent ? next : null);
    }
    sidebar.querySelector('.topbar-title')?.remove();
    titleSync?.disconnect();
    titleSync = null;
    pageSheet.close();
    gear.hidden = true;
  }
  function arrange() {
    restore();
    const head = document.querySelector('.pane-head');
    const heading = head?.querySelector(':is(.masthead-title, .pane-title)');
    // A long title is cut to one line; its full text is the bar's (on a phone) or the heading's own
    // tooltip. Chats retitle themselves, so follow its text.
    if (heading) {
      const title = phone.matches ? document.createElement('p') : heading;
      if (phone.matches) {
        title.className = 'topbar-title';
        sidebar.insertBefore(title, brand.nextSibling);
      }
      const sync = () => {
        const text = heading.textContent.trim();
        if (title !== heading) title.textContent = text;
        title.title = text;
      };
      sync();
      titleSync = new MutationObserver(sync);
      titleSync.observe(heading, { childList: true, characterData: true, subtree: true });
    }
    // notifications.js builds the bell inside the header's first nav, which may be about to go in
    // the gear; take it out first: to the bar on a phone, the header's right end on a desktop.
    const bell = document.querySelector('.pane-head .notification-anchor');
    if (bell && phone.matches) move(bell, sidebar, sidebar.querySelector('.sidebar-new'));
    else if (bell && head) move(bell, head);
    // The header's controls, and anything else a page marks for the gear (a storm's Pause/Stop), by how often
    // they are wanted: a group's data-gear-order, lowest first, nearest the gear. The most used sit where the
    // tap that opened the menu was; the rare and the destructive sink to the bottom. Ties keep page order.
    const order = node => Number(node.dataset.gearOrder || (node.dataset.pageControl === 'first' ? 20 : 50));
    const controls = [
      ...[...document.querySelectorAll('.pane-head .masthead-nav')]
        .filter(nav => nav.children.length && !nav.matches('.storm-tabs')),
      ...document.querySelectorAll('.pane [data-page-control]'),
    ].sort((a, b) => order(a) - order(b));
    for (const node of controls) move(node, sheet);
    gear.hidden = !controls.length;
    if (controls.length && head && !phone.matches) move(gear, head, bell?.parentNode === head ? bell : null);
  }
  // notifications.js is deferred and builds the bell after this script runs; DOMContentLoaded
  // waits for it.
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', arrange);
  else arrange();
  phone.addEventListener('change', () => {
    menu(false);
    pageSheet.close();
    arrange();
  });
  menu(false);
})();
