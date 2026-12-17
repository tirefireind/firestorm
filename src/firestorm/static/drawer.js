(() => {
  'use strict';
  const drawer = document.querySelector('#drawer');
  const scope = drawer.closest('[data-drawer]');
  const head = drawer.querySelector('.drawer-head');
  const title = drawer.querySelector('#drawer-title');
  const scroll = drawer.querySelector('.drawer-scroll');
  const chatHead = scope.querySelector(':scope > .chat-pane > .chat-head');
  const views = new Map(Array.from(drawer.querySelectorAll('[data-drawer-view]'),
    view => [view.dataset.drawerView, view]));
  let active = null, trigger = null;

  // The drawer's head lies over the conversation controls when they're visible.
  function matchHead() {
    head.style.height = chatHead?.offsetParent
      ? `${chatHead.getBoundingClientRect().bottom - scope.getBoundingClientRect().top}px`
      : '';
  }

  function open(name, origin, label = 'Details') {
    const view = views.get(name);
    if (active && active !== view) close(false);
    const changed = trigger !== origin;
    if (changed) trigger?.setAttribute('aria-expanded', 'false');
    trigger = origin;
    trigger?.setAttribute('aria-expanded', 'true');
    active = view;
    title.textContent = label;
    view.hidden = false;
    scope.dataset.drawer = 'expanded';
    scope.dataset.drawerContent = name;
    matchHead();
    if (changed) scroll.scrollTop = 0;
    title.focus({preventScroll: true});
  }

  function close(restoreFocus = true) {
    if (!active) return;
    scope.dataset.drawer = 'hidden';
    delete scope.dataset.drawerContent;
    trigger?.setAttribute('aria-expanded', 'false');
    const closed = active, previousTrigger = trigger;
    active = trigger = null;
    closed.hidden = true;
    closed.dispatchEvent(new Event('firestorm:drawer-close'));
    if (restoreFocus) previousTrigger?.focus({preventScroll: true});
  }

  addEventListener('resize', () => { if (active) matchHead(); });
  drawer.querySelector('#drawer-close').addEventListener('click', () => close());
  scope.querySelector(':scope > .drawer-cape').addEventListener('click', () => close());
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && !event.defaultPrevented && active) close();
  });
  window.firestormDrawer = {open, close};
})();
