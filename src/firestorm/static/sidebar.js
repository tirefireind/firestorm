(() => {
  const sidebar = document.querySelector('.sidebar-projects');
  const search = document.querySelector('.sidebar-search');
  const parking = document.querySelector('.sidebar-session-parking');
  const liveSessions = sidebar.querySelector('.sidebar-live');
  const markup = root => Array.from(root.children, node => node.outerHTML).join('');
  let rendered = markup(sidebar);
  let folds = new Map();

  function filter() {
    const needle = search.value.trim().toLowerCase();
    sidebar.classList.toggle('searching', Boolean(needle));
    const ancestorRows = new Set();
    // Walk from leaves up so each matching branch only needs to pass its match up one level.
    for (const row of Array.from(sidebar.querySelectorAll('[data-search]')).reverse()) {
      const matches = Boolean(needle) && (row.dataset.search.includes(needle) || ancestorRows.has(row));
      row.hidden = Boolean(needle) && !matches;
      if (matches) ancestorRows.add(row.parentElement.closest('[data-search]'));
    }
    for (const {button, children, open} of folds.values()) {
      const reveal = ancestorRows.has(button.closest('.sidebar-entry'));
      expand(button, children, open || reveal);
      button.disabled = reveal;
    }
    for (const project of sidebar.querySelectorAll('.sidebar-project')) {
      project.hidden = Boolean(needle) && !project.querySelector(':scope > ul > .sidebar-entry:not([hidden])');
    }
  }

  const foldedKey = row => `firestorm.sidebar.folded.${row.dataset.flowId}`;
  const inactiveKey = project => `firestorm.sidebar.inactive.${project.dataset.project}`;
  function showInactive(button, project, open) {
    project.classList.toggle('show-inactive', open);
    button.textContent = `${open ? 'Hide' : 'Show'} ${button.dataset.count} inactive`;
  }
  function expand(button, children, open) {
    children.hidden = !open;
    button.setAttribute('aria-expanded', String(open));
  }
  function configure() {
    const previous = folds;
    folds = new Map();
    for (const button of sidebar.querySelectorAll('.sidebar-inactive-toggle')) {
      const project = button.closest('.sidebar-project');
      showInactive(button, project, localStorage.getItem(inactiveKey(project)) === '1');
    }
    for (const button of sidebar.querySelectorAll('.sidebar-expander')) {
      const id = button.getAttribute('aria-controls');
      const children = document.getElementById(id);
      const old = previous.get(id);
      const current = children.querySelector('[aria-current=page]')?.href;
      const expanded = !children.hidden;
      const saved = localStorage.getItem(foldedKey(button.closest('.sidebar-entry')));
      // New selection or activity takes priority over an old fold, but ordinary refreshes
      // retain a manual toggle. Search only changes visibility, never this fold state.
      const open = old && old.current === current && old.expanded === expanded ? old.open : expanded || saved === '0';
      folds.set(id, {button, children, current, expanded, open});
    }
    filter();
  }

  sidebar.addEventListener('click', async event => {
    const button = event.target.closest('button');
    if (!button) return;
    if (button.matches('.sidebar-inactive-toggle')) {
      const project = button.closest('.sidebar-project');
      const open = !project.classList.contains('show-inactive');
      showInactive(button, project, open);
      localStorage.setItem(inactiveKey(project), open ? '1' : '0');
    } else if (button.matches('.sidebar-expander')) {
      const fold = folds.get(button.getAttribute('aria-controls'));
      fold.open = !fold.open;
      expand(button, fold.children, fold.open);
      localStorage.setItem(foldedKey(button.closest('.sidebar-entry')), fold.open ? '0' : '1');
    } else if (button.matches('.sidebar-archive')) {
      if (!confirm(button.dataset.confirm)) return;
      const response = await fetch(`/api/jobs/${encodeURIComponent(button.dataset.flowId)}/lifecycle`, {
        method: 'POST', headers: {'content-type': 'application/json'}, body: JSON.stringify({action: 'archive'})
      });
      if (response.ok) location.reload(); // The initiating tab also needs the archived storm's main pane.
      else button.textContent = (await response.json()).error || 'Could not archive';
    }
  });
  search.addEventListener('input', filter);
  configure();

  function update(html) {
    const template = document.createElement('template');
    template.innerHTML = html;
    const next = markup(template.content);
    if (next === rendered) return;
    const focus = document.activeElement;
    if (liveSessions) {
      // Keep the job feed's nodes, listeners, and open Past sessions details. A demotion can
      // remove the current storm row while that main pane (and its feed) is still open.
      const slot = template.content.querySelector('.sidebar-live');
      if (slot) slot.replaceWith(liveSessions);
      else parking.append(liveSessions);
    }
    sidebar.replaceChildren(template.content);
    rendered = next;
    configure();
    if (sidebar.contains(focus)) focus.focus({preventScroll: true});
  }

  // Coalesce overlapping invalidations, but fetch again if a change lands in flight.
  let dirty = false, refreshing = false;
  async function refresh() {
    if (refreshing) return;
    refreshing = true;
    try {
      while (dirty) {
        dirty = false;
        const response = await fetch(sidebar.dataset.refresh);
        if (!response.ok) throw new Error('Could not refresh the sidebar');
        update(await response.text());
      }
    } catch (_) {
      dirty = true;
      setTimeout(refresh, 2000);
    } finally {
      refreshing = false;
    }
  }
  window.addEventListener('firestorm:sidebar', () => {
    dirty = true;
    refresh();
  });
})();
