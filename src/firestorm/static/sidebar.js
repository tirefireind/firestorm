(() => {
  const sidebar = document.querySelector('.sidebar-projects');
  const search = document.querySelector('.sidebar-search');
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
    sidebar.replaceChildren(template.content);
    rendered = next;
    configure();
    syncStars();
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

  // The gear's Rename… (session_gear.html) puts the gear away and asks for the name in a dialog.
  document.addEventListener('click', event => {
    const dialog = document.querySelector('#rename-dialog');
    if (!dialog) return;
    if (event.target.closest('.rename-open')) {
      window.FirestormSheet?.close();
      dialog.querySelector('.name-status').textContent = '';
      // Start from the name as it stands, not what a cancelled edit left in the field.
      const heading = document.querySelector('.pane-head .masthead-title');
      if (heading) dialog.querySelector('input').value = heading.textContent.trim();
      dialog.showModal();
      dialog.querySelector('input').select();
    } else if (event.target.closest('.rename-cancel') || event.target === dialog) {
      dialog.close();  // Cancel, or a tap on the backdrop around the dialog.
    }
  });

  // Its form: the page's heading, its tab title and the sidebar take the new name, and the dialog closes.
  document.addEventListener('submit', async event => {
    const form = event.target.closest('.name-control');
    if (!form) return;
    event.preventDefault();
    const input = form.elements.rename, button = form.querySelector('[type=submit]'), status = form.querySelector('.name-status');
    button.disabled = true;
    status.textContent = '';
    try {
      const response = await fetch(`/api/jobs/${encodeURIComponent(input.dataset.jobId)}/title`, {
        method: 'POST', headers: {'content-type': 'application/json'}, body: JSON.stringify({title: input.value})
      });
      const body = await response.json();
      if (!response.ok) throw new Error(body.error || 'Could not rename');
      input.value = body.title;
      const heading = document.querySelector('.pane-head .masthead-title');
      if (heading) heading.textContent = body.title;
      document.title = `${body.title} · Firestorm`;
      form.closest('dialog')?.close();
      dirty = true;
      refresh();
    } catch (error) {
      status.textContent = error.message;
    } finally {
      button.disabled = false;
    }
  });

  // The gear's Star follows the Starred section, so a star made or taken away in another tab shows here too.
  const setStar = (button, starred) => {
    button.setAttribute('aria-pressed', String(starred));
    button.textContent = starred ? '★ Starred' : '☆ Star';
  };
  function syncStars() {
    // The starred rows themselves, not the agents, storms and chats under them.
    const starred = new Set([...sidebar.querySelectorAll('.sidebar-starred > ul > .sidebar-entry')].map(row => row.dataset.jobId));
    for (const button of document.querySelectorAll?.('.star-toggle') || []) {
      if (!button.disabled) setStar(button, starred.has(button.dataset.jobId));
    }
  }

  // The gear's Star (session_gear.html) files this storm or chat under Starred, or takes it out.
  document.addEventListener('click', async event => {
    const button = event.target.closest('.star-toggle');
    if (!button || button.disabled) return;
    const starred = button.getAttribute('aria-pressed') !== 'true';
    button.disabled = true;
    try {
      const response = await fetch(`/api/jobs/${encodeURIComponent(button.dataset.jobId)}/star`, {
        method: 'POST', headers: {'content-type': 'application/json'}, body: JSON.stringify({starred})
      });
      if (!response.ok) throw new Error((await response.json()).error || 'Could not star');
      setStar(button, starred);
      dirty = true;
      refresh();
    } catch (error) {
      button.textContent = error.message;
    } finally {
      button.disabled = false;
    }
  });
})();
