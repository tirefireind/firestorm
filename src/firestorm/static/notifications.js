(() => {
  const originalTitle = document.title;
  const masthead = document.querySelector('.masthead');
  if (!masthead) return;
  let nav = masthead.querySelector('.masthead-nav');
  if (!nav) {
    nav = document.createElement('nav');
    nav.className = 'masthead-nav';
    masthead.append(nav);
  }
  document.querySelector('.needs-attention')?.remove();

  const anchor = document.createElement('div');
  anchor.className = 'notification-anchor';
  const toggle = document.createElement('button');
  toggle.type = 'button';
  toggle.className = 'notification-toggle';
  toggle.setAttribute('aria-controls', 'notification-panel');
  toggle.setAttribute('aria-expanded', 'false');
  toggle.setAttribute('aria-label', 'Notifications, 0 pending');
  const label = document.createElement('span');
  label.textContent = 'Notifications';
  const count = document.createElement('span');
  count.className = 'notification-count';
  count.textContent = '0';
  toggle.append(label, count);

  const panel = document.createElement('section');
  panel.id = 'notification-panel';
  panel.className = 'notification-panel';
  panel.setAttribute('role', 'dialog');
  panel.setAttribute('aria-label', 'Notifications');
  panel.hidden = true;
  const heading = document.createElement('h2');
  heading.textContent = 'Needs your attention';
  const list = document.createElement('div');
  list.className = 'notification-list';
  panel.append(heading, list);
  anchor.append(toggle, panel);
  nav.append(anchor);

  const announcement = document.createElement('p');
  announcement.className = 'visually-hidden';
  announcement.setAttribute('role', 'status');
  document.body.append(announcement);
  let seen = null;
  let currentItems = [];
  const dismissed = new Set();

  function setOpen(open) {
    panel.hidden = !open;
    toggle.setAttribute('aria-expanded', String(open));
  }
  toggle.addEventListener('click', () => setOpen(panel.hidden));
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && !panel.hidden) {
      setOpen(false);
      toggle.focus();
    }
  });
  document.addEventListener('click', event => {
    if (!panel.hidden && !anchor.contains(event.target)) setOpen(false);
  });

  function render(items) {
    items = items.filter(item => !dismissed.has(item.id));
    currentItems = items;
    const ids = new Set(items.map(item => item.id));
    const arrivals = seen === null ? [] : items.filter(item => !seen.has(item.id));
    seen = ids;
    count.textContent = String(items.length);
    toggle.dataset.pending = items.length ? 'true' : 'false';
    toggle.setAttribute('aria-label', `Notifications, ${items.length} pending`);
    document.title = items.length ? `${items.length} need you · ${originalTitle}` : originalTitle;
    if (!items.length) {
      const empty = document.createElement('p');
      empty.className = 'muted';
      empty.textContent = 'No pending notifications.';
      list.replaceChildren(empty);
    } else {
      list.replaceChildren(...items.map(item => {
        const row = document.createElement('div');
        row.className = 'attention-row';
        const detail = document.createElement('div');
        const actions = document.createElement('div');
        actions.className = 'attention-actions';
        const link = document.createElement('a');
        link.href = item.url;
        const title = document.createElement('strong');
        title.textContent = item.title;
        link.append(title);
        const meta = document.createElement('small');
        const source = item.state === 'incident' ? 'Agent session' : 'Question from';
        meta.textContent = item.url.startsWith('/conversations/') ? `${source} ${item.session_id}` :
          `${item.job_id} · ${source.toLowerCase()} ${item.session_id}`;
        detail.append(link, meta);
        const incident = item.state === 'incident';
        if (incident) {
          const question = document.createElement('p');
          question.textContent = item.question;
          detail.insertBefore(question, meta);
        } else {
          const action = document.createElement('a');
          action.href = item.url;
          action.textContent = 'Open chat →';
          actions.append(action);
        }
        const button = document.createElement('button');
        button.type = 'button';
        button.textContent = incident ? 'Dismiss' : 'X';
        if (!incident) {
          button.className = 'pane-close';
          button.title = 'Dismiss notification';
          button.setAttribute('aria-label', 'Dismiss notification');
        }
        button.dataset.notificationId = item.id;
        actions.append(button);
        row.append(detail, actions);
        return row;
      }));
    }
    if (arrivals.length) {
      announcement.textContent = arrivals.length === 1
        ? `Needs your attention: ${arrivals[0].title}`
        : `${arrivals.length} new agent notifications need your attention.`;
    }
    syncFlowAttention(items);
    window.dispatchEvent(new CustomEvent('firestorm:notifications', {detail: {items}}));
  }

  // Every flow's badge in the sidebar counts the same items as the bell, so answering or ignoring
  // a question clears it where it was asked without a reload.
  function syncFlowAttention(items) {
    const byFlow = new Map();
    for (const item of items) if (item.job_id) byFlow.set(item.job_id, (byFlow.get(item.job_id) || 0) + 1);
    for (const flow of document.querySelectorAll('.sidebar-entry[data-flow-id]')) {
      const badge = flow.querySelector(':scope > a .flow-attention');
      if (!badge) continue;
      const pending = byFlow.get(flow.dataset.flowId) || 0;
      badge.textContent = pending ? String(pending) : '';
      badge.hidden = !pending;
    }
  }

  panel.addEventListener('click', async event => {
    const button = event.target.closest('button[data-notification-id]');
    if (!button) return;
    const id = button.dataset.notificationId;
    button.disabled = true;
    try {
      const response = await fetch(`/api/notifications/${encodeURIComponent(id)}/read`, {method: 'POST'});
      if (!response.ok) throw new Error('Could not dismiss notification');
      dismissed.add(id);
      if (currentItems.some(item => item.id === id)) {
        const hadFocus = document.activeElement === button;
        render(currentItems);
        if (hadFocus) toggle.focus();
      }
    } catch (error) {
      announcement.textContent = error.message;
      button.disabled = false;
    }
  });

  window.liveFeed('/ws/notifications', {
    message: packet => { if (packet.type === 'notifications') render(packet.items); },
  });
})();
