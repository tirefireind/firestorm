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
  // The kit's bell (tfi.css .tfi-bell): the phone top bar shows it in place of the word.
  const bell = document.createElement('span');
  bell.className = 'tfi-bell';
  bell.setAttribute('aria-hidden', 'true');
  toggle.append(bell, label, count);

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
  anchor.append(toggle);
  nav.append(anchor);
  // Beside the gear's sheet, not inside the header: a sheet hangs from the window (sheets.js), wherever its button
  // is moved to (the header on a desktop, the phone's top bar).
  const gearSheet = document.querySelector('.page-sheet');
  if (gearSheet) gearSheet.after(panel); else document.body.append(panel);

  const announcement = document.createElement('p');
  announcement.className = 'visually-hidden';
  announcement.setAttribute('role', 'status');
  document.body.append(announcement);
  let seen = null;
  let currentItems = [];
  const dismissed = new Set();

  // Opening, closing, Escape, outside taps and one-sheet-at-a-time are sheets.js's, shared with
  // every other sheet a button opens (the phone bar's page-controls gear).
  window.FirestormSheet.attach(toggle, panel);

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
        const standalone = item.state !== 'awaiting_owner';
        const source = item.state === 'notification' ? `${item.severity} · Agent session` :
          item.state === 'incident' ? 'Agent session' : 'Question from';
        meta.textContent = item.url.startsWith('/conversations/') ? `${source} ${item.session_id}` :
          `${item.job_id} · ${source.toLowerCase()} ${item.session_id}`;
        detail.append(link, meta);
        if (standalone) {
          const question = document.createElement('p');
          question.textContent = item.question;
          detail.insertBefore(question, meta);
          if (item.action_needed) {
            const needed = document.createElement('p');
            needed.className = 'notification-action';
            const prefix = document.createElement('strong');
            prefix.textContent = 'Action: ';
            needed.append(prefix, document.createTextNode(item.action_needed));
            detail.insertBefore(needed, meta);
          }
        } else {
          const action = document.createElement('a');
          action.href = item.url;
          action.textContent = 'Open chat →';
          actions.append(action);
        }
        const button = document.createElement('button');
        button.type = 'button';
        button.textContent = standalone ? 'Dismiss' : 'X';
        if (!standalone) {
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
    window.dispatchEvent(new CustomEvent('firestorm:notifications', {detail: {items}}));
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

  const sidebar = document.querySelector('.sidebar-projects[data-refresh]');
  window.liveFeed(sidebar ? '/ws/notifications?sidebar=1' : '/ws/notifications', {
    message: packet => {
      if (packet.type === 'notifications') {
        window.FirestormVersion?.heard(packet.version);  // static/version.js: reload a page the console has outgrown.
        render(packet.items);
      }
      else if (packet.type === 'sidebar_changed') window.dispatchEvent(new Event('firestorm:sidebar'));
    },
  });
})();
