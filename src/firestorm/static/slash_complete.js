// Complete commands only at the start of a live session message.
export function slashToken(value, start, end) {
  if (start !== end) return null;
  const match = value.slice(0, start).match(/^\s*\/([a-z0-9_.:-]*)$/i);
  if (!match) return null;
  const tail = value.slice(start).match(/^[a-z0-9_.:-]*/i)[0];
  return {start: start - match[1].length - 1, end: start + tail.length, query: match[1].toLowerCase()};
}

export function filterCommands(catalog, query) {
  const prefix = [], matches = [];
  for (const command of catalog) {
    const name = command.name.slice(1).toLowerCase();
    if (name.startsWith(query) || (command.kind === 'skill' && name.slice(6).startsWith(query))) prefix.push(command);
    else if (name.includes(query) || command.description.toLowerCase().includes(query)) matches.push(command);
  }
  return prefix.concat(matches);
}

export function attachSlashComplete(field, menu) {
  const doc = field.ownerDocument;
  let catalog = [], items = [], index = 0, token = null;
  function dismiss() {
    menu.hidden = true;
    field.removeAttribute('aria-activedescendant');
  }
  function select(next, scroll = false) {
    index = next;
    [...menu.children].forEach((option, i) => option.setAttribute('aria-selected', String(i === index)));
    const active = menu.children[index];
    field.setAttribute('aria-activedescendant', active.id);
    if (scroll) active.scrollIntoView({block: 'nearest'});
  }
  function accept(item) {
    if (!token || !item) return;
    const end = token.end + Number(field.value[token.end] === ' ');
    field.setRangeText(item.insert, token.start, end, 'end');
    field.focus();
    field.dispatchEvent(new Event('input', {bubbles: true}));
  }
  function render() {
    token = slashToken(field.value, field.selectionStart, field.selectionEnd);
    items = token ? filterCommands(catalog, token.query) : [];
    if (!items.length) { dismiss(); return; }
    menu.replaceChildren(...items.map((item, i) => {
      const option = doc.createElement('button');
      option.type = 'button';
      option.tabIndex = -1;
      option.id = `${menu.id}-${i}`;
      option.className = 'slash-option';
      option.setAttribute('role', 'option');
      const name = doc.createElement('strong'), kind = doc.createElement('span'), description = doc.createElement('span');
      name.textContent = item.name;
      kind.textContent = item.kind;
      kind.className = 'slash-kind';
      description.textContent = item.description;
      description.className = 'slash-description';
      option.append(name, kind, description);
      option.addEventListener('mousedown', event => event.preventDefault()); // Keep textarea focus and caret.
      option.addEventListener('click', () => accept(item));
      return option;
    }));
    menu.hidden = false;
    menu.scrollTop = 0;
    select(0);
  }
  field.addEventListener('input', event => { if (!event.isComposing) render(); });
  field.addEventListener('compositionstart', dismiss);
  field.addEventListener('compositionend', render);
  field.addEventListener('click', render);
  field.addEventListener('blur', dismiss);
  field.form.addEventListener('submit', dismiss);
  field.addEventListener('keydown', event => {
    if (event.isComposing || menu.hidden) return;
    const current = slashToken(field.value, field.selectionStart, field.selectionEnd);
    if (!current || current.start !== token.start || current.end !== token.end || current.query !== token.query) {
      dismiss();
      return;
    }
    switch (event.key) {
      case 'ArrowDown': case 'ArrowUp':
        select((index + (event.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length, true);
        break;
      case 'Tab': case 'Enter': accept(items[index]); break;
      case 'Escape': dismiss(); break;
      default: return;
    }
    event.preventDefault();
  }, {capture: true}); // Complete before the composer's Ctrl/⌘+Enter submit shortcut.
  field.addEventListener('keyup', event => {
    if (['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) render();
  });
  return {
    setCatalog(commands) {
      catalog = commands;
      if (doc.activeElement === field) render();
    },
  };
}

// Keep dispatch on the host. In particular, don't rewrite commands, split out a client-only
// route, or fall back to a plain prompt when the host cannot run one.
export async function sendSessionMessage(sessionId, message, attachments, idempotencyKey, request = fetch) {
  const response = await request(`/api/sessions/${encodeURIComponent(sessionId)}/messages`, {
    method: 'POST', headers: {'content-type': 'application/json'},
    body: JSON.stringify({message, idempotency_key: idempotencyKey, attachments}),
  });
  return {ok: response.ok, body: await response.json()};
}

if (typeof document !== 'undefined') {
  for (const field of document.querySelectorAll('textarea[data-slash-url]')) {
    const menu = document.getElementById(field.getAttribute('aria-controls'));
    const completion = attachSlashComplete(field, menu);
    fetch(field.dataset.slashUrl, {cache: 'no-store'})
      .then(response => response.ok ? response.json() : [])
      .then(commands => { if (Array.isArray(commands)) completion.setCatalog(commands); })
      .catch(() => {}); // A failed catalog request must not disable composing or submitting.
  }
}
