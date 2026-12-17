(() => {
  const strip = document.querySelector('.session-labels');
  if (!strip) return;
  const subject = strip.querySelector('[data-label-subject]');
  const note = strip.querySelector('[data-label-note]');
  const existing = strip.querySelector('[data-existing-labels]');
  const status = strip.querySelector('[data-label-status]');

  async function api(path, options) {
    const response = await fetch(`/api/labels${path}`, options);
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || `HTTP ${response.status}`);
    return result;
  }

  function scope() {
    return {
      session_id: strip.dataset.sessionId,
      namespace: strip.dataset.namespace,
      subject_kind: subject.selectedOptions[0].dataset.kind,
      subject_ref: subject.value,
    };
  }

  function showLabel(entry) {
    const chip = document.createElement('span');
    chip.textContent = entry.note ? `${entry.label} · ${entry.note} ` : `${entry.label} `;
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.textContent = '×';
    remove.setAttribute('aria-label', `Remove label ${entry.label}`);
    remove.addEventListener('click', () => busy(async () => {
      await api(`/${entry.id}`, {method: 'DELETE'});
      chip.remove();
    }));
    chip.append(remove);
    return chip;
  }

  let working = false;
  async function busy(operation) {
    if (working) return;
    working = true;
    strip.querySelectorAll('button, select, input').forEach(control => { control.disabled = true; });
    status.textContent = '';
    try {
      await operation();
    } catch (error) {
      status.textContent = `Quality labels: ${error.message}`;
    } finally {
      working = false;
      strip.querySelectorAll('button, select, input').forEach(control => { control.disabled = false; });
    }
  }

  function refresh() {
    return busy(async () => {
      existing.replaceChildren();
      const result = await api(`?${new URLSearchParams(scope())}`);
      existing.replaceChildren(...result.labels.map(showLabel));
    });
  }

  strip.addEventListener('toggle', () => { if (strip.open) refresh(); });
  subject.addEventListener('change', refresh);
  strip.querySelectorAll('[data-add-label]').forEach(button => {
    button.addEventListener('click', () => busy(async () => {
      const entry = await api('', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({...scope(), label: button.dataset.addLabel, note: note.value}),
      });
      note.value = '';
      existing.prepend(showLabel(entry));
    }));
  });
})();
