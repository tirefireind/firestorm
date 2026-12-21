// A new session's message box (templates/composer.html): its files and its model, effort and compaction
// chip work as a running chat's do (composer_files.js, chat_settings.js); sending starts the session.
(() => {
  const form = document.querySelector('#composer');
  if (!form) return;
  const status = document.querySelector('.composer-status');
  const say = text => { status.textContent = text; };
  const files = window.FirestormFiles.attach(form, { say });
  const settings = window.FirestormChatSettings.attach(form);
  const submit = form.querySelector('button[type=submit]');
  const picker = document.querySelector('.role-pick');
  const roleChip = document.querySelector('.role-pick-open');
  const modes = [...(picker?.querySelectorAll('[data-mode]') ?? [])];
  const templateRow = document.querySelector('#template-row');
  const drawnMode = form.elements.mode.value;
  const usesTemplate = mode => modes.find(item => item.dataset.mode === mode)?.dataset.modeKind === 'storm';
  const syncTemplateRow = () => {
    if (templateRow) templateRow.hidden = !usesTemplate(form.elements.mode.value);
  };

  syncTemplateRow();
  roleChip?.addEventListener('click', () => { window.FirestormSheet.close(); picker.showModal(); });
  for (const item of modes) item.addEventListener('click', event => {
    event.preventDefault();
    form.elements.mode.value = item.dataset.mode;
    // A mode other than the one drawn marks unsent work (static/version.js).
    if (item.dataset.mode === drawnMode) delete form.dataset.unsaved; else form.dataset.unsaved = '';
    roleChip.querySelector('span').textContent = item.querySelector('span').textContent;
    for (const other of modes) other.setAttribute('aria-checked', String(other === item));
    syncTemplateRow();
    picker.close();
  });

  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (submit.disabled) return;
    const data = new FormData(form), choice = settings.choice();
    const payload = {
      task: data.get('task'),
      project: data.get('project'),
      mode: data.get('mode'),
      ...(choice.chat_model ? { chat_model: choice.chat_model } : {}),
      ...(choice.compact_at_tokens ? { compact_at_tokens: choice.compact_at_tokens } : {}),
      readable: String(data.get('readable') || '').split('\n').map(line => line.trim()).filter(Boolean),
    };
    const template = data.get('template');
    if (usesTemplate(payload.mode) && template) payload.template = template;
    submit.disabled = true;
    say('Starting…');
    try {
      if (files.count) payload.attachments = await files.encoded();
      const response = await fetch('/api/agents', { method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify(payload) });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || 'could not start it');
      location.assign(result.url);
    } catch (error) {
      say(`Could not start: ${error.message}`);
      submit.disabled = false;
    }
  });
  form.elements.task.addEventListener('keydown', event => {
    if (!event.defaultPrevented && !event.isComposing && event.key === 'Enter' && (event.metaKey || event.ctrlKey)) {
      event.preventDefault();
      form.requestSubmit();
    }
  });
})();
