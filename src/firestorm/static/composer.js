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
    if (payload.mode === 'prime' && data.get('template')) payload.template = data.get('template');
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
