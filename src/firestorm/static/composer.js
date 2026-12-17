(() => {
  const form = document.querySelector('#composer');
  if (!form) return;
  const modelPicker = form.elements.model;
  async function refreshModels() {
    try {
      const response = await fetch('/api/models', {cache: 'no-store'});
      if (!response.ok) return;
      const {models} = await response.json(), selected = modelPicker.selectedOptions[0];
      if (!models.length) return;
      const groups = new Map();
      for (const model of models) {
        if (!groups.has(model.provider)) {
          const group = document.createElement('optgroup');
          group.label = model.provider;
          groups.set(model.provider, group);
        }
        const id = `${model.provider}/${model.model}`;
        groups.get(model.provider).append(new Option(id, id));
      }
      modelPicker.replaceChildren(...groups.values());
      modelPicker.value = selected.value;
      if (!modelPicker.value) {
        modelPicker.prepend(selected);
        selected.selected = true;
      }
    } catch {
      // The default remains usable if Pi's catalog cannot be loaded.
    }
  }
  modelPicker.addEventListener('change', () => { modelPicker.title = modelPicker.value; });
  void refreshModels();

  const submit = form.querySelector('button[type=submit]');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    if (submit.disabled) return;
    const status = form.querySelector('.composer-status'), data = new FormData(form);
    const modelId = String(data.get('model')), separator = modelId.indexOf('/');
    const chatModel = {provider: modelId.slice(0, separator), model: modelId.slice(separator + 1), thinking: data.get('thinking')};
    const payload = {
      task: data.get('task'),
      project: data.get('project'),
      mode: data.get('mode'),
      chat_model: chatModel,
      readable: String(data.get('readable') || '').split('\n').map(line => line.trim()).filter(Boolean),
    };
    if (payload.mode === 'prime' && data.get('template')) payload.template = data.get('template');
    submit.disabled = true;
    status.textContent = 'Starting…';
    try {
      const response = await fetch('/api/agents', {method: 'POST', headers: {'content-type': 'application/json'},
        body: JSON.stringify(payload)});
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || 'could not start it');
      location.assign(result.url);
    } catch (error) {
      status.textContent = `Could not start: ${error.message}`;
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
