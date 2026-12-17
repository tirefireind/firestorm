(() => {
  const section = document.querySelector('.dynamic-params');
  if (!section) return;
  const endpoint = section.dataset.endpoint;

  for (const form of section.querySelectorAll('form[data-param]')) {
    const kind = form.dataset.kind;
    const name = form.dataset.param;
    const ref = form.elements.namedItem('ref');
    const thinking = form.elements.namedItem('thinking');
    const input = form.elements.namedItem('value');
    const error = form.querySelector('[role="alert"]');
    const buttons = Array.from(form.querySelectorAll('button'));
    if (ref?.dataset.allowed) {
      const allowed = JSON.parse(ref.dataset.allowed);
      const updateEfforts = () => {
        for (const option of thinking.options) {
          option.disabled = !allowed.some(choice =>
            choice.ref === ref.value && (!('thinking' in choice) || choice.thinking === option.value));
          option.hidden = option.disabled;
        }
        if (thinking.selectedOptions[0]?.disabled) {
          thinking.value = Array.from(thinking.options).find(option => !option.disabled).value;
        }
      };
      ref.addEventListener('change', updateEfforts);
      updateEfforts();
    }
    const send = async (url, options) => {
      error.hidden = true;
      buttons.forEach(button => { button.disabled = true; });
      try {
        const response = await fetch(url, options);
        if (!response.ok) throw new Error((await response.json()).error || 'The override could not be saved.');
        window.location.reload();
      } catch (err) {
        error.textContent = err.message;
        error.hidden = false;
        buttons.forEach(button => { button.disabled = false; });
      }
    };
    form.addEventListener('submit', event => {
      event.preventDefault();
      let value;
      if (kind === 'model') value = {ref: ref.value.trim(), thinking: thinking.value};
      else if (kind === 'bool') value = input.checked;
      else if (kind === 'float' || kind === 'int') {
        value = input.valueAsNumber;
        if (!Number.isFinite(value)) {
          error.textContent = 'Enter a number.';
          error.hidden = false;
          return;
        }
      } else value = input.value;
      send(endpoint, {
        method: 'PATCH', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({values: {[name]: value}}),
      });
    });
    form.querySelector('[data-reset]')?.addEventListener('click', () => {
      send(`${endpoint}/${encodeURIComponent(name)}`, {method: 'DELETE'});
    });
  }
})();
