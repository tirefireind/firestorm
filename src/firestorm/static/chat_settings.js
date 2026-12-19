// The model, effort and compaction chip in a message box (templates/chat_settings.html). Its sheet
// opens through sheets.js like every other; the model list is Pi's catalog. In a new session's box the
// choices are form fields the composer sends; in a running chat, `apply` sends each change at once and
// the chip shows what the session then reports.
//
//   const settings = FirestormChatSettings.attach(form, {apply: async change => ({chat_model, compact_at_tokens})});
//   settings.choice();   // {chat_model: {provider, model, thinking}, compact_at_tokens}
//   settings.show(chat_model, compact_at_tokens);
(() => {
  if (window.FirestormChatSettings) return;
  const effortWord = effort => (effort === 'xhigh' ? 'x-high' : effort);
  const effortName = effort => (effort === 'xhigh' ? 'extra high' : effort);

  function attach(root, { apply = null } = {}) {
    const button = root.querySelector('.chat-settings-open'), panel = root.querySelector('.chat-settings');
    const label = button.querySelector('.chat-model'), note = panel.querySelector('.chat-settings-note');
    const model = panel.querySelector('[name=model]'), thinking = panel.querySelector('[name=thinking]');
    const compact = panel.querySelector('[name=compact_at_tokens]');
    const sheet = window.FirestormSheet.attach(button, panel);
    panel.classList.add('chat-settings-sheet');
    let shown = null;

    function split(value) {
      const at = value.indexOf('/');
      return at < 0 ? null : { provider: value.slice(0, at), model: value.slice(at + 1) };
    }
    function choice() {
      const picked = split(model.value);
      return {
        chat_model: picked && { ...picked, thinking: thinking.value },
        compact_at_tokens: compact.value ? Number(compact.value) : null,
      };
    }
    function pick(select, value) {
      if (value == null) return;
      const text = String(value);
      if (![...select.options].some(option => option.value === text)) {
        select.add(new Option(select === compact ? `${Number(value).toLocaleString()} tokens` : text, text), select === compact ? 1 : 0);
      }
      select.value = text;
    }
    function show(chatModel, tokens) {
      if (chatModel?.provider && chatModel?.model) {
        pick(model, `${chatModel.provider}/${chatModel.model}`);
        if (chatModel.thinking) pick(thinking, chatModel.thinking);
      }
      if (tokens !== undefined) compact.value = tokens ? String(tokens) : '';
      if (tokens && compact.value !== String(tokens)) pick(compact, tokens);
      const now = choice(), m = now.chat_model;
      const text = m ? `${m.model}${m.thinking ? ` · ${effortWord(m.thinking)}` : ''}` : thinking.value ? `Model · ${effortWord(thinking.value)}` : 'Model';
      if (label.textContent !== text) label.textContent = text;
      button.title = [m && `${m.provider}/${m.model}${m.thinking ? ` · ${effortName(m.thinking)} effort` : ''}`,
        now.compact_at_tokens ? `compacts past ${Math.round(now.compact_at_tokens / 1000)}K tokens` : 'Pi decides when to compact']
        .filter(Boolean).join(' · ');
      shown = { model: model.value, thinking: thinking.value, compact: compact.value };
    }

    async function refreshModels() {
      try {
        const response = await fetch('/api/models', { cache: 'no-store' });
        if (!response.ok) return;
        const { models, recent = [] } = await response.json();
        if (!models.length) return;
        // The models lately chosen come first, newest first, then a divider and everything else by provider.
        const key = entry => `${entry.provider}/${entry.model}`;
        const recentKeys = new Set(recent.map(key));
        const lead = [];
        if (recent.length) {
          const group = document.createElement('optgroup');
          group.label = 'Recently used';
          for (const entry of recent) group.append(new Option(key(entry), key(entry)));
          lead.push(group, document.createElement('hr'));
        }
        const current = model.value, groups = new Map();
        for (const entry of models) {
          if (recentKeys.has(key(entry))) continue;
          if (!groups.has(entry.provider)) {
            const group = document.createElement('optgroup');
            group.label = entry.provider;
            groups.set(entry.provider, group);
          }
          groups.get(entry.provider).append(new Option(entry.model, `${entry.provider}/${entry.model}`));
        }
        // A model the session has not reported stays "not reported", rather than the catalog's first.
        model.replaceChildren(...[...model.options].filter(option => !option.value), ...lead, ...groups.values());
        if (current) pick(model, current);
      } catch {
        // What the page started with stays usable if Pi's catalog cannot be loaded.
      }
    }

    async function changed(event) {
      if (!apply) return show();
      const change = event.target === model ? { model: split(model.value) }
        : event.target === thinking ? { thinking: thinking.value }
        : { compact_at_tokens: compact.value ? Number(compact.value) : null };
      const before = shown;
      for (const select of [model, thinking, compact]) select.disabled = true;
      note.textContent = 'Changing…';
      try {
        const result = await apply(change);
        show(result.chat_model, result.compact_at_tokens);
        note.textContent = result.warning || 'Changed. The agent works this way from its next step.';
      } catch (error) {
        model.value = before.model; thinking.value = before.thinking; compact.value = before.compact;
        note.textContent = `Not changed: ${error.message}`;
      } finally {
        for (const select of [model, thinking, compact]) select.disabled = false;
      }
    }
    for (const select of [model, thinking, compact]) select.addEventListener('change', changed);
    // Each opening reloads the list, so a model chosen since the page loaded (here, by /model, or in another chat)
    // leads it; not while a change is still being sent.
    window.addEventListener('firestorm:sheet', event => {
      if (event.detail?.open === panel && !model.disabled) void refreshModels();
    });
    void refreshModels();
    show();
    return { choice, show, close: () => sheet.close() };
  }
  window.FirestormChatSettings = { attach };
})();
