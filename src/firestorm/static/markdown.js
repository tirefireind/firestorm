function renderMarkdown(el) {
  if (!window.marked || !window.DOMPurify?.isSupported) return;
  el.innerHTML = window.DOMPurify.sanitize(
    window.marked.parse(el.textContent, {gfm: true, breaks: true}),
    {USE_PROFILES: {html: true}, FORBID_TAGS: ['style'], FORBID_ATTR: ['style']},
  );
  // Fenced code is highlighted (code_highlight.js): Prism escapes what it highlights, so it follows the sanitizer.
  window.FirestormHighlight?.codeBlocks(el);
}

// Server-rendered bodies start as escaped text; live cards call renderMarkdown directly.
document.querySelectorAll('[data-markdown]').forEach(renderMarkdown);
