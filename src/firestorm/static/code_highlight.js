// Code highlighted one way everywhere, by the vendored Prism (vendor/prism.js: JavaScript, TypeScript, Python and
// Starlark, Bash and JSON):
//   codeBlocks(root)   highlights each fenced block (pre > code.language-*) in already sanitized Markdown;
//   tokens(text, lang) splits code into [className | null, text] pieces, which together are the text exactly, for
//                      views that build their own nodes (tool_view.js).
// A language Prism does not know, or a page without Prism, leaves the code as it is.
(root => {
  const NAMES = {shell: 'bash', zsh: 'bash', console: 'bash', node: 'javascript', mjs: 'javascript', cjs: 'javascript', jsx: 'javascript', tsx: 'typescript'};
  // Own keys only: a language named like an object's own property ("constructor") is not a language.
  const own = (map, key) => (map && Object.hasOwn(map, key) ? map[key] : undefined);
  const grammarOf = lang => {
    if (typeof lang !== 'string' || !lang) return [null, null];
    const name = own(NAMES, lang.toLowerCase()) || lang.toLowerCase();
    const grammar = own(root.Prism?.languages, name);
    return grammar && typeof grammar === 'object' ? [name, grammar] : [null, null];
  };

  function tokens(text, lang) {
    const [name, grammar] = grammarOf(lang);
    if (!grammar || !text) return [[null, text || '']];
    const pieces = [];
    const push = (cls, value) => {
      const last = pieces.at(-1);
      if (last && last[0] === cls) last[1] += value; else pieces.push([cls, value]);
    };
    const walk = (stream, cls) => {
      for (const token of stream) {
        if (typeof token === 'string') { push(cls, token); continue; }
        const own = ['token', token.type, ...[].concat(token.alias || [])].join(' ');
        walk(Array.isArray(token.content) ? token.content : [token.content], own);
      }
    };
    walk(root.Prism.tokenize(text, grammar), null);
    return pieces;
  }

  // A block's text, rebuilt from its pieces as text nodes and spans: highlighting changes how it looks, never what it
  // says or what copying it gives (Prism's own HTML would turn non-breaking spaces into plain ones).
  function codeBlocks(container) {
    if (!root.Prism) return;
    for (const code of container.querySelectorAll('pre > code[class*="language-"]')) {
      const [name] = grammarOf(/\blanguage-([\w-]+)/.exec(code.className)?.[1]);
      if (!name) continue;
      const doc = code.ownerDocument, pieces = tokens(code.textContent, name);
      code.replaceChildren(...pieces.map(([cls, text]) => {
        if (!cls) return doc.createTextNode(text);
        const span = doc.createElement('span');
        span.className = cls;
        span.textContent = text;
        return span;
      }));
    }
  }

  root.FirestormHighlight = {tokens, codeBlocks};
})(typeof window !== 'undefined' ? window : globalThis);
