// What an agent's tool call ran, as a person reads it: the blocks a command row draws above its output.
// Pure functions over the call's name and arguments (session_pane.html turns the blocks into DOM):
//   commandView(name, args) -> [{kind: 'line' | 'path' | 'code' | 'diff' | 'prose' | 'list' | 'field', ...}]
//   highlight(text, lang)   -> [[className | null, text], ...], which together are the text exactly (Prism's)
//   lineDiff(before, after) -> [{op: ' ' | '-' | '+', text}, ...]
// Shaped by real calls: bash heredoc scripts (Python fed to python3, test files written with tee), Pi's JS API
// (codemode: tools.write with whole files in template literals), edits as old and new text, whole-file writes, and
// Firestorm's own tools whose arguments are Markdown briefs.
(root => {
  // Languages by Prism's names (code_highlight.js highlights them); Starlark files are highlighted as Python.
  const LANGS = {py: 'python', pyi: 'python', bzl: 'starlark', star: 'starlark', bazel: 'starlark', js: 'javascript', mjs: 'javascript', cjs: 'javascript', jsx: 'javascript', ts: 'typescript', tsx: 'typescript', json: 'json', sh: 'bash', bash: 'bash', zsh: 'bash'};
  const FILES = {BUILD: 'starlark', WORKSPACE: 'starlark', Stormfile: 'starlark', Tillerfile: 'starlark'};

  // Code in [className | null, text] pieces: Prism's, through code_highlight.js, or the text as it is without them.
  const highlight = (text, lang) => root.FirestormHighlight ? root.FirestormHighlight.tokens(text, lang) : [[null, text || '']];

  // A line diff (longest common subsequence). Past a size where that would be slow, the old lines go and the new come.
  function lineDiff(before, after) {
    before = before ?? ''; after = after ?? '';
    // A newline both end with ends their last line; it is not a line of its own.
    if (before.endsWith('\n') && after.endsWith('\n')) { before = before.slice(0, -1); after = after.slice(0, -1); }
    const a = before.split('\n'), b = after.split('\n');
    if (a.length * b.length > 250000) return [...a.map(text => ({op: '-', text})), ...b.map(text => ({op: '+', text}))];
    const lcs = Array.from({length: a.length + 1}, () => new Uint32Array(b.length + 1));
    for (let i = a.length - 1; i >= 0; i--)
      for (let j = b.length - 1; j >= 0; j--)
        lcs[i][j] = a[i] === b[j] ? lcs[i + 1][j + 1] + 1 : Math.max(lcs[i + 1][j], lcs[i][j + 1]);
    const ops = [];
    let i = 0, j = 0;
    while (i < a.length || j < b.length) {
      if (i < a.length && j < b.length && a[i] === b[j]) { ops.push({op: ' ', text: a[i]}); i++; j++; }
      // Where either would do, the removed line comes first, as diffs read.
      else if (i < a.length && (j === b.length || lcs[i + 1][j] >= lcs[i][j + 1])) ops.push({op: '-', text: a[i++]});
      else ops.push({op: '+', text: b[j++]});
    }
    return ops;
  }

  const lines = text => text.split('\n').length;
  const plural = (count, word) => `${count} ${word}${count === 1 ? '' : 's'}`;
  const langOf = path => {
    const name = String(path || '').split('/').pop();
    // Own keys only: a file named like an object's own property ("constructor") is not a language.
    const own = (map, key) => (Object.hasOwn(map, key) ? map[key] : null);
    return own(FILES, name) || (name.includes('.') ? own(LANGS, name.split('.').pop().toLowerCase()) : null);
  };

  // A shell command: its own lines highlighted as shell, and each heredoc's body set apart in its own language.
  function shellBlocks(command) {
    const blocks = [];
    let shell = [];
    const flush = () => { if (shell.length) blocks.push({kind: 'code', lang: 'bash', text: shell.join('\n'), prompt: !blocks.length}); shell = []; };
    const source = command.split('\n');
    for (let index = 0; index < source.length; index++) {
      const line = source[index];
      shell.push(line);
      const opened = /<<(-?)\s*(['"]?)([A-Za-z_]\w*)\2/.exec(line);
      if (!opened) continue;
      const [, strip, , tag] = opened;
      const body = [];
      let end = index + 1;
      while (end < source.length && (strip ? source[end].replace(/^\t+/, '') : source[end]) !== tag) body.push(source[end++]);
      if (!body.length) continue;
      flush();
      const tags = {PY: 'python', PYTHON: 'python', JS: 'javascript', NODE: 'javascript', TS: 'typescript', SH: 'bash', BASH: 'bash', JSON: 'json'};
      const named = Object.hasOwn(tags, tag.toUpperCase()) ? tags[tag.toUpperCase()] : null;
      const lang = named || (/\bpython3?\b|uv run python/.test(line) ? 'python' : /\bnode\b/.test(line) ? 'javascript' : null);
      blocks.push({kind: 'code', lang, text: body.join('\n'), label: `<<${tag}${lang ? ` · ${lang}` : ''} · ${plural(body.length, 'line')}`, nested: true});
      index = end - 1;  // the closing tag is the shell's again
    }
    flush();
    return blocks;
  }

  const shown = value => typeof value === 'string' ? value : JSON.stringify(value);
  // Any other call: its arguments, a long or many-line string as Markdown, a list of strings as a list. The short
  // fields come first (a verdict, a PR number), so a long brief does not bury them.
  function fieldBlocks(args, skip = []) {
    const blocks = Object.entries(args).filter(([key]) => !skip.includes(key)).map(([key, value]) => {
      if (typeof value === 'string' && (value.includes('\n') || value.length > 120)) return {kind: 'prose', label: key, text: value};
      if (Array.isArray(value) && value.length && value.every(item => typeof item === 'string')) return {kind: 'list', label: key, items: value};
      return {kind: 'field', label: key, text: shown(value)};
    });
    return [...blocks.filter(block => block.kind === 'field'), ...blocks.filter(block => block.kind !== 'field')];
  }

  // An edit as the edit tool takes it: exact text (oldText for newText), or a line range by its anchors (start, and an
  // optional inclusive end, as "42:a7") for newText, which an empty newText deletes. Anything else is shown as given.
  const isText = value => typeof value === 'string';
  const validEdit = edit => !!edit && typeof edit === 'object' && isText(edit.newText)
    && (isText(edit.oldText) ? !('start' in edit) : isText(edit.start) && (edit.end === undefined || isText(edit.end)));
  const lineOf = anchor => /^(\d+)/.exec(anchor)?.[1] ?? anchor;
  function editHunk(edit) {
    if (isText(edit.oldText)) return {ops: lineDiff(edit.oldText, edit.newText)};
    // A range has no old text to diff against: say which lines, and show only what replaces them.
    const from = lineOf(edit.start), to = edit.end === undefined ? from : lineOf(edit.end);
    const lines = from === to ? `line ${from}` : `lines ${from}–${to}`;
    if (edit.newText === '') return {label: `deletes ${lines}`, ops: []};
    return {label: `replaces ${lines}`, ops: edit.newText.replace(/\n$/, '').split('\n').map(text => ({op: '+', text}))};
  }

  function commandView(name, args) {
    if (typeof args === 'string') { try { args = JSON.parse(args); } catch { return [{kind: 'line', text: args}]; } }
    if (!args || typeof args !== 'object' || Array.isArray(args)) return args == null ? [] : [{kind: 'line', text: shown(args)}];
    const {command, code, path} = args;
    if (name === 'bash' && typeof command === 'string') {
      const rest = fieldBlocks(args, ['command']);
      if (!command.includes('\n') && command.length <= 160) return [{kind: 'line', text: `$ ${command}`}, ...rest];
      return [...shellBlocks(command), ...rest];
    }
    if (name === 'codemode' && typeof code === 'string')
      return [{kind: 'code', lang: 'javascript', text: code, label: `Pi JS · ${plural(lines(code), 'line')}`}];
    if (name === 'edit' && typeof path === 'string' && Array.isArray(args.edits) && args.edits.length && args.edits.every(validEdit))
      return [{kind: 'path', text: path, note: plural(args.edits.length, 'edit')}, {kind: 'diff', hunks: args.edits.map(editHunk)}];
    if (name === 'write' && typeof path === 'string' && typeof args.content === 'string')
      return [{kind: 'path', text: path, note: `writes ${plural(lines(args.content), 'line')}`},
        {kind: 'code', lang: langOf(path), text: args.content}];
    if (name === 'read' && typeof path === 'string') {
      const from = Number.isInteger(args.offset) ? args.offset : 1;
      const note = Number.isInteger(args.limit) ? `lines ${from}–${from + args.limit - 1}` : Number.isInteger(args.offset) ? `from line ${from}` : '';
      return [{kind: 'path', text: path, note}];
    }
    if (name === 'grep' && typeof args.pattern === 'string') {
      const where = [args.path, args.glob && `(${args.glob})`].filter(Boolean).join(' ');
      return [{kind: 'line', text: `/${args.pattern}/${args.ignoreCase ? 'i' : ''}${where ? ` in ${where}` : ''}`}];
    }
    if (typeof command === 'string' && Object.keys(args).length === 1) return [{kind: 'line', text: `$ ${command}`}];
    return fieldBlocks(args);
  }

  root.FirestormToolView = {commandView, highlight, lineDiff};
})(typeof window !== 'undefined' ? window : globalThis);
