// What an agent's tool call ran, as a person reads it: the blocks a command row draws above its output.
// Pure functions over the call's name and arguments (session_pane.html turns the blocks into DOM):
//   commandView(name, args) -> [{kind: 'line' | 'path' | 'code' | 'diff' | 'prose' | 'list' | 'field', ...}]
//   highlight(text, lang)   -> [[className | null, text], ...], which together are the text exactly
//   lineDiff(before, after) -> [{op: ' ' | '-' | '+', text}, ...]
// Shaped by real calls: bash heredoc scripts (Python fed to python3, test files written with tee), Pi's JS API
// (codemode: tools.write with whole files in template literals), edits as old and new text, whole-file writes, and
// Firestorm's own tools whose arguments are Markdown briefs.
(root => {
  const KEYWORDS = {
    python: 'and as assert async await break class continue def del elif else except finally for from global if import in is lambda nonlocal not or pass raise return try while with yield None True False self',
    js: 'async await break case catch class const continue default delete do else export extends finally for from function if import in instanceof let new of return static super switch this throw try typeof var void while yield null undefined true false',
    shell: 'case do done elif else esac exit export fi for function if in local readonly return set shift then trap unset until while',
  };
  // Comments, strings, numbers and words, in the order they are tried at each position.
  const TOKENS = {
    python: /(#[^\n]*)|("""[\s\S]*?(?:"""|$)|'''[\s\S]*?(?:'''|$)|[rbfu]{0,2}"(?:\\.|[^"\\\n])*"?|[rbfu]{0,2}'(?:\\.|[^'\\\n])*'?)|(\b\d[\d_]*(?:\.\d+)?\b)|([A-Za-z_]\w*)/g,
    js: /(\/\/[^\n]*|\/\*[\s\S]*?(?:\*\/|$))|(`(?:\\[\s\S]|[^`\\])*`?|"(?:\\.|[^"\\\n])*"?|'(?:\\.|[^'\\\n])*'?)|(\b\d[\d_]*(?:\.\d+)?\b)|([A-Za-z_$][\w$]*)/g,
    shell: /((?:^|(?<=\s))#[^\n]*)|('[^']*'?|"(?:\\.|[^"\\])*"?)|(\$\{[^}\n]*\}?|\$\w+|\$[@#?$!*0-9])|([A-Za-z_][\w-]*)/g,
  };
  const LANGS = {py: 'python', pyi: 'python', js: 'js', mjs: 'js', cjs: 'js', ts: 'js', tsx: 'js', jsx: 'js', json: 'js', sh: 'shell', bash: 'shell', zsh: 'shell'};

  function highlight(text, lang) {
    const pattern = TOKENS[lang];
    if (!pattern || !text) return [[null, text || '']];
    const keywords = new Set(KEYWORDS[lang].split(' '));
    const tokens = [];
    let at = 0;
    const push = (cls, value) => {
      const last = tokens.at(-1);
      if (last && last[0] === cls) last[1] += value; else tokens.push([cls, value]);
    };
    pattern.lastIndex = 0;
    for (let match; (match = pattern.exec(text));) {
      if (match[0] === '') { pattern.lastIndex++; continue; }
      if (match.index > at) push(null, text.slice(at, match.index));
      const [whole, comment, string, number, word] = match;
      push(comment ? 'tok-comment' : string ? 'tok-string' : number ? (lang === 'shell' ? 'tok-var' : 'tok-number')
        : word && keywords.has(word) ? 'tok-keyword' : null, whole);
      at = match.index + whole.length;
    }
    if (at < text.length) push(null, text.slice(at));
    return tokens;
  }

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
  const langOf = path => LANGS[String(path || '').split('.').pop().toLowerCase()] || null;

  // A shell command: its own lines highlighted as shell, and each heredoc's body set apart in its own language.
  function shellBlocks(command) {
    const blocks = [];
    let shell = [];
    const flush = () => { if (shell.length) blocks.push({kind: 'code', lang: 'shell', text: shell.join('\n'), prompt: !blocks.length}); shell = []; };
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
      const named = {PY: 'python', PYTHON: 'python', JS: 'js', NODE: 'js', TS: 'js', SH: 'shell', BASH: 'shell'}[tag.toUpperCase()];
      const lang = named || (/\bpython3?\b|uv run python/.test(line) ? 'python' : /\bnode\b/.test(line) ? 'js' : null);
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
      return [{kind: 'code', lang: 'js', text: code, label: `Pi JS · ${plural(lines(code), 'line')}`}];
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
