// Files a session's agent names, and the attachments sent to it, opened in a popover (GET /api/sessions/{id}/files):
//   mentionedPath(text)  -> the path a code span or link names, or null when it is not a file's name
//   linkFiles(root)      marks the file mentions in a rendered reply, so a click opens them
//   open(sessionId, ref, {markdown})  shows {path} or {artifact} as the server returns it: Markdown rendered, code
//                        highlighted (code_highlight.js), an image drawn, a directory listed, anything else to download
(root => {
  // Extensions people and agents name files by; a dotted name without one (firestorm.app, e.g.) is not a file.
  const EXTENSIONS = new Set(('md markdown txt log py pyi js mjs cjs jsx ts tsx json jsonl yaml yml toml ini cfg conf '
    + 'html css scss sql sh bash zsh bzl star bazel rs go java kt c h cc cpp hpp rb lua csv tsv diff patch lock xml '
    + 'svg png jpg jpeg gif webp pdf env').split(' '));
  const NAMES = new Set(['BUILD', 'WORKSPACE', 'MODULE.bazel', 'Stormfile', 'Tillerfile', 'Makefile', 'Dockerfile', 'README']);

  function mentionedPath(text) {
    const path = (text || '').trim();
    if (path.length < 2 || path.length > 300 || !/^[\w.~@+/-]+$/.test(path) || /^-|^\/\/|\/\/|\.\.\.|^\.+$/.test(path)) return null;
    const name = path.split('/').filter(Boolean).pop() || '';
    const extension = /\.([A-Za-z0-9]{1,10})$/.exec(name)?.[1]?.toLowerCase();
    if (NAMES.has(name) || (extension && EXTENSIONS.has(extension) && /[A-Za-z_]/.test(name.slice(0, -extension.length - 1)))) return path;
    // A directory or extensionless file is a path only with its slashes: src/firestorm/, ./scripts, /tmp/out.
    return path.includes('/') && /[A-Za-z]/.test(path) ? path : null;
  }

  // A link to a relative file (docs/testing.md) and a code span naming a path (`tests/tool_view.mjs`) open the viewer.
  function linkFiles(container) {
    for (const code of container.querySelectorAll('code')) {
      if (code.closest('pre')) continue;
      const path = mentionedPath(code.textContent);
      if (!path) continue;
      code.classList.add('file-ref');
      code.dataset.path = path;
      code.setAttribute('role', 'button');
      code.setAttribute('tabindex', '0');
      code.title = `Open ${path}`;
    }
    for (const link of container.querySelectorAll('a[href]')) {
      const href = link.getAttribute('href') || '';
      if (/^[a-z][a-z0-9+.-]*:|^[/#?]/i.test(href)) continue;  // a site, a page of the console, an anchor
      let path;
      try { path = decodeURIComponent(href.split(/[?#]/)[0]); } catch { continue; }
      if (!path) continue;
      link.classList.add('file-ref');
      link.dataset.path = path;
    }
  }

  // A path named by a file, against that file's directory: "../docs/x.md" from "a/b/" is "a/docs/x.md".
  function resolveFrom(directory, path) {
    if (path.startsWith('/') || path.startsWith('~')) return path;
    const absolute = directory.startsWith('/');
    const parts = [];
    for (const part of `${directory}${path}`.split('/')) {
      if (part === '..' && parts.length && parts.at(-1) !== '..') parts.pop();
      else if (part === '..' && absolute) continue;  // nothing is above the root
      else if (part && part !== '.') parts.push(part);
    }
    return absolute ? `/${parts.join('/')}` : parts.join('/') || '.';
  }

  const sizeOf = bytes => bytes < 1024 ? `${bytes} B` : bytes < 1 << 20 ? `${(bytes / 1024).toFixed(1)} KiB` : `${(bytes / (1 << 20)).toFixed(1)} MiB`;

  function dialog() {
    let node = document.querySelector('dialog.file-view');
    if (node) return node;
    node = document.createElement('dialog');
    node.className = 'file-view';
    node.setAttribute('aria-labelledby', 'file-view-path');
    node.innerHTML = '<header><strong id="file-view-path"></strong><span class="file-view-meta"></span>'
      + '<a class="file-view-download" download>Download</a><button type="button" class="file-view-close" aria-label="Close">×</button></header>'
      + '<div class="file-view-body"></div>';
    node.querySelector('.file-view-close').addEventListener('click', () => node.close());
    node.addEventListener('click', event => { if (event.target === node) node.close(); });  // the backdrop
    document.body.append(node);
    return node;
  }

  function codeView(text, language) {
    const pre = document.createElement('pre'), code = document.createElement('code');
    for (const [cls, part] of root.FirestormHighlight && language ? root.FirestormHighlight.tokens(text, language) : [[null, text]]) {
      if (!cls) { code.append(document.createTextNode(part)); continue; }
      const span = document.createElement('span');
      span.className = cls;
      span.textContent = part;
      code.append(span);
    }
    pre.append(code);
    return pre;
  }

  async function open(sessionId, ref, {markdown} = {}) {
    const node = dialog(), body = node.querySelector('.file-view-body'), download = node.querySelector('.file-view-download');
    const label = ref.path || ref.name || 'Attachment';
    node.querySelector('#file-view-path').textContent = label;
    node.querySelector('.file-view-meta').textContent = 'Loading…';
    download.hidden = true;
    body.replaceChildren();
    if (!node.open) node.showModal();
    const query = new URLSearchParams(ref.artifact ? {artifact: ref.artifact} : {path: ref.path});
    let view;
    try {
      const response = await fetch(`/api/sessions/${encodeURIComponent(sessionId)}/files?${query}`);
      view = await response.json();
      if (!response.ok) throw new Error(view.error || 'The file could not be read');
    } catch (error) {
      node.querySelector('.file-view-meta').textContent = '';
      const message = document.createElement('p');
      message.className = 'file-view-error';
      message.textContent = error.message;
      body.append(message);
      return view;
    }
    node.querySelector('#file-view-path').textContent = view.path || view.name;
    node.querySelector('.file-view-meta').textContent = view.kind === 'directory' ? `${view.entries.length} entries` : sizeOf(view.size);
    download.hidden = view.kind === 'directory';
    download.href = view.url;
    download.download = view.name;
    if (view.kind === 'markdown') {
      const rendered = document.createElement('div');
      rendered.className = 'markdown';
      rendered.textContent = view.text;
      body.append(rendered);
      markdown?.(rendered);
      // The files it names open here too, relative to its own directory, as its links mean.
      linkFiles(rendered);
      const directory = (view.path || '').includes('/') ? view.path.replace(/[^/]*$/, '') : '';
      const follow = ref => open(sessionId, {path: resolveFrom(directory, ref.dataset.path)}, {markdown});
      rendered.addEventListener('click', event => {
        const ref = event.target.closest?.('.file-ref');
        if (!ref || event.metaKey || event.ctrlKey || event.shiftKey) return;
        event.preventDefault();
        follow(ref);
      });
      // A path span is a button by role and tab stop: Enter and Space press it, as in the log.
      rendered.addEventListener('keydown', event => {
        const ref = event.target.closest?.('.file-ref[role=button]');
        if (!ref || (event.key !== 'Enter' && event.key !== ' ')) return;
        event.preventDefault();
        follow(ref);
      });
    } else if (view.kind === 'code' || view.kind === 'text') {
      body.append(codeView(view.text, view.language));
    } else if (view.kind === 'image') {
      const image = document.createElement('img');
      image.src = view.url;
      image.alt = view.name;
      body.append(image);
    } else if (view.kind === 'directory') {
      const list = document.createElement('ul');
      for (const entry of view.entries) {
        const item = document.createElement('li'), button = document.createElement('button');
        button.type = 'button';
        button.textContent = entry;
        button.addEventListener('click', () => open(sessionId, {path: `${view.path.replace(/\/$/, '')}/${entry}`}, {markdown}));
        item.append(button);
        list.append(item);
      }
      body.append(list);
    } else {
      const note = document.createElement('p');
      note.textContent = `${view.mime_type || 'Binary'} file: download it to open it.`;
      body.append(note);
    }
    if (view.truncated) {
      const note = document.createElement('p');
      note.className = 'file-view-note';
      note.textContent = view.kind === 'directory' ? 'Only the first entries are listed.' : `Showing the start of ${sizeOf(view.size)}; download it for the rest.`;
      body.append(note);
    }
    return view;
  }

  root.FirestormFileView = {mentionedPath, linkFiles, resolveFrom, open};
})(typeof window !== 'undefined' ? window : globalThis);
