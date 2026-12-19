// Files for a message box: its attach button, dropping and pasting onto it, and a tray of what is
// attached. The chat composer and the new-session composer both use it, with the same limits the
// console's upload check applies (app.py _save_uploads).
//
//   const files = FirestormFiles.attach(form, {say: text => …});  // the form holds the parts below
//   files.count; files.names(); await files.encoded(); files.clear();
//   const sent = files.snapshot(); await files.encoded(sent); files.forget(sent);   // just what one send took
//
// Parts, found inside the form: .attachment-tray, .composer-attach, input[type=file] (whose
// accept lists the image types and text suffixes allowed), and its textarea.
(() => {
  if (window.FirestormFiles) return;
  const MAX_FILES = 4, MAX_TEXT = 512 * 1024, MAX_IMAGE = 8 * 1024 * 1024;
  function attach(form, { say = () => {} } = {}) {
    const tray = form.querySelector('.attachment-tray'), input = form.querySelector('input[type=file]');
    const textarea = form.querySelector('textarea');
    const accepted = input.accept.split(',').map(kind => kind.trim().toLowerCase());
    const images = new Set(accepted.filter(kind => kind.includes('/')));
    const suffixes = new Set(accepted.filter(kind => kind.startsWith('.')));
    const suffix = file => file.name.toLowerCase().match(/\.[^.]+$/)?.[0];
    const previews = [];
    let selected = [];

    function show() {
      for (const url of previews.splice(0)) URL.revokeObjectURL(url);
      tray.replaceChildren();
      tray.hidden = !selected.length;
      selected.forEach(({ file, isText }, index) => {
        const card = document.createElement('div');
        card.className = isText ? 'file-chip' : 'selected-image';
        if (!isText) {
          const img = document.createElement('img');
          img.src = URL.createObjectURL(file);
          img.alt = '';
          previews.push(img.src);
          card.append(img);
        }
        const remove = document.createElement('button');
        remove.type = 'button';
        remove.textContent = '×';
        remove.setAttribute('aria-label', `Remove ${file.name}`);
        remove.onclick = () => {
          selected.splice(index, 1);
          show();
          (tray.children[Math.min(index, selected.length - 1)]?.querySelector('button') || textarea).focus();
        };
        const caption = document.createElement('span');
        caption.textContent = file.name;
        caption.title = file.name;
        card.append(caption, remove);
        tray.append(card);
      });
    }
    function add(files) {
      say('');
      const before = selected.length;
      for (const file of files) {
        const isText = suffixes.has(suffix(file));
        if (!isText && !images.has(file.type)) { say(`${file.name} is not a supported image or text file`); continue; }
        if (selected.length >= MAX_FILES) { say('Up to four files can be attached to one message'); break; }
        if (file.size > (isText ? MAX_TEXT : MAX_IMAGE)) { say(`${file.name} is over the ${isText ? '512 KiB' : '8 MiB'} limit`); continue; }
        selected.push({ file, isText });
      }
      show();
      return selected.length > before;
    }

    form.querySelector('.composer-attach').addEventListener('click', () => input.click());
    input.addEventListener('change', () => { add(input.files); input.value = ''; });
    for (const name of ['dragenter', 'dragover']) form.addEventListener(name, event => {
      if (!event.dataTransfer.types.includes('Files')) return;
      event.preventDefault();
      form.classList.add('dragging');
    });
    form.addEventListener('dragleave', event => { if (!form.contains(event.relatedTarget)) form.classList.remove('dragging'); });
    form.addEventListener('drop', event => {
      form.classList.remove('dragging');
      if (event.dataTransfer.files.length) { event.preventDefault(); add(event.dataTransfer.files); }
    });
    form.addEventListener('paste', event => {
      const files = [...(event.clipboardData?.files || [])];
      if (!files.length) for (const item of event.clipboardData?.items || []) {
        if (item.kind === 'file') { const file = item.getAsFile(); if (file) files.push(file); }
      }
      if (files.length && add(files)) event.preventDefault();
    });

    return {
      get count() { return selected.length; },
      names: () => selected.map(({ file }) => file.name),
      clear() { selected = []; show(); },
      // The files one send takes, and forgetting just those once it lands: files attached meanwhile stay.
      snapshot: () => [...selected],
      forget(sent) { selected = selected.filter(entry => !sent.includes(entry)); show(); },
      // What the console's upload endpoints take: each file's name, type and base64 bytes.
      encoded: (entries = selected) => Promise.all(entries.map(({ file }) => new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve({ name: file.name, mime_type: file.type, data: String(reader.result).split(',')[1] });
        reader.onerror = () => reject(reader.error);
        reader.readAsDataURL(file);
      }))),
    };
  }
  window.FirestormFiles = { attach };
})();
