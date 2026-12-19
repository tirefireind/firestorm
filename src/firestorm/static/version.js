// A page left open across a deploy: the console's notifications feed reports its version (firestorm/version.py) on
// every connect, and a page made by another version reloads, so it runs the console's current scripts and markup.
// It does not throw away what the director was doing: while the page holds unsent work (a draft, an attached file,
// a setting changed and not saved, a send still on its way, an open dialog) it says the console was updated and
// reloads once that work is gone.
(() => {
  const RELOADED_FOR = 'firestorm.reloadedFor';
  const mine = document.querySelector('meta[name="firestorm-version"]')?.content;
  const CHOICES = 'select, input[type="checkbox"], input[type="radio"]';
  const KEPT = ['hidden', 'search', 'checkbox', 'radio', 'button', 'submit', 'reset'];
  let notice = null, waiting = null, listening = false, reloading = false;
  // A form that only looks things up (the events filter, method="get") holds a view, not work. Only its own
  // attribute says so: a form the page's scripts send has none, and reports "get" as its method all the same.
  const viewOnly = control => control.form?.getAttribute('method')?.toLowerCase() === 'get';

  // Forms whose choices the director changed and has not saved: a setting picked, not yet saved. Counted from their
  // own change events, not from what the page drew, since scripts fill some of them in (a model list). Submitting is
  // not saving: the page's script sends it and may hear it refused (job_params.js keeps the edit and shows why), so
  // the form holds the page until it is saved, and a save reloads the page or redraws the form; until it is reset;
  // or until it leaves the page. A choice that applies at once (a running chat's model) is saved as it is made, and
  // a choice outside a form (the subject being graded) only changes the view: neither is work to keep.
  const chosen = new Set();
  document.addEventListener('change', event => {
    const control = event.target;
    if (event.isTrusted && control.matches?.(CHOICES) && control.form && !viewOnly(control) && !control.closest('[data-applies-at-once]')) {
      chosen.add(control.form);
    }
  }, true);
  document.addEventListener('reset', event => chosen.delete(event.target), true);

  // Work a reload would lose: a field changed from what the page drew (typed text, a chosen file; not a rename's
  // current name), a choice not yet saved, an attachment, a send on its way, an open dialog. A closed dialog's
  // fields hold nothing: closing it saved or dropped what was typed there. A script that keeps a choice where no
  // field can show it changed (a hidden field: its drawn value follows its value) marks its form data-unsaved.
  function unsaved() {
    const typed = [...document.querySelectorAll('textarea, input')].some(field => !field.closest('dialog:not([open])') && !viewOnly(field) && (
      field.type === 'file' ? field.files?.length > 0 : !KEPT.includes(field.type) && field.value !== field.defaultValue));
    for (const form of chosen) if (!form.isConnected) chosen.delete(form);
    return typed || chosen.size > 0 || Boolean(document.querySelector('.attachment-tray > *, #pending-sends > *, dialog[open], [data-unsaved]'));
  }

  // Once: a check that lands while the page is already going (a tap, then the timer) does not ask again.
  function reload() {
    if (reloading) return;
    reloading = true;
    sessionStorage.setItem(RELOADED_FOR, waiting);
    location.reload();
  }

  function announce(text) {
    if (!notice) {
      notice = document.createElement('div');
      notice.className = 'update-notice';
      notice.setAttribute('role', 'status');
      const words = document.createElement('span');
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = 'Reload';
      button.addEventListener('click', reload);
      notice.append(words, button);
      document.body.append(notice);
    }
    notice.children[0].textContent = text;
  }

  // Once the work is sent or cleared, reload: on any edit or send, and every few seconds for what changes unseen.
  function whenClear() {
    if (waiting && !unsaved()) reload();
  }

  window.FirestormVersion = {
    heard(version) {
      if (!mine || !version || version === mine) {
        // Back on this page's version (a rollback, or the first frame of a fresh page): nothing to wait for.
        sessionStorage.removeItem(RELOADED_FOR);
        waiting = null;
        notice?.remove();
        notice = null;
        return;
      }
      waiting = version;
      // Reloaded for this version already, and still made by another: a cached or mixed page. Ask, do not loop.
      if (sessionStorage.getItem(RELOADED_FOR) === version) {
        announce('Firestorm was updated, but this page is still the old one.');
        return;
      }
      if (!unsaved()) {
        reload();
        return;
      }
      announce('Firestorm was updated. This page reloads once your unsent work is sent or cleared.');
      if (listening) return;  // Every frame of the feed reports the version; watch for the work to clear once.
      listening = true;
      for (const event of ['input', 'change', 'submit', 'reset', 'click']) document.addEventListener(event, () => setTimeout(whenClear), true);
      setInterval(whenClear, 2000);
    },
  };
})();
