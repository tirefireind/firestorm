(() => {
  const button = document.querySelector('#reconcile-project');
  const status = document.querySelector('.project-reconcile-status');
  button.addEventListener('click', async () => {
    button.disabled = true;
    status.textContent = 'Reconciling…';
    try {
      const response = await fetch('/api/projects/reconcile', {
        method: 'POST',
        headers: {'content-type': 'application/json'},
        body: JSON.stringify({project: button.dataset.project}),
      });
      const body = await response.json();
      if (!response.ok) throw new Error(body.error || 'could not reconcile');
      const result = body.results.find(row => row.project === button.dataset.project);
      if (!result) throw new Error('project is no longer mounted');
      // Refresh the header and event stream without discarding a draft chat.
      const page = await fetch(location.href, {cache: 'no-store'});
      if (!page.ok) throw new Error('could not refresh the project');
      const updated = new DOMParser().parseFromString(await page.text(), 'text/html');
      const badge = '.project-header .project-badge';
      document.querySelector(badge).replaceWith(updated.querySelector(badge));
      document.querySelector('.project-events').replaceWith(updated.querySelector('.project-events'));
      status.textContent = result.error || result.reason || (result.status === 'unchanged' ? 'Already up to date.' : 'Reconcile complete.');
    } catch (error) {
      status.textContent = `Could not reconcile: ${error.message}`;
    } finally {
      button.disabled = false;
    }
  });
})();
