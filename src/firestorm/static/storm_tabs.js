// Add the server-projected coordinator tab when the sessions feed first reports it.
// Like the server-rendered tab, it follows Overview and links by agent across restarts.
(() => {
  if (window.FirestormStormTabs) return;
  function ensurePrime(tabs, coordinator, overviewUrl) {
    if (!tabs || !coordinator || tabs.querySelector('[data-prime-tab]')) return null;
    const tab = document.createElement('a');
    tab.dataset.primeTab = '';
    tab.href = `${overviewUrl}?${new URLSearchParams({session: coordinator.ref})}`;
    tab.textContent = coordinator.label;
    tabs.firstElementChild.after(tab);
    return tab;
  }
  window.FirestormStormTabs = {ensurePrime};
})();
