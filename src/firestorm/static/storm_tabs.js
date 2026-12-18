// A storm's Prime tab (templates/storm_nav.html) for a page drawn before its prime registered: a storm
// opened as it starts. The tab is the only way to the prime's chat (the sidebar's storm entry stands
// for the prime), so it arrives with the prime: after Overview, linked by its agent, as the server
// draws it (app.py _storm_prime).
//
//   FirestormStormTabs.ensurePrime(tabsNav, sessions, overviewUrl);   // on each sessions update
(() => {
  if (window.FirestormStormTabs) return;
  const COORDINATORS = new Set(['supervisor', 'orchestrator']);
  const ROLE_NAMES = {supervisor: 'prime'};
  function ensurePrime(tabs, sessions, overviewUrl) {
    if (!tabs || tabs.querySelector('[data-prime-tab]')) return null;
    const prime = sessions.filter(session => COORDINATORS.has(session.persona))
      .sort((a, b) => String(b.started_at || '').localeCompare(String(a.started_at || '')))[0];
    if (!prime) return null;
    const tab = document.createElement('a');
    tab.dataset.primeTab = '';
    tab.href = `${overviewUrl}?${new URLSearchParams({session: prime.agent_id || prime.agent_name || prime.id})}`;
    const name = ROLE_NAMES[prime.persona] || prime.persona;
    tab.textContent = name.charAt(0).toUpperCase() + name.slice(1);
    tabs.firstElementChild.after(tab);
    return tab;
  }
  window.FirestormStormTabs = {ensurePrime};
})();
