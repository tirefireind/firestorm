(() => {
  'use strict';
  const svgNS = 'http://www.w3.org/2000/svg';
  const element = (tag, value, className) => {
    const el = document.createElement(tag);
    if (value != null) el.textContent = value;
    if (className) el.className = className;
    return el;
  };
  const link = (label, href) => {
    const a = element('a', label);
    a.href = href; // URLs are built and scheme-checked by the feed.
    return a;
  };

  // The same marks as the event stream's (templates/events.html): a kind is a symbol, its name the title.
  const MARKS = {trigger: '↯', decision: '◇', dispatch: '→', verdict: '✓', lifecycle: '●', reconcile: '⟳', notification: '⚑', error: '✕'};
  function kindMark(event) {
    const name = event.noop ? 'no-op' : event.kind;
    const mark = element('span', event.noop ? '·' : MARKS[event.kind] || '•', `event-kind event-kind-${event.noop ? 'noop' : event.kind}`);
    mark.setAttribute('role', 'img');
    mark.setAttribute('aria-label', name);
    mark.title = name;
    return mark;
  }

  function eventRow(event, open) {
    const row = element('details', null, 'event-row');
    row.dataset.event = event.id;
    row.open = open;
    const time = element('time', event.at?.slice(11, 19) || '—');
    if (event.at) time.dateTime = time.title = event.at;
    const summary = element('summary');
    const label = element('span', event.summary, 'event-summary');
    label.title = event.summary;
    summary.append(time, kindMark(event), label);
    const detail = element('div', null, 'event-detail');
    const cause = element('ol', null, 'event-cause');
    for (const trigger of event.triggers) {
      cause.append(element('li', `Trigger · ${trigger.source}${trigger.reason ? ` · ${trigger.reason}` : ''}`));
    }
    const decision = event.decision || (event.kind === 'decision' ? event.detail : null);
    if (decision) {
      const state = element('li', `$0 Starlark decision · ${decision.chart} · `);
      state.append(element('code', decision.path.join(' → ')), ` · ${decision.exit}${decision.effect ? ` / ${decision.effect}` : ''}`);
      cause.append(state);
    }
    const links = [
      ['Session', event.session_url], [event.pr ? `PR #${event.pr}` : 'PR', event.pr_url],
      ['Posted review', event.review_url],
    ].filter(([, href]) => href);
    if (links.length) {
      const target = element('li', event.kind === 'dispatch' ? 'Dispatch' : 'Related work');
      for (const [text, href] of links) target.append(' · ', link(text, href));
      cause.append(target);
    }
    detail.append(cause, element('div', event.detail.error || event.detail.message || event.detail.detail || event.source, 'muted'));
    row.append(summary, detail);
    return row;
  }

  function setup(graph) {
    const find = selector => graph.querySelector(selector);
    const {nodes, edges} = JSON.parse(find('[data-graph-metadata]').textContent);
    const drawer = document.querySelector('#drawer');
    const panel = drawer.querySelector('[data-drawer-view="node"]');
    const content = selector => panel.querySelector(selector);
    const status = content('[data-node-status]');
    const rows = content('[data-node-events]');
    const health = content('[data-node-health]');
    const windowLabel = content('[data-node-window]');
    const edgeList = content('[data-node-edges]');
    const all = content('[data-node-all]');
    const controls = new Map();
    let selected = null, flight = null, previous = '', observedEdges = edges;

    function control(el, key, badge) {
      el.dataset.graphNode = key;
      el.setAttribute('aria-controls', drawer.id);
      el.setAttribute('aria-expanded', 'false');
      el.addEventListener('click', () => select(key, el));
      if (el.namespaceURI === svgNS) {
        el.setAttribute('role', 'button');
        el.setAttribute('tabindex', '0');
        el.addEventListener('keydown', event => {
          if (event.key === 'Enter' || event.key === ' ') {
            event.preventDefault();
            select(key, el);
          }
        });
      }
      controls.set(key, {el, badge});
    }

    for (const button of graph.querySelectorAll('button[data-graph-node]')) {
      control(button, button.dataset.graphNode, button.nextElementSibling);
    }
    for (const group of graph.querySelectorAll('.graph-wrap g.node')) {
      const key = group.querySelector('title')?.textContent;
      if (!Object.hasOwn(nodes, key)) continue;
      const badge = document.createElementNS(svgNS, 'text');
      badge.setAttribute('class', 'graph-count');
      badge.setAttribute('aria-hidden', 'true');
      group.append(badge);
      group.setAttribute('aria-label', nodes[key].label.replaceAll('\n', ' · '));
      control(group, key, badge);
    }

    function renderEdges(snapshot) {
      edgeList.replaceChildren();
      for (const [label, near, far] of [['Incoming', 'to', 'from'], ['Outgoing', 'from', 'to']]) {
        const list = element('ul');
        for (const edge of snapshot.filter(item => item[near] === selected)) {
          const key = edge[far];
          const button = element('button', nodes[key].label.replaceAll('\n', ' · '), 'node-edge-link');
          button.type = 'button';
          button.addEventListener('click', () => select(key, controls.get(key)?.el));
          const item = element('li');
          item.append(button, ` · ${edge.label || edge.kind}${edge.count == null ? '' : ` · ${edge.count} ${edge.unit}`}`);
          list.append(item);
        }
        edgeList.append(element('h5', label), list.childElementCount ? list : element('p', 'None', 'muted'));
      }
    }

    function badges(snapshot) {
      for (const [key, {el, badge}] of controls) {
        const counts = snapshot.nodes[key];
        if (!counts) continue;
        badge.textContent = [counts.errors && `${counts.errors} err`, counts.active && `${counts.active} live`, counts.events && `${counts.events} ev`].filter(Boolean).join(' · ');
        el.dataset.nodeState = counts.errors ? 'error' : counts.active ? 'active' : counts.events ? 'recent' : '';
        el.setAttribute('aria-label', `${nodes[key].label.replaceAll('\n', ' · ')} · ${counts.events} events · ${counts.active} active · ${counts.errors} errors`);
        if (el.namespaceURI === svgNS && el.getClientRects().length) {
          // Exclude the badge itself from the box so repeated polls never move it.
          const box = el.querySelector('path, polygon, ellipse, rect')?.getBBox();
          if (box) {
            badge.setAttribute('x', box.x + box.width - 3);
            badge.setAttribute('y', box.y + 3);
          }
        }
      }
    }

    async function poll() {
      if (flight || document.hidden || !graph.getClientRects().length) return;
      const controller = new AbortController();
      flight = controller;
      const selection = selected;
      const params = new URLSearchParams({job_id: graph.dataset.jobId, graph: '1', limit: selection ? '20' : '1'});
      if (selection) params.set('node', selection);
      try {
        const response = await fetch(`${graph.dataset.eventsUrl}?${params}`, {signal: controller.signal, cache: 'no-store'});
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const data = await response.json();
        if (controller.signal.aborted || selection !== selected) return;
        if (data.health) {
          badges(data.health);
          observedEdges = data.health.edges;
        }
        if (!selection) return;
        const counts = data.health?.nodes[selection];
        const snapshot = JSON.stringify([data.events, counts, observedEdges]);
        if (snapshot !== previous) {
          previous = snapshot;
          if (counts) {
            const fragment = document.createDocumentFragment();
            for (const [key, label] of [['active', 'Active sessions'], ['errors', 'Recent errors'], ['classical', '$0 dispatches'], ['llm', 'LLM dispatches']]) {
              const stat = element('div');
              stat.append(element('dt', label), element('dd', counts[key]));
              fragment.append(stat);
            }
            health.replaceChildren(fragment);
            windowLabel.textContent = `Past ${data.health.hours} hours${data.health.capped ? ` · latest ${data.health.limit} events` : ''} · active sessions are current`;
          }
          // Keep any expanded event and its focus across updates by moving the existing row.
          const existing = new Map(Array.from(rows.children, row => [row.dataset.event, row]));
          const wanted = data.events.map(event => {
            const old = existing.get(event.id);
            const signature = JSON.stringify(event);
            const row = old?.dataset.signature === signature ? old : eventRow(event, old?.open || false);
            row.dataset.signature = signature;
            return row;
          });
          wanted.forEach((row, index) => { if (row !== rows.children[index]) rows.insertBefore(row, rows.children[index] || null); });
          while (rows.children.length > wanted.length) rows.lastElementChild.remove();
          // Do not detach focused edge buttons on every successful poll.
          if (!edgeList.contains(document.activeElement)) renderEdges(observedEdges);
        }
        status.textContent = data.events.length ? (data.dispatch_available ? '' : 'Console events only · dispatch store unavailable.') : 'No matching events yet.';
      } catch (error) {
        if (!controller.signal.aborted && selection) status.textContent = 'Live events unavailable. Retrying…';
      } finally {
        if (flight === controller) flight = null;
      }
    }

    function cancelPoll() {
      flight?.abort();
      flight = null;
    }

    function select(key, origin) {
      window.firestormDrawer.open('node', origin, nodes[key].label.replaceAll('\n', ' · '));
      if (selected === key) return;
      cancelPoll();
      selected = key;
      previous = '';
      all.href = '/events?' + new URLSearchParams({job_id: graph.dataset.jobId, node: key});
      health.replaceChildren();
      rows.replaceChildren();
      windowLabel.textContent = '';
      status.textContent = 'Loading node events…';
      renderEdges(observedEdges);
      poll();
    }

    panel.addEventListener('firestorm:drawer-close', () => {
      cancelPoll();
      selected = null;
      poll();
    });
    graph.closest('details')?.addEventListener('toggle', poll);
    document.addEventListener('visibilitychange', poll);
    setInterval(poll, 8000);
    poll();
  }

  document.querySelectorAll('[data-storm-graph]').forEach(setup);
})();
