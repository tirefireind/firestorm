(() => {
  const get = (id) => document.getElementById(id);
  const error = (message) => { get('tank-error').textContent = message; };
  async function request(path, body) {
    const options = body === undefined ? {} : {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
    };
    const response = await fetch(path, {...options, cache: 'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `Room request failed (${response.status})`);
    return data;
  }

  const create = get('new-tank');
  if (create) {
    const fields = get('fish-fields'), add = get('add-fish'), submit = get('create-tank');
    const models = [];
    const sync = () => {
      const count = fields.children.length;
      add.disabled = !models.length || count >= 5;
      submit.disabled = !models.length || !create.elements.project.value;
      [...fields.children].forEach((fish, i) => {
        fish.querySelector('legend').textContent = `Agent ${i + 1}`;
        fish.querySelector('.tank-remove').disabled = count <= 2;
      });
    };
    function addFish() {
      const fish = get('fish-fields-template').content.firstElementChild.cloneNode(true);
      const picker = fish.querySelector('[name=model]');
      models.forEach((model, i) => picker.add(new Option(`${model.provider} / ${model.model}`, i)));
      fish.querySelector('.tank-remove').onclick = () => { fish.remove(); sync(); };
      fields.append(fish);
      sync();
      return fish;
    }
    create.elements.project.onchange = sync;
    add.onclick = () => addFish().querySelector('[name=name]').focus();
    create.onsubmit = async (event) => {
      event.preventDefault();
      submit.disabled = true;
      error('');
      try {
        const members = [...fields.children].map((fish) => {
          const value = (name) => fish.querySelector(`[name=${name}]`).value;
          return {...models[Number(value('model'))], name: value('name'), thinking: value('thinking'), persona: value('persona')};
        });
        const f = create.elements;
        const tank = await request('/api/tanks', {
          title: f.title.value, project: f.project.value, read_only: f.sandbox.value === 'ro',
          max_rounds_per_prompt: Number(f.rounds.value), members,
        });
        location.assign(`/tanks/${encodeURIComponent(tank.id)}`);
      } catch (exc) {
        error(exc.message);
        sync();
      }
    };
    sync();
    request('/api/models').then((data) => {
      models.push(...data.models);
      if (!models.length) throw new Error('No models are available.');
      addFish(); addFish();
    }).catch((exc) => error(exc.message));
  }

  const room = get('tank-room');
  if (!room) return;
  const id = encodeURIComponent(room.dataset.id), api = `/api/tanks/${id}`;
  const messages = get('tank-messages'), draft = get('tank-draft'), hints = get('tank-mentions');
  const members = new Map([...room.querySelectorAll('[data-fish]')].map((li) => [li.dataset.fish, li]));
  let after = Number(messages.lastElementChild?.dataset.seq || 0), roomState = room.dataset.state;
  let round = Number(room.dataset.round), prompt = Number(room.dataset.prompt), busy = false;
  function controls() {
    get('tank-floor').textContent = roomState === 'idle' ? 'Waiting for the director' :
      roomState === 'stopping' ? 'Stopping the active turn…' : `Round ${round} in progress`;
    get('tank-send').disabled = busy || roomState !== 'idle';
    get('tank-round').disabled = busy || roomState !== 'idle' || !prompt;
    get('tank-stop').disabled = busy || roomState !== 'running';
  }
  function receive(packet) {
    roomState = packet.state;
    round = packet.round_num;
    prompt = packet.prompt_seq;
    for (const fish of packet.members) {
      const li = members.get(fish.name);
      if (li) li.querySelector('.tank-fish-state').textContent = fish.state;
    }
    const follow = messages.scrollHeight - messages.scrollTop - messages.clientHeight < 48;
    for (const post of packet.messages) {
      if (post.seq <= after) continue;
      after = post.seq;
      const li = document.createElement('li'), meta = document.createElement('div');
      li.dataset.seq = post.seq;
      meta.className = 'tank-meta';
      const badge = document.createElement('span'), fish = members.get(post.sender);
      badge.className = fish ? `tank-badge fish-${fish.dataset.position}` : 'tank-badge';
      badge.textContent = fish ? `${post.sender} · ${fish.dataset.model}` : post.sender;
      meta.append(badge);
      if (post.round_num) {
        const label = document.createElement('small');
        label.textContent = `Round ${post.round_num}`;
        meta.append(label);
      }
      const body = document.createElement('div');
      body.className = 'tank-message-body';
      body.textContent = post.body;
      li.append(meta, body);
      messages.append(li);
    }
    get('tank-empty').hidden = Boolean(after);
    if (follow) messages.scrollTop = messages.scrollHeight;
    controls();
  }
  async function act(action, payload = {}) {
    busy = true; controls(); error('');
    try {
      await request(`${api}/${action}`, payload);
      if (action === 'messages' && draft.value === payload.body) { draft.value = ''; suggest(); }
      receive(await request(`${api}?after=${after}`));
    } catch (exc) {
      error(exc.message);
    } finally {
      busy = false;
      controls();
    }
  }
  get('tank-compose').onsubmit = (event) => { event.preventDefault(); act('messages', {body: draft.value}); };
  get('tank-round').onclick = () => act('round');
  get('tank-stop').onclick = () => act('stop');
  function mentionPrefix() {
    return draft.value.slice(0, draft.selectionStart).match(/(?:^|[^\w@-])(@[\w-]*)$/)?.[1] || '';
  }
  function mention(name) {
    draft.setRangeText(`@${name} `, draft.selectionStart - mentionPrefix().length, draft.selectionEnd, 'end');
    draft.focus(); suggest();
  }
  function suggest() {
    const prefix = mentionPrefix().slice(1).toLowerCase();
    hints.replaceChildren();
    if (mentionPrefix()) for (const name of members.keys()) {
      if (!name.toLowerCase().startsWith(prefix)) continue;
      const button = document.createElement('button');
      button.type = 'button'; button.textContent = `@${name}`; button.onclick = () => mention(name);
      hints.append(button);
    }
    hints.hidden = !hints.childElementCount;
  }
  for (const [name, li] of members) li.querySelector('button').onclick = () => mention(name);
  draft.oninput = suggest;
  draft.onclick = suggest;
  controls();
  messages.scrollTop = messages.scrollHeight;
  liveFeed(() => `/ws/tanks/${id}?after=${after}`, {
    message: receive,
    state: (state) => { get('tank-live').textContent = {live: 'Live', reconnecting: 'Reconnecting…', ended: 'Offline'}[state]; },
  });
})();
