const $ = (selector) => document.querySelector(selector);
const node = (tag, text, cls = '') => {
  const el = document.createElement(tag);
  el.className = cls;
  el.textContent = text;
  return el;
};
const stamp = (date) =>
  new Date(date).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
let selected,
  session,
  focusId,
  filter = 'all',
  query = '',
  before,
  pages = [],
  from,
  source,
  toastTimer;
let listVersion = 0,
  viewVersion = 0,
  visible = '';

function notice(text) {
  clearTimeout(toastTimer);
  $('output').textContent = text;
  $('output').hidden = false;
  toastTimer = setTimeout(() => ($('output').hidden = true), 3800);
}
async function api(path, body) {
  const response = await fetch('/api/' + path, {
    method: body ? 'POST' : 'GET',
    headers: { 'x-linkedflow': 'local', ...(body ? { 'content-type': 'application/json' } : {}) },
    body: JSON.stringify(body),
  });
  const result = await response.json();
  if (!response.ok) throw Error(result.error || 'Request failed');
  return result;
}
function guard(fn) {
  return async (...args) => {
    try {
      await fn(...args);
    } catch (e) {
      notice(e.message);
    }
  };
}
function select(id, focus) {
  document.body.classList.add('open');
  selected = id;
  focusId = focus;
  viewEnd = focus?.depth;
  visible = '';
  session = null;
  $('#detail').hidden = true;
  $('#intro').hidden = true;
  for (const row of document.querySelectorAll('.row')) row.classList.toggle('active', row.dataset.id === id);
  return show();
}
// Session activity never moves backwards. Replace a changed row and
// re-sort only the first unfiltered page. Other views refetch their boundary.
let recent;
function recency(row) {
  const [time, fraction = ''] = row.updated_at.slice(0, -1).split('.');
  return time + fraction.padEnd(6, '0') + row.id;
}
async function refresh(changed) {
  const run = ++listVersion;
  const firstPage = !query && !pages.length && filter === 'all';
  let delta;
  if (firstPage && recent && changed?.size && changed.size <= 4) {
    const updates = await Promise.all([...changed].map((id) => api('session/' + id)));
    const rows = new Map(recent.map((s) => [s.id, s]));
    for (const s of updates) rows.set(s.id, s);
    delta = {
      sessions: [...rows.values()].sort((a, b) => recency(b).localeCompare(recency(a))).slice(0, 20),
    };
  }
  const data =
    delta ||
    (query
      ? await api('search', { q: query, before, mode: $('#mode').value })
      : await api(
          'sessions?waiting=' + (filter === 'waiting' ? 1 : 0) + (pages.length ? '&before=' + pages.at(-1) : '')
        ));
  if (run !== listVersion) return;
  if (data.embedding_unavailable) notice('Encoder unavailable. Showing keyword matches.');
  $('#sync').textContent = query
    ? (data.mode || 'Search') + ' results'
    : 'Updated ' + new Date().toLocaleTimeString();
  const list = $('#list');
  const rows = data.sessions;
  recent = firstPage ? rows : undefined;
  const results = query ? [...rows, ...data.entities] : rows;
  const fragment = document.createDocumentFragment();
  results.forEach((s, i) => {
    if (query && (i === 0 || i === rows.length))
      fragment.append(node('p', i < rows.length ? 'Sessions' : 'Matching events'));
    const row = node('button', '', 'row');
    const id = s.session_id || s.id;
    row.dataset.id = id;
    row.classList.toggle('active', id === selected);
    const meta = node('small', '');
    meta.append(node('b', s.kind || s.state, s.state), stamp(s.updated_at || s.added_at));
    row.append(
      meta,
      node('strong', s.title || s.preview),
      node(
        'span',
        typeof s.cosine === 'number'
          ? 'Cosine ' + s.cosine.toFixed(3) + ' · Event ' + s.depth
          : s.latest?.[0]?.preview || id.slice(0, 8) + ' · ' + (s.depth || 0) + ' events'
      )
    );
    row.onclick = guard(() => select(id, s.session_id ? s : null));
    fragment.append(row);
  });
  if (!results.length) fragment.append(node('p', 'No sessions found.'));
  list.replaceChildren(fragment);
  $('#back').hidden = !pages.length;
  $('#more').hidden = !!query || rows.length < 20;
  $('#more').onclick = guard(() => {
    pages.push(rows.at(-1).id);
    list.scrollTop = 0;
    return refresh();
  });
  if (!selected && rows.length && innerWidth > 760) await select(rows[0].id);
  else if (selected && (!delta || changed.has(selected)))
    await show(undefined, !query ? rows.find((r) => r.id === selected) : undefined);
}

function create(fromEntity) {
  from = fromEntity?.id;
  // Capture the clicked occurrence. Live changes may arrive while the dialog is open.
  source = fromEntity?.revision
    ? { sessionId: fromEntity.session_id, revision: fromEntity.revision, depth: fromEntity.depth }
    : undefined;
  $('#name').value = from ? ('Fork of ' + session.title).slice(0, 300) : '';
  $('dialog h2').textContent = from ? 'Branch from event ' + fromEntity.depth : 'New session';
  $('dialog p').textContent = from
    ? 'This event and everything before it will be shared. Later events stay in the original session.'
    : 'Start with an empty event log.';
  $('dialog').showModal();
  $('#name').select();
}
function eventCard(e) {
  const role = e.body?.role || e.kind;
  const el = node('article', '', role === 'user' ? 'user' : role === 'assistant' ? '' : 'code');
  if (e.id === focusId?.id) el.classList.add('match');
  const bar = node('div', '');
  const fork = node('button', '⑂ Fork here');
  fork.onclick = () => create(e);
  bar.append(node('span', role), node('time', '#' + e.depth + ' · ' + stamp(e.added_at)), fork);
  const text = e.body?.text ?? e.body?.output ?? e.body;
  const details = node('details', '');
  details.append(node('summary', 'Event details'), node('pre', JSON.stringify(e, null, 2)));
  el.append(bar, node('pre', typeof text === 'string' ? text : JSON.stringify(text, null, 2)), details);
  return el;
}
let viewEnd, cachedPage, pendingMetadata;
async function show(end, snapshot) {
  const run = ++viewVersion;
  if (end !== undefined) viewEnd = end;
  const s = snapshot || (await api('session/' + selected));
  if (run !== viewVersion || s.id !== selected) return;
  session = s;
  const through = Math.min(viewEnd ?? s.depth, s.depth);
  $('#label').textContent = 'Event log · ' + s.state + ' · ' + s.depth + ' events';
  $('#title').textContent = s.title;
  $('#copy').textContent = s.id.slice(0, 8) + ' ⧉';
  $('#follow').textContent = s.edited
    ? 'Follow corrections with npm run db -- changes 0'
    : 'Follow from the CLI  ·  npm run db -- follow ' + s.id + ' ' + through;
  const signature = [s.id, through, through < s.depth, s.revision].join(':');
  if (visible === signature) return;
  const after = Math.max(0, through - 20);
  // A repair can change the middle while leaving the head unchanged.
  // Append-only sessions can still reuse an overlapping prefix.
  const reusable = cachedPage?.id === s.id && (!s.edited || cachedPage.revision === s.revision);
  const retained = reusable ? cachedPage.rows.filter((e) => e.depth > after && e.depth <= through) : [];
  const events = retained[0]?.depth === after + 1 ? retained : [];
  for (const row of events) row.revision = s.revision;
  const cursor = after + events.length;
  if (through > cursor) {
    // A patch does not change the session revision. Track patches during
    // this read so an older response cannot repopulate the page cache.
    const changed = new Map();
    pendingMetadata = changed;
    try {
      const rows = await api(
        'history/' + s.id + '?after=' + cursor + '&limit=' + (through - cursor) + '&revision=' + s.revision
      );
      if (run !== viewVersion) return;
      if (rows.some((row) => changed.get(row.id) > row.metadata_revision)) return show();
      events.push(...rows);
    } finally {
      if (pendingMetadata === changed) pendingMetadata = undefined;
    }
  }
  if (events.length !== through - after) throw Error('Incomplete session history');
  cachedPage = { id: s.id, revision: s.revision, rows: events };
  const history = $('#history');
  history.replaceChildren();
  function move(label, target) {
    const button = node('button', label);
    button.onclick = guard(() => show(target));
    history.append(button);
  }
  if (after) move('↑ Earlier events', after);
  if (!events.length) history.append(node('p', 'This session has no events yet.'));
  for (const e of events) history.append(eventCard(e));
  if (through < s.depth) move('Later events ↓', Math.min(s.depth, through + 20));
  $('#detail').hidden = false;
  $('#feed').scrollTop = $('#feed').scrollHeight;
  visible = signature;
}
function reset() {
  pages = [];
  $('#list').scrollTop = 0;
  for (const id of ['all', 'waiting']) $('#' + id).classList.toggle('selected', !query && filter === id);
  return refresh();
}
$('#all').onclick = $('#waiting').onclick = guard((event) => {
  filter = event.currentTarget.id;
  query = $('#q').value = '';
  $('#date').hidden = true;
  return reset();
});
$('#back').onclick = guard(() => {
  pages.pop();
  return refresh();
});
$('#mobile').onclick = () => document.body.classList.remove('open');
$('#copy').onclick = guard(async () => {
  await navigator.clipboard.writeText(selected);
  notice('Session ID copied');
});
$('#tip').onclick = guard(() => {
  viewEnd = undefined;
  focusId = null;
  visible = '';
  return show();
});
$('#find').onsubmit = guard((event) => {
  event.preventDefault();
  query = $('#q').value.trim();
  before = $('#before').value ? new Date($('#before').value).toISOString() : undefined;
  $('#date').hidden = !query;
  return reset();
});
$('#q').oninput = () => {
  if (!$('#q').value) $('#all').click();
};
$('#mode').onchange = () => {
  if ($('#q').value.trim()) $('#find').requestSubmit();
};
$('#before').onchange = () => $('#find').requestSubmit();
$('#new').onclick = () => create();
$('#cancel').onclick = () => $('dialog').close();
$('#create').onsubmit = guard(async (event) => {
  event.preventDefault();
  $('#save').disabled = true;
  try {
    const s = await api('sessions', { title: $('#name').value, from, source });
    $('dialog').close();
    await select(s.id);
    $('#all').click();
  } finally {
    $('#save').disabled = false;
  }
});
let seen;
async function watch(index) {
  const response = await fetch('/api/changes?after=' + index, { headers: { 'x-linkedflow': 'local' } });
  if (!response.ok) throw Error('Stream unavailable');
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '',
    timer,
    running = false,
    full = false,
    closed = false;
  const ids = new Set();
  const schedule = () => {
    if (timer || running || closed || document.hidden || (!ids.size && !full)) return;
    timer = setTimeout(async () => {
      timer = null;
      running = true;
      const changed = full ? undefined : new Set(ids);
      ids.clear();
      full = false;
      try {
        await refresh(changed);
      } catch {
        notice('Refresh failed. Reconnecting.');
        await reader.cancel();
      } finally {
        running = false;
        schedule();
      }
    }, 180);
  };
  const pause = () => {
    if (document.hidden) void reader.cancel().catch(() => {});
  };
  document.addEventListener('visibilitychange', pause);
  pause();
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      pending += value;
      let end;
      while ((end = pending.indexOf('\n\n')) !== -1) {
        const data = /^data: *(.*)$/m.exec(pending.slice(0, end))?.[1];
        pending = pending.slice(end + 2);
        if (!data) continue;
        const change = JSON.parse(data);
        // Metadata is shared across forks and has its own revision.
        if (change.kind === 'metadata') {
          // Bound memory even when a cold archive takes a long time to reply.
          if (pendingMetadata?.size >= 64 || cachedPage?.rows.some((row) => row.id === change.entity_id)) {
            pendingMetadata = undefined;
            visible = '';
            cachedPage = undefined;
            ++viewVersion;
            if (selected) ids.add(selected);
          } else {
            pendingMetadata?.set(change.entity_id, change.metadata_revision);
          }
          // A metadata-only change leaves the activity feed unchanged.
          if (query) full = true;
        } else if (!full) {
          ids.add(change.session_id);
          if (ids.size > 4) full = true;
        }
        schedule();
      }
    }
  } finally {
    closed = true;
    document.removeEventListener('visibilitychange', pause);
    clearTimeout(timer);
    // Reconnect can skip invalidations received while the tab was hidden.
    cachedPage = undefined;
    visible = '';
    ++viewVersion;
    seen = undefined;
  }
}
async function tick() {
  if (!document.hidden) {
    try {
      const { revision } = await api('revision');
      if (revision !== seen) {
        await refresh();
        seen = revision;
      }
      if (!query) $('#sync').textContent = 'Synced ' + new Date().toLocaleTimeString();
      await watch(revision);
    } catch {
      $('#sync').textContent = 'Disconnected · retrying';
    }
  }
  setTimeout(tick, 3000);
}
tick();
