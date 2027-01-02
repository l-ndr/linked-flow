// The offline tour: its examples, drawings and controls.
const $ = (s) => document.querySelector(s),
  all = (s) => Array.from(document.querySelectorAll(s));
const icons = {
  moon: 'M20.8 14A9 9 0 0 1 10 3.2 9 9 0 1 0 20.8 14Z',
  sun: 'M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.4 1.4M19 19l-1.4-1.4M5 19l1.4-1.4M19 5l-1.4 1.4M17 12a5 5 0 1 1-10 0 5 5 0 1 1 10 0',
  book: 'M12 6Q9 3 2 4v15q7-1 10 2 3-3 10-2V4q-7-1-10 2v15',
  pen: 'm4 16 12.6-12.6a2 2 0 0 1 2.8 0l1.2 1.2a2 2 0 0 1 0 2.8L8 20l-5 1 1-5ZM14 6l4 4',
  search: 'M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 1 1 15 0Zm-2 5.5 5 5',
  reset: 'M3 11a9 9 0 1 1 1 6M3 5v6h6',
  expand: 'M4 9V4h5m6 0h5v5m0 6v5h-5m-6 0H4v-5',
  shrink: 'M4 9h5V4m6 0v5h5m0 6h-5v5m-6 0v-5H4',
  arrow: 'M4 12h16m-6-6 6 6-6 6',
  info: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0ZM12 16v-5m0-3v.2',
  close: 'm6 6 12 12M6 18 18 6',
  layers: 'm2 7 10-5 10 5-10 5Zm0 5 10 5 10-5M2 17l10 5 10-5',
  code: 'm4 5 7 7-7 7m9 0h8',
  pulse: 'M2 12h5l3-9 4 18 3-9h5',
  data: 'M3 6a9 3.5 0 1 0 18 0 9 3.5 0 1 0-18 0V18a9 3.5 0 0 0 18 0V6M3 12a9 3.5 0 0 0 18 0',
  fork: 'M6 8v8m0 0a3 3 0 1 0 0 6 3 3 0 1 0 0-6Zm0-14a3 3 0 1 0 0 6 3 3 0 1 0 0-6Zm12 0a3 3 0 1 0 0 6 3 3 0 1 0 0-6ZM6 16c0-5 12 0 12-8',
  play: 'M6 4.5Q6 3 7.5 4l12 7q1.6 1 0 2l-12 7Q6 21 6 19.5Z',
  pause: 'M7 5h3v14H7zM14 5h3v14h-3z',
  plus: 'M12 4v16M4 12h16',
};
function icon(k) {
  return (
    '<svg class="icon" viewBox="0 0 24 24" aria-hidden="true"><path fill="' +
    (['play', 'pause'].includes(k) ? 'currentColor' : 'none') +
    '" d="' +
    icons[k] +
    '"/></svg>'
  );
}
all('[data-icon]').forEach((s) => (s.outerHTML = icon(s.dataset.icon)));

const layers = [
  {
    title: 'Content store',
    tag: 'Immutable',
    icon: 'layers',
    write: 'Each event body is written once to a compressed segment. Forks reuse the same bytes.',
    read: 'Search ranks results from the catalog. Open a result to fetch and decode the frame containing its body.',
    facts: ['On disk', 'Zstd blocks', 'Write mode', 'Append only'],
    record: { entity: 'X', kind: 'tool_result', body: 'Recovered output', causalParent: 'B' },
    note: 'The catalog maps a stable entity ID to a segment, frame and byte range. A late event gets a new location at the tail. Earlier bodies stay where they are.',
  },
  {
    title: 'Metadata',
    tag: 'Mutable',
    icon: 'data',
    write:
      'Update the session owner, labels, and state independently. Change only the affected filter memberships.',
    read: 'Intersect organization, owner, and author filters before limiting candidates.',
    facts: ['Scope', 'Organization', 'Lookup', 'Typed filters'],
    record: { org: 'Orbit', session: 'S', owner: 'Maya', state: 'waiting', metadataRevision: 4 },
    note: 'Ownership belongs to the session. The author is an event metadata field shared across forks. A label edit updates its own index without invalidating an embedding computed from the body alone.',
  },
  {
    title: 'Session graph',
    tag: 'Versioned',
    icon: 'fork',
    write:
      'Insert the new reference between its neighbors. Publish a new revision while existing forks keep their original order.',
    read: 'Resolve matching events in the current session order. Shared events can contribute to the rank of more than one session.',
    facts: ['Order', 'Range tree', 'Fork source', 'Revision + ID'],
    record: { session: 'S', revision: 9, head: 'D', ranges: [['A', 'B'], ['X'], ['C', 'D']] },
    note: 'Copy only the affected paths in the sequence tree. Check both neighbors and the expected revision before committing. The last event can remain D even though the history changed.',
  },
  {
    title: 'Search index',
    tag: 'Derived',
    icon: 'search',
    write:
      'Index the new body’s keywords and queue its embedding. Commit the revision and change record together, then notify subscribers.',
    read: 'Score eligible bodies once using keyword and vector ranks. Give recent events a boost based on their source time.',
    facts: ['Keywords', 'Postings', 'Embeddings', '384D · int8'],
    record: { entity: 'X', terms: ['recovered', 'output'], embedding: 'queued', input: 'body' },
    note: 'One embedding model serves the store. A worker can fill missing vectors after commit. Each vector stores 384 signed bytes and a four-byte inverse norm. Editing metadata leaves the body vector intact.',
  },
];
$('.nodes').innerHTML = layers
  .map(
    (l, i) =>
      '<button class="node layer" data-id="' +
      i +
      '"><span class="port"></span>' +
      '<span class="art">' + icon(l.icon) + '</span>' +
      '<b>' +
      l.title +
      '</b><span class="tag">' +
      l.tag +
      '</span><span class="port out"></span></button>'
  )
  .join('');
let reading = false,
  selection = 0,
  timer = null,
  step = -1;
const routes = () => (reading ? [1, 3, 2, 0] : [0, 1, 2, 3]);
function wires() {
  const map = $('.map').getBoundingClientRect();
  if (!map.width) return;
  const center = (el) => {
    const b = el.getBoundingClientRect();
    return [b.left + b.width / 2 - map.left, b.top + b.height / 2 - map.top];
  };
  const [x, y] = center($('#input')),
    [, end] = center($('#output'));
  const mobile = matchMedia('(max-width:720px)').matches;
  function connector(ax, ay, bx, by, mid) {
    const sx = Math.sign(bx - ax),
      sy = Math.sign(by - ay),
      r = Math.min(14, Math.abs(mid - ay) * 0.8, Math.abs(mid - by) * 0.8);
    return [
      'M',
      ax,
      ay,
      'V',
      mid - sy * r,
      'Q',
      ax,
      mid,
      ax + sx * r,
      mid,
      'H',
      bx - sx * r,
      'Q',
      bx,
      mid,
      bx,
      mid + sy * r,
      'V',
      by,
    ].join(' ');
  }
  const nodes = all('.node');
  const top = center(nodes[0].querySelector('.port'))[1],
    bottom = center(nodes[3].querySelector('.out'))[1];
  const middle =
    (center(nodes[0].querySelector('.out'))[1] + center(nodes[2].querySelector('.port'))[1]) / 2;
  let lines = '',
    lit = '';
  nodes.forEach((node, i) => {
    const [a, b] = center(node.querySelector('.port')),
      [c, d] = center(node.querySelector('.out'));
    const start = connector(x, y, a, b, mobile && i >= 2 ? middle : (top + y + 20) / 2);
    const finish = connector(c, d, x, end, mobile && i < 2 ? middle : (bottom + end - 20) / 2);
    const path = 'd="' + start + ' ' + finish + '"';
    if (i === selection)
      lit = '<path class="lit" ' + path + '/>' + (timer ? '<path class="pulse" ' + path + '/>' : '');
    else lines += '<path ' + path + '/>';
  });
  $('.wires').innerHTML = lines + lit;
}
function render() {
  const layer = layers[selection];
  $('#play').innerHTML = timer
    ? icon('pause') + 'Pause flow'
    : step === 3
      ? icon('reset') + 'Replay flow'
      : step >= 0
        ? icon('play') + 'Resume flow'
        : icon('play') + 'Play flow';
  $('#input').innerHTML = reading ? icon('search') + 'Search query' : icon('code') + 'Incoming event';
  $('#output').innerHTML = reading ? icon('layers') + 'Ranked results' : icon('pulse') + 'Change stream';
  $('#read').setAttribute('aria-pressed', reading);
  $('#write').setAttribute('aria-pressed', !reading);
  all('[data-path]').forEach((el) => (el.hidden = (el.dataset.path === 'read') !== reading));
  all('.node').forEach((n, i) => n.setAttribute('aria-pressed', selection === i));
  $('.inspect').dataset.id = $('.wires').dataset.id = selection;
  $('.symbol').innerHTML = icon(layer.icon);
  $('.detail h2').textContent = (step >= 0 ? step + 1 + ' / 4 · ' : '') + layer.title;
  $('.detail p').textContent = layer[reading ? 'read' : 'write'];
  layer.facts.forEach((s, i) => ($('#' + ['k1', 'v1', 'k2', 'v2'][i]).textContent = s));
  wires();
}
function stop() {
  clearInterval(timer);
  timer = null;
}
function selectLayer(i) {
  stop();
  step = -1;
  selection = i;
  render();
}
function mode(read) {
  reading = read;
  selectLayer(routes()[0]);
}
$('#write').onclick = () => mode(false);
$('#read').onclick = () => mode(true);
$('#reset').onclick = () => mode(false);
all('.node').forEach((n, i) => (n.onclick = () => selectLayer(i)));
$('#play').onclick = () => {
  if (timer) stop();
  else {
    if (step < 0 || step === 3) step = 0;
    selection = routes()[step];
    timer = setInterval(() => {
      selection = routes()[++step];
      if (step === 3) stop();
      render();
    }, 3600);
  }
  render();
};
new ResizeObserver(wires).observe($('.map'));
function expand(on) {
  document.body.classList.toggle('wide', on);
  const btn = $('#expand');
  btn.innerHTML = icon(on ? 'shrink' : 'expand');
  btn.title = on ? 'Exit expanded view' : 'Expand diagram';
  btn.setAttribute('aria-label', btn.title);
  $('.site').inert = on;
}
$('#expand').onclick = () => expand(!document.body.classList.contains('wide'));
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && !$('dialog').open) expand(false);
});
$('#theme').onclick = () => {
  const dark = document.documentElement.dataset.theme !== 'dark';
  document.documentElement.dataset.theme = dark ? 'dark' : 'light';
  $('#theme').innerHTML = icon(dark ? 'sun' : 'moon');
  $('#theme').setAttribute('aria-pressed', dark);
};
function dialog(title, html) {
  if (timer) {
    stop();
    render();
  }
  $('#dialogTitle').textContent = title;
  $('.dialogBody').innerHTML = html;
  $('dialog').showModal();
}
$('#close').onclick = () => $('dialog').close();
$('dialog').onclick = (e) => {
  if (e.target === $('dialog')) $('dialog').close();
};
$('#inspect').onclick = () => {
  const l = layers[selection];
  dialog(
    l.title,
    '<h3>Illustrative record</h3><pre>' + JSON.stringify(l.record, null, 2) + '</pre><p>' + l.note + '</p>'
  );
};
$('#notes').onclick = () =>
  dialog(
    'Design notes',
    `<h3>One store, many readers</h3>
     <p>One process owns a store. Threads can share a handle. Concurrent writes can share a durable commit
     while readers work from snapshots. The diagram traces one example through the parts of that store.</p>
     <h3>Order and identity</h3>
     <p>Each event has a permanent ID. Session order lives in a separate tree, so a fork can share a
     prefix and still keep its place when the original session gets a late message.</p>
     <h3>Search across sessions</h3>
     <p>Organization, owner and author filters narrow the candidates. The calling service enforces
     permissions. Keep related forks together and use separate stores for independent trust boundaries.</p>
     <h3>Live updates</h3>
     <p>A subscriber resumes from a committed cursor. A correction identifies the new revision and its
     neighbors. A client missing the previous revision refreshes the affected range. The host service
     handles interactive control of a running agent.</p>`
  );
$('#catalog').onclick = () =>
  dialog(
    'Local catalog',
    `<h3>index.redb</h3>
     <p>The catalog maps event IDs to body locations. It also holds session order, metadata, activity,
     previews and search indexes. A feed can show up to ten cached previews per session.</p>
     <h3>Keyword positions</h3>
     <p>LinkedFlow stores gaps between word positions. Compaction groups lists by word and compresses
     each block separately. The directory stores only the difference from each field’s minimum.
     A field with one value costs no bytes per row. Merging neighboring runs leaves transcripts
     and vectors untouched.</p>
     <h3>Vector reads</h3>
     <p>By default, search scores every eligible vector. Successive scans alternate direction to
     reuse cached pages. For broad queries, <code>vectorCandidates</code> can scan smaller sign
     signatures and rerank a shortlist by cosine similarity. This can miss matches.</p>
     <h3>segments/*.lfs</h3>
     <p>Batch writes target 128 KiB per decoded frame. Adjacent single-event writes in one commit
     can share a frame up to 8 KiB and 100 events. Sharing across sessions requires the same
     nonempty organization and owner. The writer syncs frames before committing their locations.</p>
     <h3>Cold storage</h3>
     <p>Sealed segments can move to object storage. Search still uses the local catalog.
     Opening a result fetches the compressed range containing that event.
     Back up the catalog and all referenced segments together.</p>`
  );
const events = {
  A: ['User prompt', 'Check why the request ran twice.', 7],
  B: ['Tool call', 'Read the request log.', 5],
  C: ['Assistant reply', 'The client retried after a timeout.', 7],
  D: ['Follow-up', 'Should we reuse the request ID?', 8],
  X: ['Tool result', 'Recovered output', 3],
};
// Each event's number in the store that this example was run on.
const sequence = { A: 4, B: 5, C: 6, D: 7, X: 9 };
// The runs of consecutive numbers, which is how the engine stores an order.
function ranges(ids) {
  const runs = [];
  for (const id of ids) {
    const n = sequence[id],
      last = runs.at(-1);
    if (last && last[1] + 1 === n) last[1] = n;
    else runs.push([n, n]);
  }
  return runs.map(([a, b]) => (a === b ? a : a + '–' + b)).join(' · ');
}
function ledger(label, head, rows) {
  const columns = head.map((name) => '<th scope="col">' + name + '</th>').join('');
  return (
    '<table class="ledger" aria-label="' +
    label +
    '"><thead><tr>' +
    columns +
    '</tr></thead><tbody>' +
    rows
      .map(
        ([name, ...rest]) =>
          '<tr><th scope="row">' + name + '</th>' + rest.map((cell) => '<td>' + cell + '</td>').join('') + '</tr>'
      )
      .join('') +
    '</tbody></table>'
  );
}
let repaired = false;
function chains(selected) {
  const rows = [
    ['Physical arrival', 'Segment tail', repaired ? 'ABCDX' : 'ABCD'],
    ['Session S', repaired ? 'Revision 9 · Head D' : 'Revision 7 · Head D', repaired ? 'ABXCD' : 'ABCD'],
    ['Existing fork', 'Pinned to S at revision 7', 'ABC'],
  ];
  if (repaired) rows.push(['New fork', 'From S at revision 9', 'ABXC']);
  $('#chains').innerHTML = rows
    .map(
      ([title, label, ids]) =>
        '<div class="row"><h3>' +
        title +
        '</h3><span class="caption">' +
        label +
        '</span></div><div class="chain">' +
        Array.from(
          ids,
          (id) =>
            '<button class="layer ' +
            (id === 'X' ? 'late' : '') +
            '" data-id="' +
            (id === 'X' ? 2 : 0) +
            '" data-event="' +
            id +
            '" aria-label="' +
            title +
            ', event ' +
            id +
            '">' +
            id +
            '</button>'
        ).join('<i></i>') +
        '</div>'
    )
    .join('');
  const orders = [
    ['S at revision 7', 'ABCD'],
    ['Existing fork', 'ABC'],
  ];
  if (repaired) orders.push(['S at revision 9', 'ABXCD'], ['New fork', 'ABXC']);
  $('#ranges').innerHTML =
    ledger(
      'Stored order',
      ['Session', 'Event numbers'],
      orders.map(([name, ids]) => [name, '<code>' + ranges(ids) + '</code>'])
    ) +
    '<p>' +
    (repaired
      ? 'The insert cut one range in two and added two tree nodes. The new fork shares one of them and adds its own. Revision 7 still reads as before.'
      : 'One range needs no tree node at all. Insert X to see the range split.') +
    '</p>';
  function choose(id) {
    all('[data-event]').forEach((el) => el.setAttribute('aria-pressed', el.dataset.event === id));
    const position = (ids) => (ids.includes(id) ? ids.indexOf(id) + 1 : 'Absent');
    $('#event').innerHTML =
      '<span class="chip">' +
      id +
      '</span><h2>' +
      events[id][0] +
      '</h2><p>“' +
      events[id][1] +
      '”</p><pre>Number in the store ' +
      sequence[id] +
      '\nPhysical position   ' +
      position(rows[0][2]) +
      '\nSession position    ' +
      position(rows[1][2]) +
      '\nExisting fork       ' +
      position('ABC') +
      '\nExample tokens      ' +
      events[id][2] +
      '</pre><h3>' +
      (repaired ? 'One new body' : 'Missing result') +
      '</h3><p>' +
      (repaired
        ? 'Only X needs new keyword postings and an embedding. C now follows X in S. In the existing fork, C still follows B.'
        : 'The agent called a tool at B. Its result arrived after the existing fork was created. Insert X to repair the session.') +
      '</p>';
  }
  all('[data-event]').forEach((el) => (el.onclick = () => choose(el.dataset.event)));
  choose(selected);
  function contextWindow() {
    const budget = Number($('#budget').value);
    const ids = [];
    let used = 0;
    for (const id of Array.from(rows[1][2]).reverse()) {
      const cost = events[id][2];
      if (used + cost > budget) break;
      used += cost;
      ids.unshift(id);
    }
    $('#budget-value').value = budget;
    $('#context-line').textContent = ids.length
      ? ids.join(' → ') + ' · ' + used + ' tokens'
      : 'The newest event exceeds the budget.';
  }
  $('#budget').oninput = contextWindow;
  contextWindow();
  $('#repair').innerHTML = repaired
    ? icon('reset') + 'Reset example'
    : icon('plus') + 'Insert missing event';
  $('#change').innerHTML =
    icon('pulse') +
    (repaired
      ? 'Session S advanced to revision 9. Clients on revision 7 can insert X between B and C. Earlier readers must refresh.'
      : 'The correction checks revision 7 and verifies B and C are still adjacent before it commits.');
}
$('#repair').onclick = () => {
  repaired = !repaired;
  chains(repaired ? 'X' : 'C');
};
const queryTerms = new Set(['retry', 'a', 'failed', 'payment']);
const samples = [
  ['Orbit', 'Maya', 'Agent', 'Retry a failed payment with the same request ID.', 2, 0.92, 'S', 9],
  ['Northstar', 'Leo', 'Leo', 'Can we retry a failed payment after a timeout?', 6, 0.88, 'T', 3],
  ['Orbit', 'Leo', 'Maya', 'How do we avoid charging the customer twice?', 1, 0.94, 'U', 4],
  [
    'Northstar',
    'Maya',
    'Agent',
    'Reuse the original idempotency key for the next attempt.',
    4,
    0.91,
    'V',
    6,
  ],
  [
    'Orbit',
    'Maya',
    'Maya',
    'Retry a failed payment once. Record the retry and the payment ID.',
    29,
    0.87,
    'W',
    2,
  ],
  [
    'Northstar',
    'Leo',
    'Agent',
    'Check the provider response before issuing another charge.',
    12,
    0.79,
    'T',
    3,
  ],
  ['Orbit', 'Maya', 'Leo', 'Is it safe to resubmit a declined transaction?', 15, 0.85, 'S', 9],
].map(([org, owner, author, body, days, cos, session, rev]) => {
  const matches = body
    .toLowerCase()
    .split(/[^a-z]+/)
    .filter((term) => queryTerms.has(term));
  const terms = new Set(matches).size === queryTerms.size ? matches.length : 0;
  return { org, owner, author, body, days, terms, cos, session, rev };
});
function search() {
  const rank = $('#rank').value;
  const eligible = samples.filter((r) =>
    ['org', 'owner', 'author'].every((k) => !$('#' + k).value || $('#' + k).value === r[k])
  );
  const shown = eligible.filter((r) => rank !== 'Keyword' || r.terms > 0);
  const place = (r, k) => 1 + eligible.filter((s) => s[k] > r[k]).length;
  const boost = (r) => 1 + 0.75 * Math.pow(2, -r.days / Number($('#life').value));
  function score(r) {
    const reciprocal = (k) => (r[k] ? 1 / (60 + place(r, k)) : 0);
    switch (rank) {
      case 'Newest':
        return -r.days;
      case 'Keyword':
        return r.terms;
      case 'Embedding':
        return r.cos;
      default:
        return (reciprocal('terms') + reciprocal('cos')) * boost(r);
    }
  }
  // The same sum in words, so that a score can be checked by hand.
  function why(r) {
    const words = r.terms ? 'Keyword rank ' + place(r, 'terms') : 'No keyword match';
    return words + ' · Vector rank ' + place(r, 'cos') + ' · Recency × ' + boost(r).toFixed(2);
  }
  shown.sort((a, b) => score(b) - score(a) || a.days - b.days);
  $('#count').textContent =
    shown.length +
    (shown.length === 1 ? ' result · ' : ' results · ') +
    eligible.length +
    ' of ' +
    samples.length +
    ' events eligible';
  const label = { Hybrid: 'Score', Newest: 'Age', Keyword: 'Occurrences', Embedding: 'Cosine' }[rank];
  $('#hits').innerHTML = shown.length
    ? '<div class="hit key"><span>Event and author</span><span>Session and owner</span><span>' +
      label +
      '</span></div>' +
      shown
        .map((r) => {
          const n = score(r),
            display = rank === 'Newest' ? r.days + 'd' : rank === 'Hybrid' ? n.toFixed(4) : n;
          const percent =
            rank === 'Newest'
              ? 100 - r.days * 3
              : (n / { Hybrid: 3.5 / 61, Embedding: 1, Keyword: 6 }[rank]) * 100;
          return (
            '<div class="hit"><div><b>' +
            r.body +
            '</b><p>' +
            r.author +
            ' · ' +
            r.days +
            (r.days === 1 ? ' day' : ' days') +
            ' ago</p>' +
            (rank === 'Hybrid' ? '<p class="why">' + why(r) + '</p>' : '') +
            '</div><div>' +
            r.org +
            ' · ' +
            r.session +
            ' @ ' +
            r.rev +
            '<p>Owner · ' +
            r.owner +
            '</p></div><div class="score" aria-label="' +
            label +
            ' ' +
            display +
            '"><i style="--percent:' +
            percent +
            '%"></i>' +
            display +
            '</div></div>'
          );
        })
        .join('')
    : '<p style="margin:30px 0">No events match this combination. Try another author or reset the filters.</p>';
  $('#formula').innerHTML =
    icon('info') +
    {
      Hybrid:
        'Hybrid adds 1 / (60 + rank) for each matching channel. The recency bonus starts at 75% and halves with each half-life, 14 days by default.',
      Keyword:
        'This view shows raw word counts before rank fusion. Every query term must match and repeated words add to the count.',
      Embedding:
        'This view shows cosine similarity before rank fusion. High values can indicate similar meaning even when no words match.',
      Newest:
        'View matches by source time to isolate the effect of age. A recovered event retains its supplied timestamp.',
    }[rank];
}
all('select').forEach((s) => (s.onchange = search));
$('#clear').onclick = () => {
  all('select').forEach((s) => (s.selectedIndex = 0));
  search();
};
// The headers of the two blocks, as the sample store has them.
const headers = [
  ['89 00 00 00', 137, '90 00 00 00', 144, 'c7 b1 50 a8'],
  ['35 00 00 00', 53, '1c 00 00 00', 28, '7f 38 d3 d7'],
];
function block(i) {
  const [size, total, length, decoded, checksum] = headers[i];
  const code = (bytes) => '<code>' + bytes + '</code>';
  $('#header').innerHTML = ledger(
    'Header of block ' + (i + 1),
    ['Bytes', 'Value', 'Meaning'],
    [
      ['0–3', code('4c 46 42 31'), 'The letters LFB1'],
      ['4–7', code(size), 'Header and frame: ' + total + ' bytes'],
      ['8–11', code(length), 'Decoded data: ' + decoded + ' bytes'],
      ['12–15', code(checksum), 'CRC32 of the compressed bytes'],
    ]
  );
  all('.blocks button').forEach((el, j) => el.setAttribute('aria-pressed', j === i));
  $('#block').innerHTML =
    '<div class="key">LFB1 · Block ' +
    (i + 1) +
    '</div><h2>' +
    (i ? '1 entry' : '3 entries') +
    '</h2><pre>File offset     ' +
    (i ? 137 : 0) +
    ' B\nHeader           16 B\nCompressed      ' +
    (i ? ' 37' : '121') +
    ' B\nDecoded         ' +
    (i ? ' 28' : '144') +
    ' B</pre>' +
    (i
      ? '<h3>0–27 · Assistant on fork</h3><p>Reuse the request ID.</p>'
      : '<h3>0–33 · User</h3><p>Investigate the retry logic</p><h3>34–90 · Tool result</h3><p>Two duplicate requests during a timeout</p><h3>91–143 · Assistant</h3><p>Do you want to retry with the same request ID?</p>');
}
all('.blocks button').forEach((el, i) => (el.onclick = () => block(i)));
// Each line of code is as it stands in the file, and … marks what is left out.
const patterns = [
  {
    name: 'Single writer, many readers',
    problem: 'Reads must not wait for a write, and must never see half of one.',
    use: 'One lock guards everything that a write changes. A read opens a snapshot of the catalog, so a long search and an import run side by side.',
    cost: 'Writes happen one group at a time, and one process owns the store.',
    known: 'SQLite in WAL mode, LMDB',
    file: 'engine.rs',
    code: `pub struct Engine {
    pub(crate) db: Database,
    pub(crate) writer: Mutex<Writer>,
    pub(crate) group: group::Group,
    …
    _lock: File,
}`,
  },
  {
    name: 'Command',
    problem: 'Five kinds of change need the same queue, checks and commit.',
    use: 'Each change is a plain value. The engine can hold it, measure it and put it in a group with others. One match hands it to the function that knows how to apply it.',
    cost: 'A new kind of change touches the enum and that match.',
    known: 'Editors with undo, job queues',
    file: 'model.rs',
    code: `pub enum Write {
    Start(Start),
    Insert(Uuid, Box<Insert>),
    Patch(Uuid, Patch),
    Update(Uuid, Update),
    Append(Uuid, Batch),
}`,
  },
  {
    name: 'Group commit',
    problem: 'A disk sync is slow, and every durable write needs one.',
    use: 'The first caller leads and commits for everyone who is waiting. When it is done it hands the lead to the oldest waiter. Rust runs this drop even if the leader panics, so nobody waits forever.',
    cost: 'Under load a write can wait up to 250 µs for company.',
    known: 'PostgreSQL, MySQL',
    file: 'storage/group.rs',
    code: `impl Drop for Leader<'_> {
    fn drop(&mut self) {
        let mut state = self.group.state.lock();
        if let Some((_, next)) = state.waiting.replies.pop_front() {
            if next.try_send(Reply::Collect).is_err() {
                …
            }
        } else {
            state.active = false;
            …
        }
    }
}`,
  },
  {
    name: 'Commit point',
    problem: 'Bodies and catalog are separate files. A crash can come between them.',
    use: 'The bodies are synced first. The catalog then commits in one transaction that also records the new end of the segment. Bytes past that end do not count and are cut off at the next open.',
    cost: 'A write with a body syncs two files.',
    known: 'Write-ahead logs',
    file: 'engine.rs',
    code: `writer.file.write_all(&pending)?;
writer.file.sync_data()?;
m.tail += pending.len() as u64;
…
save_manifest(&tx, &m)?;
tx.commit()?;
writer.m = m;`,
  },
  {
    name: 'Fail-stop',
    problem: 'After a failed commit, nobody knows what reached the disk.',
    use: 'The writer marks itself failed before it starts and clears the mark only on success. An error, or a panic, leaves the mark in place. Every later write is refused until the store is opened again, which checks what is really there.',
    cost: 'One disk error stops writes until you reopen.',
    known: 'PostgreSQL after a failed fsync',
    file: 'engine.rs',
    code: `pub(crate) fn commit(&mut self, tx: WriteTransaction) -> Result<()> {
    self.failed = true;
    tx.commit()?;
    self.failed = false;
    Ok(())
}`,
  },
  {
    name: 'Optimistic concurrency',
    problem: 'Two agents can change the same session at the same time.',
    use: 'Nobody locks a session. An insert names the revision it was planned on and both neighbors, and an append names the last event. The engine compares them inside the transaction. The one that comes second gets a conflict and changes nothing.',
    cost: 'The caller has to read again and retry.',
    known: 'If-Match in HTTP, version columns in SQL',
    file: 'session.rs',
    code: `for (n, expected) in neighbors.into_iter().zip([x.after, x.before]) {
    if ids.get(expected.as_u128())?.map(|v| v.value()) != Some(n) {
        return Err(Fault::Conflict("neighbors changed").into());
    }
}`,  },
  {
    name: 'Idempotent receiver',
    problem: 'A reply gets lost, so the client sends the same insert again.',
    use: 'The engine saves each insert’s reply under its operation ID, with a hash of the request. The same request gets the saved reply. A different request with that ID is a conflict. Appends work the same way, with the event ID.',
    cost: 'One small record for each insert.',
    known: 'Idempotency keys in payment APIs',
    file: 'session.rs',
    code: `if let Some(entry) = ops.get(key)? {
    let (digest, reply): ([u8; 32], Vec<u8>) = unpack(entry.value())?;
    …
    let mut out: Value = serde_json::from_slice(&reply)?;
    out["replay"] = json!(true);
    return Ok(out);
}`,
  },
  {
    name: 'Persistent tree',
    problem: 'A fork and an old revision must keep their order when a session changes.',
    use: 'Tree nodes never change. An insert makes new nodes on the path to the change and points to the old ones for the rest. Fork, append and insert all go through one function, which splits the tree and joins the parts.',
    cost: 'Old nodes stay, because old revisions stay readable.',
    known: 'Git, Clojure’s collections',
    file: 'session/order.rs',
    code: `let (prefix, suffix) = b.split(root, at)?;
…
let left = b.join(prefix, run)?;
b.join(left, suffix)?
…
b.persist(next)?;`,
  },
  {
    name: 'Sealed runs',
    problem: 'Keyword lists arrive in small pieces, but a search wants them packed together.',
    use: 'New lists go into a small open tree. Once it is closed, a worker packs it, and later merges neighbors. It prepares the result without the writer lock and holds the lock only to publish.',
    cost: 'Some lists are written two or three times in the background.',
    known: 'RocksDB, Cassandra',
    file: 'search/postings/packed.rs',
    code: `let mut writer = self.writer.lock();
writer.ready()?;
let tx = self.db.begin_write()?;
builder.publish(&tx, first)?;
writer.commit(tx)?;`,
  },
  {
    name: 'Transactional change log',
    problem: 'A follower must not miss a change, or hear of one that never happened.',
    use: 'The change is a row in the same transaction as the session itself. Both are saved or neither is. A notification only says “look again”, so losing one loses no change.',
    cost: 'The log keeps one row for each change.',
    known: 'The outbox pattern',
    file: 'session.rs',
    code: `tx.open_table(SESSIONS)?
    .insert(s.id.as_u128(), pack(s)?.as_slice())?;
…
tx.open_table(CHANGES)?
    .insert(m.seq, (s.id.as_u128(), first, s.depth))?;`,
  },
  {
    name: 'Ports and adapters',
    problem: 'Old segments may live in S3, but the database should not depend on a cloud.',
    use: 'The engine asks for two things: store this object, and read this range. The crate brings a version for a directory. The server brings one for S3. You can write your own.',
    cost: 'The engine cannot use what only one service offers.',
    known: 'Storage drivers',
    file: 'storage/log.rs',
    code: `pub trait Archive: Send + Sync {
    …
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()>;
    fn range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
}`,
  },
  {
    name: 'Strategy',
    problem: 'The fastest way to compare vectors depends on the processor.',
    use: 'The engine asks the processor once per search and picks a function. All of them give the same whole number, so results do not depend on the machine. A test compares the chosen one with the plain code.',
    cost: 'The fast versions need unsafe Rust.',
    known: 'Math and compression libraries',
    file: 'search/vector/dot.rs',
    code: `pub(crate) fn select() -> Kernel {
    …
    if std::arch::is_x86_feature_detected!("avx2") {
        return x86;
    }
    scalar
}`,
  },
];
$('.choices').innerHTML = patterns.map((p) => '<button>' + p.name + '</button>').join('');
function pattern(i) {
  const p = patterns[i];
  all('.choices button').forEach((el, j) => el.setAttribute('aria-pressed', j === i));
  const source = 'https://github.com/l-ndr/linked-flow/blob/main/crates/linkedflow/src/' + p.file;
  const part = (title, text) => '<h3>' + title + '</h3><p>' + text + '</p>';
  $('.pattern').innerHTML =
    '<div><h2>' +
    p.name +
    '</h2>' +
    part('The problem', p.problem) +
    part('In LinkedFlow', p.use) +
    part('What it costs', p.cost) +
    part('Also known from', p.known) +
    '</div><div><pre tabindex="0" aria-label="Code from ' +
    p.file +
    '"></pre><a class="source" href="' +
    source +
    '">' +
    p.file +
    '</a></div>';
  $('.pattern pre').textContent = p.code;
}
all('.choices button').forEach((el, i) => (el.onclick = () => pattern(i)));
function navigate() {
  const links = all('nav a');
  const link = links.find((a) => a.hash === location.hash) || links[0];
  links.forEach((a) => {
    if (a === link) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  });
  all('main>section').forEach((el) => (el.hidden = '#' + el.id !== link.hash));
  document.title = 'LinkedFlow · ' + $(link.hash + ' h1').textContent;
  expand(false);
  stop();
  step = -1;
  render();
  scrollTo(0, 0);
}
$('.skip').onclick = (event) => {
  event.preventDefault();
  $('#main').focus();
};
window.addEventListener('hashchange', navigate);
chains('C');
search();
block(0);
pattern(0);
navigate();
