const { test, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const {
  dateOnly, sheetDate, futureSheetEvent, eventId, markdown,
  sheetDescription, loadEvents, fetchSheetEvents, createClient, sync
} = require('./index');

const now = Date.parse('2026-10-21T12:00:00Z');
beforeEach(context => context.mock.method(Date, 'now', () => now));

const event = { summary: 'Car Meet', dtstart: '2026-10-19T00:30:00+02:00',
  dtend: '2026-10-20T18:00:00+02:00', location: 'Budapest',
  url: 'https://example.com/event', description: '<b>Welcome</b>', geo: '47.5;19.0' };
const prepared = loadEvents([{ source: event }])[0];
const divider = '____________________  _____________________  ___________________';
const legacySheetId = `event-v1-${'a'.repeat(64)}`;

/** Mock the project API at its operation boundary and retain every mutation. */
function fixture(items = [], options = {}) {
  const calls = [];
  const requests = [];
  const fields = ['Start', 'End', 'Location', 'ID', 'Status'].map(name => ({
    id: name, name, dataType: ['Start', 'End'].includes(name) ? 'DATE'
      : name === 'Status' ? 'SINGLE_SELECT' : 'TEXT',
    options: ['Todo', 'Old', 'Done', 'Prepublished'].map(value =>
      ({ id: value, name: value })),
  }));
  const api = async (query, variables) => {
    const operation = query.match(/(?:query|mutation) (\w+)/)[1];
    requests.push({ query, variables });
    if (operation === 'Batch') {
      const operations = { addProjectV2DraftIssue: 'Create', updateProjectV2DraftIssue: 'Refresh',
        updateProjectV2ItemFieldValue: 'Set', clearProjectV2ItemFieldValue: 'Clear',
        deleteProjectV2Item: 'Delete' };
      const result = {};
      for (const match of query.matchAll(/(m\d+): (\w+)\(input: \$(input\d+)\)/g)) {
        const [, alias, field, variable] = match;
        calls.push({ operation: operations[field], input: variables[variable] });
        const id = options.uniqueIds ? `created-${calls.length}` : 'created';
        result[alias] = field === 'addProjectV2DraftIssue'
          ? { projectItem: { id, fullDatabaseId: String(1000 + Number(variable.slice(5))) } } : {};
      }
      return result;
    }
    calls.push({ operation, ...variables });
    const connection = nodes => ({ nodes, pageInfo: { hasNextPage: false, endCursor: null } });
    if (operation === 'Project') return { repositoryOwner: { projectV2: { id: 'project' } } };
    if (operation === 'Fields') {
      const available = fields.filter(field => field.name !== options.missing);
      return { node: { fields: connection(available) } };
    }
    if (operation === 'Items') {
      if (options.paginate && !variables.cursor) {
        return { node: { items: { nodes: [],
          pageInfo: { hasNextPage: true, endCursor: 'next' } } } };
      }
      return { node: { items: connection(items) } };
    }
    if (operation === 'Create') {
      return { addProjectV2DraftIssue: { projectItem: { id: 'created' } } };
    }
    return {};
  };
  return { api, calls, requests };
}

function item(id, status, suffix = status) {
  return { id: suffix, fullDatabaseId: '2000', eventId: { text: id }, status: { name: status },
    content: { __typename: 'DraftIssue', id: `draft-${suffix}`, body: '' } };
}

function sheetEvent(overrides = {}) {
  const value = { summary: 'Calendar Meet', dtstart: '2026-10-21',
    dtend: '2026-10-22', location: 'Budapest', url: 'https://example.com/calendar',
    comment: 'Bring a helmet.', src_id: 'sheet', ...overrides };
  return { ...value, body: sheetDescription(value) };
}

test('identity ignores accents, punctuation, spacing, times, sources and extra URLs', () => {
  const first = { ...event, summary: 'Aut\u00f3s Tal\u00e1lkoz\u00f3!' };
  const changed = { ...first, summary: 'AUTOS-talalkozo',
    dtstart: '2026-10-19T20:00:00Z', dtend: null, src_id: 'extra', url: 'https://other.test' };
  assert.equal(eventId(first), eventId(changed));
  for (const change of [{ summary: 'Other' }, { dtstart: '2026-10-20' }, { location: 'Zirc' }]) {
    assert.notEqual(eventId(first), eventId({ ...first, ...change }));
  }
  assert.equal(dateOnly(event.dtstart), '2026-10-19');
  assert.equal(dateOnly('2026-02-30'), null);
  assert.equal(dateOnly('broken'), null);
});

test('spreadsheet dates and future filtering use local calendar days', () => {
  assert.equal(sheetDate('Date(2026,9,21)'), '2026-10-21');
  assert.equal(sheetDate('Date(2026,9,21,8,30,0)'), '2026-10-21');
  assert.equal(sheetDate('Date(2026,12,21)'), null);
  assert.ok(futureSheetEvent({ dtstart: '2026-10-21' }, '2026-10-21'));
  assert.ok(futureSheetEvent({
    dtstart: '2026-10-20', dtend: '2026-10-21'
  }, '2026-10-21'));
  assert.ok(futureSheetEvent({ dtstart: '2026-10-22' }, '2026-10-21'));
  assert.ok(!futureSheetEvent({
    dtstart: '2026-10-19', dtend: '2026-10-20'
  }, '2026-10-21'));
});

test('Markdown preserves emoji, formatting and links, with URLs before description', () => {
  const text = '<p>Hello &#x1F697; &amp; <b>bold</b> <i>italic</i></p>'
    + '<a href="https://example.com/a(b)?x=1&amp;y=2">Visit</a><br>**Already Markdown**';
  const converted = markdown(text);
  assert.match(converted, /Hello \u{1F697} & \*\*bold\*\* \*italic\*/u);
  assert.match(converted, /\[Visit\]\(<https:\/\/example.com\/a\(b\)\?x=1&y=2>\)/);
  assert.match(converted, /\*\*Already Markdown\*\*/);
  assert.equal(markdown('<script>bad()</script><a href="javascript:bad()">Safe</a>'), 'Safe');
  assert.equal(markdown(null), '');
  assert.equal(markdown(42), '');
  assert.ok(prepared.body.indexOf(event.url) < prepared.body.indexOf('## Description'));
  assert.match(prepared.body, /47\.5;19\.0/);
  assert.match(prepared.body, /\*\*Src Id:\*\* source/);
});

test('merged URLs are deduplicated and placed before the description', () => {
  const urls = '<a href="https://first.test/">https://first.test/</a>\n'
    + '<a href="https://second.test/">https://second.test/</a>';
  const merged = loadEvents([{ sources: { ...event, url: '', urls } }])[0];
  for (const url of ['https://first.test/', 'https://second.test/']) {
    assert.equal(merged.body.split(url).length - 1, 1);
    assert.ok(merged.body.indexOf(url) < merged.body.indexOf('## Description'));
  }
});

test('required data fails before syncing; invalid optional end dates can be cleared', () => {
  assert.throws(() => loadEvents({}), /array/);
  assert.throws(() => loadEvents([{ source: { summary: 'Missing date' } }]), /valid start/);
  assert.equal(dateOnly(loadEvents([{ source: { ...event, dtend: 'bad' } }])[0].dtend), null);
});

test('feed import rejects duplicate Title and Start values', () => {
  const first = { ...event, location: 'Budapest' };
  const second = { ...event, location: 'Zirc' };
  assert.throws(() => loadEvents([{ source: first }, { other: second }]),
    /Duplicate feed event "Car Meet" on 2026-10-19\./);
});

test('only Google events may omit titles or start dates; malformed data still fails', () => {
  for (const missing of [undefined, null, '']) {
    for (const change of [{ summary: missing }, { dtstart: missing },
      { summary: missing, dtstart: missing }]) {
      const payload = { ...event, ...change };
      const google = loadEvents([{ google_evt: payload }])[0];
      assert.equal(google.summary, payload.summary || 'Untitled Google event');
      assert.equal(dateOnly(google.dtstart), dateOnly(payload.dtstart));
      assert.throws(() => loadEvents([{ source: payload }]), /requires a title/);
      assert.throws(() => loadEvents([{ 'source, google_evt': payload }]), /requires a title/);
    }
  }
  assert.equal(loadEvents([{ google_evt: { ...event, summary: '  ' } }])[0].summary,
    'Untitled Google event');
  for (const change of [{ summary: 42 }, { dtstart: 'bad' }, { dtstart: '2026-02-30' },
    { dtstart: '2026:12- 05' }, { dtstart: 42 }])
    assert.throws(() => loadEvents([{ google_evt: { ...event, ...change } }]), /requires a title/);
  const incomplete = loadEvents(['first', 'second'].map(name =>
    ({ google_evt: { url: `https://example.com/${name}` } })));
  assert.notEqual(incomplete[0].id, incomplete[1].id);
  assert.equal(loadEvents([{ google_evt: event }])[0].id,
    eventId({ ...event, src_id: 'google_evt' }));
});

test('syncs incomplete Google drafts without writing null dates and clears stale Start',
  async () => {
  const google = loadEvents([{ google_evt: { url: event.url } }])[0];
  const fresh = fixture();
  const report = await sync(fresh.api, 'owner', 1, [google]);
  assert.equal(report.events.length, 1);
  assert.equal(fresh.calls.find(call => call.operation === 'Create').input.title,
    'Untitled Google event');
  assert.ok(!fresh.calls.some(call => call.input?.fieldId === 'Start'));
  const current = item(google.id, 'Done');
  current.start = { date: '2026-10-19' };
  const returning = fixture([current]);
  await sync(returning.api, 'owner', 1, [google]);
  const start = returning.calls.find(call => call.input?.fieldId === 'Start');
  assert.equal(start.operation, 'Clear');
  assert.ok(!('value' in start.input));
});

test('creates feed drafts with a Project ID, Todo, and dates but no Assignees', async () => {
  const { api, calls, requests } = fixture();
  const report = await sync(api, 'owner', 1, [prepared]);
  assert.match(requests.find(({ query }) => query.includes('addProjectV2DraftIssue')).query,
    /projectItem \{ id fullDatabaseId \}/);
  assert.deepEqual(report, { events: [{ event_id: prepared.id, item_id: 'created',
      item_database_id: '1000', summary: event.summary, start: event.dtstart,
      end: '2026-10-20', location: 'Budapest',
      is_new: true, old_status: null, new_status: 'Todo' }] });
  const created = calls.find(call => call.operation === 'Create');
  assert.equal(created.input.title, event.summary);
  assert.ok(created.input.body.startsWith(
    '<!-- Ide írhatsz saját kommenteket, a vonal fölé. -->\n\n'
    + `${divider}\n\n- <https://example.com/event>`));
  assert.doesNotMatch(created.input.body, /<!-- sync-project:/);
  const updates = calls.filter(call => call.operation === 'Set');
  assert.deepEqual(updates.map(call => call.input.fieldId),
    ['ID', 'Status', 'Start', 'End', 'Location']);
  assert.deepEqual(updates[0].input.value, { text: prepared.id });
  assert.deepEqual(updates[1].input.value, { singleSelectOptionId: 'Todo' });
  assert.equal(updates[2].input.value.date, '2026-10-19');
  assert.ok(!JSON.stringify(calls).includes('assignee'));
});

function googleResponse(payload) {
  const json = JSON.stringify(payload);
  return new Response(`/*O_o*/\ngoogle.visualization.Query.setResponse(${json});\n`);
}

test('spreadsheet JSON maps every field including comments', async context => {
  const sheetUrl = 'https://docs.google.com/spreadsheets/d/'
    + '1ql2OTNJQ-6hbAz59UTB2rVH6Y6Xvm4LM9THtP5Imprw';
  const exact = 'Car Meet, "Budapest"\nAfterparty';
  const fetchMock = context.mock.method(globalThis, 'fetch', async () => googleResponse({
    status: 'ok',
    table: {
      cols: [
        { id: 'A', label: 'cat' }, { id: 'B', label: 'summary' },
        { id: 'C', label: 'dtstart' }, { id: 'D', label: 'dtend' },
        { id: 'E', label: 'location' }, { id: 'F', label: 'url' },
        { id: 'G', label: 'comment' },
      ],
      rows: [{ c: [
        { v: 'Motor' }, { v: exact }, { v: 'Date(2026,9,19)' },
        { v: 'Date(2026,9,20)' }, { v: 'Budapest' },
        { v: 'https://example.com/calendar' }, { v: '<b>Bring a helmet.</b>' },
      ] }],
    },
  }));
  const sheet = await fetchSheetEvents();
  assert.equal(sheet.length, 1);
  assert.deepEqual({
    summary: sheet[0].summary, dtstart: sheet[0].dtstart, dtend: sheet[0].dtend,
    location: sheet[0].location, url: sheet[0].url, comment: sheet[0].comment,
  }, {
    summary: exact, dtstart: '2026-10-19', dtend: '2026-10-20', location: 'Budapest',
    url: 'https://example.com/calendar', comment: '<b>Bring a helmet.</b>',
  });
  assert.equal(fetchMock.mock.calls[0].arguments[0],
    `${sheetUrl}/gviz/tq?tqx=out:json;version=0.6&headers=1&sheet=events`);
  const generated = sheet[0].body.split(`${divider}\n\n`)[1];
  assert.match(generated, /^### .*előzetes esemény/);
  assert.ok(generated.indexOf(`Forrás: https://example.com/calendar`)
    < generated.indexOf('**Bring a helmet.**'));
});

test('spreadsheet JSON rejects errors rather than treating them as no matches',
  async context => {
    context.mock.method(globalThis, 'fetch', async () => new Response(null, { status: 403 }));
    await assert.rejects(fetchSheetEvents(), /HTTP 403/);
    globalThis.fetch = async () => googleResponse({
      status: 'error', errors: [{ message: 'Access denied' }],
    });
    await assert.rejects(fetchSheetEvents(), /Access denied/);
    globalThis.fetch = async () => googleResponse({
      status: 'ok', table: { cols: [{ label: 'dtstart' }], rows: [] },
    });
    await assert.rejects(fetchSheetEvents(), /missing the summary column/);
  });

test('spreadsheet import rejects identical summary and start dates before filtering',
  async context => {
    context.mock.method(globalThis, 'fetch', async () => googleResponse({
      status: 'ok',
      table: {
        cols: [
          { label: 'cat' }, { label: 'summary' }, { label: 'dtstart' },
          { label: 'dtend' }, { label: 'location' }, { label: 'url' },
          { label: 'comment' },
        ],
        rows: [
          { c: [null, { v: 'Autós Találkozó' }, { v: 'Date(2026,9,19)' }] },
          { c: [null, { v: 'Autós Találkozó' }, { v: 'Date(2026,9,26)' }] },
          { c: [null, { v: 'AUTOS-talalkozo!' }, { v: 'Date(2026,9,19)' }] },
          { c: [null, { v: 'Autós Találkozó' }, { v: 'Date(2026,9,19)' }] },
        ],
      },
    }));
    await assert.rejects(fetchSheetEvents(),
      /Duplicate spreadsheet event "Autós Találkozó" on 2026-10-19\./);
  });

test('spreadsheet matches are exact and preserve Done', async () => {
  const [matched] = loadEvents([{ source: event }]);
  const unmatched = loadEvents([{
    source: { ...event, summary: event.summary.toLowerCase() }
  }])[0];
  const notes = 'Organizer contacted.  \r\n\r\n';
  const current = item(prepared.id, 'Done');
  current.content.title = prepared.summary;
  current.content.body = notes + prepared.body;
  current.start = { date: dateOnly(event.dtstart) };
  current.end = { date: dateOnly(event.dtend) };
  current.location = { text: event.location };
  const sheet = sheetEvent({ summary: event.summary, dtstart: dateOnly(event.dtstart) });
  const { api, calls, requests } = fixture([current]);
  const matchedReport = await sync(api, 'owner', 1, [matched], [sheet]);
  const writes = calls.filter(call => call.input);
  assert.deepEqual(writes.map(call => call.operation), ['Refresh']);
  assert.ok(writes[0].input.body.startsWith(notes));
  assert.match(writes[0].input.body, /előzetes esemény/);
  assert.ok(!calls.some(call => call.input?.fieldId === 'Status'));
  assert.equal(matchedReport.events[0].old_status, 'Done');
  assert.equal(matchedReport.events[0].new_status, 'Done');
  assert.ok(!requests.some(request => request.query.includes('Calendar Link')));
  const exact = fixture();
  const report = await sync(exact.api, 'owner', 1, [unmatched], [sheet]);
  assert.equal(report.events[0].new_status, 'Todo');
});

test('sheet-only drafts include notes, source, comment and Prepublished status', async () => {
  const sheet = sheetEvent();
  const { api, calls } = fixture();
  const report = await sync(api, 'owner', 1, [], [sheet]);
  assert.deepEqual(report, { events: [] });
  const created = calls.find(call => call.operation === 'Create');
  const generated = created.input.body.split(`${divider}\n\n`)[1];
  assert.match(generated, /előzetes esemény/);
  assert.ok(generated.indexOf('Forrás: https://example.com/calendar')
    < generated.indexOf('Bring a helmet.'));
  assert.doesNotMatch(generated, /<!-- sync-project:/);
  const statuses = calls.filter(call => call.input?.fieldId === 'Status');
  assert.deepEqual(statuses.map(call => call.input.value),
    [{ singleSelectOptionId: 'Prepublished' }]);
  assert.ok(!calls.some(call => call.input?.fieldId === 'ID'));
  assert.ok(!calls.some(call => call.input?.fieldId === 'Calendar Link'));
});

test('a later feed event keeps an existing sheet ID and syncs non-ID fields', async () => {
  const sheet = sheetEvent({
    summary: event.summary, dtstart: dateOnly(event.dtstart),
    location: 'Old venue', url: 'https://example.com/old-source',
  });
  const current = item(legacySheetId, 'Prepublished');
  current.content.title = sheet.summary;
  current.content.body = sheet.body;
  current.start = { date: sheet.dtstart };
  current.end = { date: sheet.dtend };
  current.location = { text: sheet.location };
  const { api, calls } = fixture([current]);
  const report = await sync(api, 'owner', 1, [prepared], [sheet]);
  assert.ok(!calls.some(call => call.operation === 'Create'));
  assert.ok(!calls.some(call => call.input?.fieldId === 'ID'));
  assert.doesNotMatch(calls.find(call => call.operation === 'Refresh').input.body,
    /<!-- sync-project:/);
  assert.match(calls.find(call => call.operation === 'Refresh').input.body,
    /https:\/\/example\.com\/event/);
  assert.deepEqual(calls.find(call => call.input?.fieldId === 'Location').input.value,
    { text: event.location });
  assert.ok(!calls.some(call => call.input?.fieldId === 'Status'));
  assert.equal(report.events[0].event_id, legacySheetId);
  assert.equal(report.events[0].is_new, false);
  assert.equal(report.events[0].new_status, 'Prepublished');
});

test('a dated feed event matches only the same-title sheet row on its date',
  async () => {
    const first = sheetEvent({
      summary: event.summary, dtstart: dateOnly(event.dtstart),
      url: 'https://example.com/first',
    });
    const second = sheetEvent({
      summary: event.summary, dtstart: '2026-10-22',
      url: 'https://example.com/second',
    });
    const { api, calls } = fixture([], { uniqueIds: true });
    const report = await sync(api, 'owner', 1, [prepared], [first, second]);
    const [feedCreated, sheetCreated] = calls.filter(call => call.operation === 'Create');
    assert.doesNotMatch(feedCreated.input.body, /<!-- sync-project:/);
    assert.match(feedCreated.input.body, /előzetes esemény/);
    assert.match(sheetCreated.input.body, /Forrás: https:\/\/example\.com\/second/);
    assert.deepEqual(calls.filter(call => call.input?.fieldId === 'Start')
      .map(call => call.input.value.date), [first.dtstart, second.dtstart]);
    assert.equal(report.events.length, 1);
    assert.equal(report.events[0].event_id, prepared.id);
    assert.deepEqual(calls.filter(call => call.input?.fieldId === 'ID')
      .map(call => [call.input.itemId, call.input.value.text]),
    [[report.events[0].item_id, prepared.id]]);
    assert.equal(report.events[0].new_status, 'Prepublished');
  });

test('a sheet-matched feed draft gets the feed ID, Prepublished status, and sheet notice',
  async () => {
  const sheet = sheetEvent({
    summary: event.summary, dtstart: dateOnly(event.dtstart),
  });
  const { api, calls } = fixture();
  const report = await sync(api, 'owner', 1, [prepared], [sheet]);
  const body = calls.find(call => call.operation === 'Create').input.body;
  assert.match(body, /előzetes esemény.*\[a táblázatban\]/);
  assert.doesNotMatch(body, /<!-- sync-project:/);
  assert.deepEqual(calls.filter(call => ['ID', 'Status'].includes(call.input?.fieldId))
    .map(call => [call.input.itemId, call.input.fieldId, call.input.value]), [
    ['created', 'ID', { text: prepared.id }],
    ['created', 'Status', { singleSelectOptionId: 'Prepublished' }],
  ]);
  assert.equal(report.events[0].event_id, prepared.id);
  assert.equal(report.events[0].new_status, 'Prepublished');
});

test('a unique title does not match a sheet row with a different Start', async () => {
  const sheet = sheetEvent({ summary: event.summary, dtstart: '2026-10-22' });
  const { api, calls } = fixture([], { uniqueIds: true });
  const report = await sync(api, 'owner', 1, [prepared], [sheet]);
  assert.deepEqual(calls.filter(call => call.input?.fieldId === 'Start')
    .map(call => call.input.value.date), [dateOnly(event.dtstart), sheet.dtstart]);
  assert.deepEqual(report.events.map(entry => entry.new_status), ['Todo']);
});

test('sheet-only edits preserve notes and stay out of reports', async () => {
  const previous = sheetEvent();
  const current = item(null, 'Prepublished');
  current.content.title = previous.summary;
  current.start = { date: previous.dtstart };
  current.end = { date: previous.dtend };
  current.location = { text: previous.location };
  current.content.body = `Organizer contacted.\n\n${previous.body}`;
  const changed = sheetEvent({
    location: 'Zirc', url: 'https://example.com/updated',
    comment: 'New comment.', dtend: null,
  });
  const { api, calls } = fixture([current]);
  const report = await sync(api, 'owner', 1, [], [changed]);
  assert.deepEqual(report, { events: [] });
  const refresh = calls.find(call => call.operation === 'Refresh');
  assert.ok(refresh.input.body.startsWith('Organizer contacted.\n\n'));
  assert.match(refresh.input.body, /New comment/);
  assert.match(refresh.input.body, /Forrás: https:\/\/example\.com\/updated/);
  assert.deepEqual(calls.find(call => call.input?.fieldId === 'Location').input.value,
    { text: 'Zirc' });
  assert.ok(!calls.some(call => call.operation === 'Create'));
});

test('only future spreadsheet events are synchronized', async () => {
  const past = sheetEvent({
    summary: 'Past', dtstart: '2026-10-19', dtend: '2026-10-20',
    url: 'https://example.com/past',
  });
  const ongoing = sheetEvent({
    summary: 'Ongoing', dtstart: '2026-10-19', dtend: '2026-10-21',
    url: 'https://example.com/ongoing',
  });
  const future = sheetEvent({
    summary: 'Future', dtstart: '2026-10-22', dtend: null,
    url: 'https://example.com/future',
  });
  const { api, calls } = fixture([], { uniqueIds: true });
  await sync(api, 'owner', 1, [], [past, ongoing, future]);
  assert.deepEqual(calls.filter(call => call.operation === 'Create')
    .map(call => call.input.title), ['Ongoing', 'Future']);
});

test('handles returning and absent statuses', async () => {
  const doneEvent = { ...event, summary: 'Done event' };
  const done = { ...prepared, ...doneEvent, id: eventId(doneEvent) };
  const absent = eventId({ ...event, summary: 'Absent' });
  const absentDone = eventId({ ...event, summary: 'Absent done' });
  const absentPrepublished = eventId({ ...event, summary: 'Absent prepublished' });
  const { api, calls } = fixture([item(prepared.id, 'Old'), item(done.id, 'Done'),
    item(absent, 'Todo'), item(absentDone, 'Done', 'absent-done'),
    item(absentPrepublished, 'Prepublished', 'absent-prepublished')], { paginate: true });
  const report = await sync(api, 'owner', 1, [prepared, done]);
  assert.ok(report.events.every(change => !change.is_new));
  assert.deepEqual(report.events.map(change =>
    [change.is_new, change.old_status, change.new_status]),
  [[false, 'Old', 'Todo'], [false, 'Done', 'Done']]);
  assert.ok(!report.events.some(change => change.event_id === absent));
  assert.equal(calls.filter(call => call.operation === 'Items').length, 2);
  assert.equal(calls.filter(call => call.operation === 'Refresh').length, 2);
  assert.equal(calls.filter(call => call.operation === 'Create').length, 0);
  const statuses = calls.filter(call => call.input?.fieldId === 'Status');
  const transitions = statuses.map(call =>
    [call.input.itemId, call.input.value.singleSelectOptionId]);
  assert.deepEqual(transitions, [
    ['Old', 'Todo'],
    ['Todo', 'Old'],
    ['absent-prepublished', 'Done'],
  ]);
});

test('a markerless Prepublished draft becomes Done even if the feed still matches', async () => {
  const current = item(null, 'Prepublished');
  current.content.title = prepared.summary;
  current.start = { date: dateOnly(prepared.dtstart) };
  const { api, calls } = fixture([current]);
  const { events } = await sync(api, 'owner', 1, [prepared]);
  assert.deepEqual(events.map(entry => [entry.item_id, entry.old_status, entry.new_status]),
    [[current.id, 'Prepublished', 'Done']]);
  assert.deepEqual(calls.filter(call => call.input?.fieldId === 'Status')
    .map(call => [call.input.itemId, call.input.value.singleSelectOptionId]),
  [[current.id, 'Done']]);
});

test('recovers a partial draft, sets Todo and clears missing optional fields', async () => {
  for (const id of [null, prepared.id]) {
    const draft = item(id, null, 'unfinished');
    draft.content.title = prepared.summary;
    draft.content.body = prepared.body;
    draft.end = { date: '2026-10-20' };
    draft.location = { text: 'Budapest' };
    const { api, calls } = fixture([draft]);
    const report = await sync(api, 'owner', 1,
      [{ ...prepared, dtend: 'invalid', location: '' }]);
    assert.equal(report.events[0].is_new, false);
    assert.equal(report.events[0].old_status, null);
    assert.equal(report.events[0].new_status, 'Todo');
    assert.equal(report.events[0].event_id, prepared.id);
    assert.ok(!calls.some(call => call.operation === 'Create'));
    assert.deepEqual(calls.filter(call => call.input?.fieldId === 'ID')
      .map(call => call.input.value.text), id ? [] : [prepared.id]);
    const cleared = calls.filter(call => call.operation === 'Clear');
    assert.deepEqual(cleared.map(call => call.input.fieldId), ['End', 'Location']);
    assert.deepEqual(calls.find(call => call.input?.fieldId === 'Status').input.value,
      { singleSelectOptionId: 'Todo' });
  }
});

test('ignores unrelated issues and drafts and fails on missing project fields before mutations',
  async () => {
    const unrelated = item('manual-id', 'Todo');
    const untagged = item(null, 'Todo', 'manual-draft');
    untagged.content.title = 'Manually created draft';
    const issue = item(prepared.id, 'Todo', 'issue');
    issue.content.__typename = 'Issue';
    const { api, calls } = fixture([unrelated, untagged, issue]);
    await sync(api, 'owner', 1, []);
    assert.ok(!calls.some(call => call.input));
    for (const [name, type] of [['End', 'DATE'], ['Status', 'SINGLE_SELECT']]) {
      const missing = fixture([], { missing: name });
      await assert.rejects(sync(missing.api, 'owner', 1, []),
        new RegExp(`${name} with type ${type}`));
      assert.ok(!missing.calls.some(call => call.input));
    }
  });

test('GraphQL transport reports HTTP and GraphQL errors', async context => {
  const client = createClient('test');
  context.mock.method(globalThis, 'fetch', async () => ({ ok: false, status: 403 }));
  await assert.rejects(client('query {}', {}), /HTTP 403/);
  globalThis.fetch = async () => ({ ok: true, json: async () => ({ errors: ['denied'] }) });
  await assert.rejects(client('query {}', {}), /denied/);
});

test('19 new events need nine requests, with at most 20 mutations per request', async () => {
  const events = loadEvents(Array.from({ length: 19 }, (_, index) =>
    ({ source: { ...event, summary: `Meet ${index}` } })));
  const { api, requests } = fixture([], { uniqueIds: true });
  const report = await sync(api, 'owner', 1, events);
  assert.equal(report.events.length, 19);
  assert.equal(new Set(report.events.map(change => change.item_id)).size, 19);
  assert.equal(requests.length, 9);
  for (const request of requests.filter(request => request.query.includes('mutation Batch'))) {
    assert.ok(Object.keys(request.variables).length <= 20);
    for (const key of Object.keys(request.variables))
      assert.ok(request.query.includes(`$${key}:`));
  }
});

test('an unchanged feed with notes needs only three reads and retains its report', async () => {
  const current = item(prepared.id, 'Done');
  current.content.title = prepared.summary;
  current.content.body = `Manual note\n\n${prepared.body}`;
  current.start = { date: dateOnly(event.dtstart) };
  current.end = { date: dateOnly(event.dtend) };
  current.location = { text: event.location };
  const { api, calls, requests } = fixture([current]);
  const report = await sync(api, 'owner', 1, [prepared]);
  assert.equal(requests.length, 3);
  assert.ok(!calls.some(call => call.input));
  assert.equal(report.events[0].new_status, 'Done');
});

test('refresh replaces generated details while preserving notes and their whitespace', async () => {
  const current = item(prepared.id, 'Done');
  const unspacedRule = divider.replaceAll(' ', '');
  const notes = `## Review\r\n\r\nAsk the organizer.  \r\n\r\n${unspacedRule}\r\n\r\n`;
  const boundary = prepared.body.indexOf(divider);
  current.content.body = notes + prepared.body.slice(boundary).replace(/\n/g, '\r\n');
  const [updated] = loadEvents([{ source: {
    ...event, summary: 'Car Meet!', description: 'New details'
  } }]);
  const { api, calls } = fixture([current]);
  await sync(api, 'owner', 1, [updated]);
  assert.deepEqual(calls.find(call => call.operation === 'Refresh').input, {
    draftIssueId: current.content.id,
    title: 'Car Meet!',
    body: notes + updated.body.slice(boundary),
  });
});

test('an existing draft without a notes divider gets an empty notes section', async () => {
  const current = item(prepared.id, 'Done');
  current.content.title = prepared.summary;
  current.content.body = prepared.body.slice(prepared.body.indexOf('- <'));
  const { api, calls } = fixture([current]);
  await sync(api, 'owner', 1, [prepared]);
  assert.equal(calls.find(call => call.operation === 'Refresh').input.body, prepared.body);
});

test('a changed end date writes only that field', async () => {
  const current = item(prepared.id, 'Done');
  current.content = { ...current.content, title: prepared.summary, body: prepared.body };
  current.start = { date: dateOnly(event.dtstart) };
  current.end = { date: '2026-10-21' };
  current.location = { text: event.location };
  const { api, calls, requests } = fixture([current]);
  await sync(api, 'owner', 1, [prepared]);
  const writes = calls.filter(call => call.input);
  assert.equal(requests.length, 4);
  assert.equal(writes.length, 1);
  assert.equal(writes[0].input.fieldId, 'End');
  assert.deepEqual(writes[0].input.value, { date: '2026-10-20' });
});

test('creation batches retain project item IDs across batch boundaries', async () => {
  const events = loadEvents(Array.from({ length: 21 }, (_, index) =>
    ({ source: { ...event, summary: `Meet ${index}` } })));
  const { api, calls } = fixture([], { uniqueIds: true });
  const report = await sync(api, 'owner', 1, events);
  assert.equal(new Set(report.events.map(change => change.item_id)).size, 21);
  assert.deepEqual(calls.filter(call => call.input?.fieldId === 'ID')
    .map(call => [call.input.itemId, call.input.value.text]),
  report.events.map(entry => [entry.item_id, entry.event_id]));
});

test('a failed batch stops the sync instead of reporting partial success', async () => {
  const { api } = fixture();
  let writes = 0;
  const failing = (query, variables) => {
    if (query.includes('mutation Batch') && ++writes === 2)
      throw new Error('partial GraphQL failure');
    return api(query, variables);
  };
  await assert.rejects(sync(failing, 'owner', 1, [prepared]), /partial GraphQL failure/);
});

test('deletes expired managed drafts of every status, preferring End over Start', async () => {
  const cases = [
    ['old-todo', 'Todo', '2026-09-01', '2026-10-06'],
    ['old-done', 'Done', '2026-09-01', '2026-10-07'],
    ['old-old', 'Old', '2026-10-07', null],
    ['recent-end', 'Done', '2026-09-01', '2026-10-08'],
    ['recent-start', 'Done', '2026-10-08', null],
    ['missing-dates', 'Done', null, null],
    ['invalid-end', 'Done', '2026-10-07', 'invalid'],
  ];
  const items = cases.map(([summary, status, start, end]) => ({
    ...item(eventId({ ...event, summary }), status, summary),
    start: start ? { date: start } : null,
    end: end ? { date: end } : null,
  }));
  const { api, calls, requests } = fixture(items, { paginate: true });
  assert.deepEqual(await sync(api, 'owner', 1, []), { events: [] });
  assert.deepEqual(calls.filter(call => call.operation === 'Delete').map(call => call.input),
    ['old-todo', 'old-done', 'old-old', 'invalid-end'].map(itemId =>
      ({ projectId: 'project', itemId })));
  assert.ok(!calls.some(call => ['Refresh', 'Create'].includes(call.operation)));
  const deletion = requests.find(request => request.query.includes('deleteProjectV2Item'));
  assert.match(deletion.query, /DeleteProjectV2ItemInput!/);
  assert.match(deletion.query, /deletedItemId/);
});

test('expired existing items are deleted and recreated for matching future feed events',
  async () => {
  const current = item(prepared.id, 'Done');
  current.start = { date: '2026-10-19' };
  current.end = { date: '2026-10-01' };
  const { api, calls, requests } = fixture([current]);
  const report = await sync(api, 'owner', 1, [prepared]);
  assert.deepEqual(calls.filter(call => call.input).slice(0, 2).map(call => call.operation),
    ['Delete', 'Create']);
  assert.ok(!calls.some(call => call.operation === 'Refresh'));
  const batch = requests.find(request => request.query.includes('mutation Batch'));
  assert.match(batch.query, /deleteProjectV2Item/);
  assert.match(batch.query, /addProjectV2DraftIssue/);
  assert.equal(report.events[0].item_id, 'created');
  assert.equal(report.events[0].is_new, true);
});

test('mixed deletion and creation batches retain project item IDs across batch boundaries',
  async () => {
  const stale = Array.from({ length: 21 }, (_, index) => ({
    ...item(eventId({ ...event, summary: `Stale ${index}` }), 'Done', `stale-${index}`),
    end: { date: '2026-09-01' },
  }));
  const events = loadEvents(Array.from({ length: 21 }, (_, index) =>
    ({ source: { ...event, summary: `Future ${index}` } })));
  const { api, calls, requests } = fixture(stale, { uniqueIds: true });
  const report = await sync(api, 'owner', 1, events);
  assert.equal(calls.filter(call => call.operation === 'Delete').length, 21);
  const creations = calls.filter(call => call.operation === 'Create');
  assert.equal(creations.length, 21);
  assert.deepEqual(report.events.map(change => change.item_id),
    creations.map(call => `created-${calls.indexOf(call) + 1}`));
  const batches = requests.filter(request => request.query.includes('mutation Batch'));
  assert.match(batches[1].query, /deleteProjectV2Item/);
  assert.match(batches[1].query, /addProjectV2DraftIssue/);
  assert.ok(batches.every(request => Object.keys(request.variables).length <= 20));
});

test('cleanup deletes expired manual drafts but leaves archived items and issues untouched',
  async () => {
  const archived = { ...item(prepared.id, 'Done', 'archived'), isArchived: true };
  const unrelated = item('manual-id', 'Todo');
  const issue = item(prepared.id, 'Todo', 'issue');
  issue.content.__typename = 'Issue';
  for (const value of [archived, unrelated, issue])
    value.end = { date: '2026-09-01' };
  const { api, calls } = fixture([archived, unrelated, issue]);
  await sync(api, 'owner', 1, []);
  assert.deepEqual(calls.filter(call => call.operation === 'Delete').map(
    call => call.input.itemId
  ), [unrelated.id]);
});

test('an existing Title and Start item keeps its assigned ID', async () => {
  const assigned = eventId({ ...event, summary: 'Assigned ID' });
  const current = item(assigned, 'Done');
  current.content.title = event.summary;
  current.content.body = prepared.body;
  current.start = { date: dateOnly(event.dtstart) };
  current.end = { date: dateOnly(event.dtend) };
  current.location = { text: event.location };
  const { api, calls } = fixture([current]);
  const report = await sync(api, 'owner', 1, [prepared]);
  const idWrites = calls.filter(call => call.input?.fieldId === 'ID');
  assert.deepEqual(idWrites, []);
  assert.ok(!calls.some(call => call.operation === 'Create'));
  assert.equal(report.events[0].event_id, assigned);
});

test('feed ID overrides run before Title and Start matching', async () => {
  const [first, second] = loadEvents(['2026-10-22', '2026-10-29'].map(dtstart =>
    ({ source: { ...event, dtstart } })));
  const current = item(second.id, 'Todo', 'saved');
  current.content.title = first.summary;
  current.start = { date: first.dtstart };
  const { api } = fixture([current]);
  const { events } = await sync(api, 'owner', 1, [first, second]);
  assert.deepEqual(events.map(entry => [entry.item_id, entry.is_new]),
    [['created', true], [current.id, false]]);
});

test('ignores body-only feed IDs for matching and field updates', async () => {
  const current = item(null, 'Todo', 'marker-only');
  current.content.title = 'Previous title';
  current.content.body = `My notes.\n\n${prepared.body}\n<!-- sync-project:${prepared.id} -->`;
  const { api, calls } = fixture([current]);
  const report = await sync(api, 'owner', 1, [prepared]);
  assert.deepEqual(report.events.map(entry => [entry.item_id, entry.event_id, entry.is_new]),
    [['created', prepared.id, true]]);
  assert.deepEqual(calls.filter(call => call.input?.fieldId === 'ID')
    .map(call => [call.input.itemId, call.input.value.text]), [['created', prepared.id]]);
  assert.ok(!calls.some(call => call.input?.itemId === current.id ||
    call.input?.draftIssueId === current.content.id));
});

test('a changed feed location reuses the existing Title and Start item without migration',
  async () => {
    const current = item(prepared.id, 'Todo');
    current.content.title = prepared.summary;
    current.content.body = prepared.body;
    current.start = { date: dateOnly(event.dtstart) };
    current.end = { date: dateOnly(event.dtend) };
    current.location = { text: event.location };
    const changed = loadEvents([{
      other: { ...event, location: 'Zirc' }
    }])[0];
    const { api, calls } = fixture([current]);
    const report = await sync(api, 'owner', 1, [changed]);
    assert.ok(!calls.some(call => call.operation === 'Create'));
    assert.ok(!calls.some(call => call.input?.fieldId === 'ID'));
    assert.deepEqual(calls.find(call => call.input?.fieldId === 'Location').input.value,
      { text: 'Zirc' });
    assert.equal(report.events[0].event_id, prepared.id);
  });

test('sync rejects duplicate existing project Title and Start values', async () => {
  const first = item(prepared.id, 'Todo', 'first');
  first.content.title = event.summary;
  first.start = { date: dateOnly(event.dtstart) };
  const second = item(eventId({ ...event, location: 'Zirc' }), 'Todo', 'second');
  second.content.title = event.summary;
  second.start = { date: dateOnly(event.dtstart) };
  const { api, calls } = fixture([first, second]);
  await assert.rejects(sync(api, 'owner', 1, []),
    /Duplicate project feed event "Car Meet" on 2026-10-19\./);
  assert.ok(!calls.some(call => call.input));
});

test('sheet-only events match existing Title and Start with no ID or a different ID',
  async () => {
    const sheet = sheetEvent({ summary: event.summary, dtstart: dateOnly(event.dtstart) });
    const withoutId = item(null, 'In Progress', 'without-id');
    withoutId.eventId = null;
    withoutId.content.title = event.summary;
    withoutId.start = { date: dateOnly(event.dtstart) };
    const differentId = item(
      eventId({ ...event, location: 'Elsewhere' }), 'In Progress', 'different-id');
    differentId.content.title = 'Other event';
    differentId.start = { date: '2026-10-22' };
    const { api, calls } = fixture([withoutId, differentId]);
    await sync(api, 'owner', 1, [], [sheet]);
    assert.ok(!calls.some(call => call.operation === 'Create'));
    assert.ok(!calls.some(call => call.input?.fieldId === 'ID'));
    const refresh = calls.find(call => call.operation === 'Refresh' &&
      call.input.draftIssueId === withoutId.content.id);
    assert.match(refresh.input.body, /előzetes esemény/);
    assert.doesNotMatch(refresh.input.body, /<!-- sync-project:/);
    assert.deepEqual(calls.filter(call => call.input?.fieldId === 'Status')
      .map(call => [call.input.itemId, call.input.value.singleSelectOptionId]),
    [['without-id', 'Prepublished']]);
  });

test('sheet-only events reuse an existing different-ID item by Title and Start',
  async () => {
    const sheet = sheetEvent({ summary: event.summary, dtstart: dateOnly(event.dtstart) });
    const current = item(eventId({ ...event, location: 'Elsewhere' }), 'In Progress');
    current.content.title = event.summary;
    current.start = { date: dateOnly(event.dtstart) };
    current.content.body = '';
    const { api, calls } = fixture([current]);
    await sync(api, 'owner', 1, [], [sheet]);
    assert.ok(!calls.some(call => call.operation === 'Create'));
    assert.ok(!calls.some(call => call.input?.fieldId === 'ID'));
    assert.equal(calls.find(call => call.input?.fieldId === 'Status').input.itemId,
      current.id);
  });

test('a legacy sheet marker alone does not make an unmatched Todo draft managed', async () => {
  const sheet = sheetEvent();
  const wrongDate = item(null, 'Todo', 'wrong-date');
  wrongDate.content.title = sheet.summary;
  wrongDate.content.body = `${sheetDescription(sheet)}\n<!-- sync-project:sheet-v1 -->`;
  wrongDate.start = { date: '2026-10-29' };
  const exact = item(null, 'Todo', 'exact');
  exact.content.title = sheet.summary;
  exact.start = { date: sheet.dtstart };
  const { api, calls } = fixture([wrongDate, exact]);
  await sync(api, 'owner', 1, [], [sheet]);
  assert.ok(!calls.some(call => call.operation === 'Create'));
  assert.deepEqual(calls.filter(call => call.input?.fieldId === 'Status')
    .map(call => [call.input.itemId, call.input.value.singleSelectOptionId]),
  [['exact', 'Prepublished']]);
});

  test('a uniquely titled undated draft is reconciled with a dated sheet event', async () => {
    const sheet = sheetEvent({ summary: event.summary, dtstart: dateOnly(event.dtstart) });
    const current = item(null, 'Todo', 'undated');
    current.eventId = null;
    current.content.title = event.summary;
    const { api, calls } = fixture([current]);
    await sync(api, 'owner', 1, [], [sheet]);
    assert.ok(!calls.some(call => call.operation === 'Create'));
    assert.ok(!calls.some(call => call.input?.fieldId === 'ID'));
    assert.deepEqual(calls.find(call => call.input?.fieldId === 'Start').input.value,
      { date: dateOnly(event.dtstart) });
    assert.deepEqual(calls.find(call => call.input?.fieldId === 'Status').input.value,
      { singleSelectOptionId: 'Prepublished' });
  });

test('one undated manual draft represents all same-title sheet rows across syncs', async () => {
  const summary = 'Balaton Park Circuit Pályanap';
  const current = item(null, 'Todo', 'undated');
  current.eventId = null;
  current.content.title = summary;
  current.content.body = `My notes.\n\n${divider}\n\n`;
  const sheet = ['2026-10-21', '2026-10-28', '2026-11-04'].map(dtstart =>
    sheetEvent({ summary, dtstart, dtend: null, comment: `Comment for ${dtstart}` }));
  const { api, calls } = fixture([current]);
  assert.deepEqual(await sync(api, 'owner', 1, [], sheet), { events: [] });
  const writes = calls.filter(call => call.input);
  assert.deepEqual(writes.map(call => call.operation), ['Refresh', 'Set']);
  const [{ input: refresh }, { input: status }] = writes;
  assert.equal(refresh.draftIssueId, current.content.id);
  assert.ok(refresh.body.startsWith(`My notes.\n\n${divider}\n\n`));
  assert.doesNotMatch(refresh.body, /<!-- sync-project:/);
  for (const row of sheet)
    assert.ok(refresh.body.includes(row.comment));
  assert.equal(status.itemId, current.id);
  assert.equal(status.fieldId, 'Status');
  assert.deepEqual(status.value, { singleSelectOptionId: 'Prepublished' });

  current.content.body = refresh.body;
  current.status.name = 'Prepublished';
  const next = fixture([current]);
  await sync(next.api, 'owner', 1, [], sheet.toReversed());
  assert.ok(!next.calls.some(call => call.input));

  const absent = fixture([current]);
  await sync(absent.api, 'owner', 1, [], []);
  assert.deepEqual(absent.calls.filter(call => call.input?.fieldId === 'Status')
    .map(call => [call.input.itemId, call.input.value.singleSelectOptionId]),
  [[current.id, 'Done']]);
});

test('exact dated draft matches take precedence over an undated draft for sheet rows', async () => {
  const first = sheetEvent({ comment: 'Dated occurrence' });
  const second = sheetEvent({
    dtstart: '2026-10-28', dtend: null, comment: 'Undated fallback occurrence',
  });
  const undated = item(null, 'Todo', 'undated');
  undated.content.title = first.summary;
  const dated = item(null, 'Todo', 'dated');
  dated.content.title = first.summary;
  dated.start = { date: first.dtstart };
  const { api, calls } = fixture([undated, dated]);
  await sync(api, 'owner', 1, [], [second, first]);
  assert.ok(!calls.some(call => call.operation === 'Create' || call.input?.fieldId === 'Start'));
  const bodies = new Map(calls.filter(call => call.operation === 'Refresh')
    .map(call => [call.input.draftIssueId, call.input.body]));
  assert.match(bodies.get(dated.content.id), /Dated occurrence/);
  assert.doesNotMatch(bodies.get(dated.content.id), /Undated fallback occurrence/);
  assert.match(bodies.get(undated.content.id), /Undated fallback occurrence/);
  assert.doesNotMatch(bodies.get(undated.content.id), /Dated occurrence/);
});

  test('one undated feed item matches multiple same-title sheet events', async () => {
    const first = sheetEvent({ summary: event.summary, dtstart: '2026-10-21' });
    const second = sheetEvent({ summary: event.summary, dtstart: '2026-10-22' });
    const undated = loadEvents([{
      google_evt: { url: event.url, summary: event.summary }
    }])[0];
    const current = item(null, 'Todo', 'undated');
    current.eventId = null;
    current.content.title = event.summary;
    const { api, calls } = fixture([current]);
    await sync(api, 'owner', 1, [undated], [first, second]);
    assert.equal(calls.filter(call => call.operation === 'Create').length, 0);
    assert.ok(!calls.some(call => call.input?.fieldId === 'Start'));
    assert.deepEqual(calls.find(call =>
      call.input?.fieldId === 'Status' && call.input.itemId === current.id).input.value,
    { singleSelectOptionId: 'Prepublished' });
  });

  test('a dated Project draft gets its exact sheet row before an undated feed draft', async () => {
    const undated = loadEvents([{
      google_evt: { url: event.url, summary: event.summary }
    }])[0];
    const exact = sheetEvent({ summary: event.summary, dtstart: dateOnly(event.dtstart),
      comment: 'Exact dated sheet row' });
    const remaining = sheetEvent({ summary: event.summary, dtstart: '2026-10-28', dtend: null });
    const dated = item(eventId({ ...event, location: 'Elsewhere' }), 'Done', 'dated');
    dated.content.title = event.summary;
    dated.start = { date: exact.dtstart };
    const legacy = item(null, 'Todo', 'undated');
    legacy.eventId = null;
    legacy.content.title = event.summary;
    const { api, calls } = fixture([dated, legacy]);
    const { events } = await sync(api, 'owner', 1, [undated], [remaining, exact]);
    assert.ok(!calls.some(call => call.operation === 'Create'));
    assert.deepEqual(calls.filter(call => call.input?.fieldId === 'ID')
      .map(call => [call.input.itemId, call.input.value.text]), [[legacy.id, undated.id]]);
    assert.ok(!calls.some(call => call.input?.fieldId === 'Start'));
    assert.deepEqual(events.map(entry => [entry.item_id, entry.is_new, entry.new_status]),
      [[legacy.id, false, 'Prepublished']]);
    const datedBody = calls.find(call => call.operation === 'Refresh' &&
      call.input.draftIssueId === dated.content.id).input.body;
    assert.match(datedBody, /Exact dated sheet row/);
  });

  test('only same-title feed occurrences with a matching sheet Start are Prepublished', async () => {
    const first = loadEvents([{ first: { ...event, dtstart: '2026-10-21' } }])[0];
    const second = loadEvents([{ second: { ...event, dtstart: '2026-10-22' } }])[0];
    const firstSheet = sheetEvent({ summary: event.summary, dtstart: '2026-10-21' });
    const { api, calls } = fixture([], { uniqueIds: true });
    const report = await sync(
      api, 'owner', 1, [first, second], [firstSheet]);
    assert.equal(calls.filter(call => call.operation === 'Create').length, 2);
    assert.deepEqual(report.events.map(value => value.event_id), [first.id, second.id]);
    assert.deepEqual(report.events.map(value => value.new_status), ['Prepublished', 'Todo']);
  });

test('expired drafts without managed markers are deleted even without titles', async () => {
  const titled = item(null, 'Done', 'titled');
  titled.eventId = null;
  titled.start = { date: '2026-10-01' };
  titled.content.title = 'Expired manual event';
  const untitled = item(null, 'Todo', 'untitled');
  untitled.eventId = null;
  untitled.start = { date: '2026-10-01' };
  const { api, calls } = fixture([titled, untitled]);
  await sync(api, 'owner', 1, []);
  assert.deepEqual(calls.filter(call => call.operation === 'Delete').map(
    call => call.input.itemId
  ), [titled.id, untitled.id]);
});

test('expired drafts with duplicate IDs and Title and Start are deleted without matching',
  async () => {
    const first = item(prepared.id, 'Done', 'first');
    first.content.title = event.summary;
    first.start = { date: dateOnly(event.dtstart) };
    first.end = { date: '2026-10-01' };
    const second = item(prepared.id, 'Done', 'second');
    second.content.title = event.summary;
    second.start = { date: dateOnly(event.dtstart) };
    second.end = { date: '2026-10-01' };
    const { api, calls } = fixture([first, second]);
    await sync(api, 'owner', 1, []);
    assert.deepEqual(calls.filter(call => call.operation === 'Delete').map(
      call => call.input.itemId
    ), ['first', 'second']);
  });