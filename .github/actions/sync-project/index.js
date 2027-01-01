const { createHash } = require('node:crypto');
const { readFile, writeFile, appendFile } = require('node:fs/promises');

const notesHeader = '<!-- Ide írhatsz saját kommenteket, a vonal fölé. -->\n\n';
const notesDivider = [20, 21, 19].map(length => '_'.repeat(length)).join('  ');
const notesBoundary = new RegExp(`^${notesDivider}\\r?$`, 'm');
const sheetUrl = 'https://docs.google.com/spreadsheets/d/'
  + '1ql2OTNJQ-6hbAz59UTB2rVH6Y6Xvm4LM9THtP5Imprw';
const sheetNote = '### Ehhez a bejegyzéshez már szerepel egy előzetes esemény '
  + `[a táblázatban](${sheetUrl}/edit).\n\n---\n\n`;

/** Fetch spreadsheet events, preserving summary text for exact matches. */
async function fetchSheetEvents() {
  // Strip the Google Visualization response wrapper before parsing JSON.
  const stripGoogleResponse = raw => raw.replace(/^[^\(]*?setResponse\(|\);?\s*$/g, '');

  const response = await fetch(
    `${sheetUrl}/gviz/tq?tqx=out:json;version=0.6&headers=1&sheet=events`,
    { signal: AbortSignal.timeout(3000) }
  );
  if (!response.ok)
    throw new Error(`Event spreadsheet HTTP ${response.status}`);
  const { status, table, errors } = JSON.parse(stripGoogleResponse(await response.text()));
  if (status !== 'ok')
    throw new Error(`Event spreadsheet query failed: ${JSON.stringify(errors ?? status)}`);
  const columns = Object.fromEntries(
    ['summary', 'dtstart', 'dtend', 'location', 'url', 'comment']
      .map(label => [label, table.cols.findIndex(column => column.label === label)])
  );
  for (const [name, index] of Object.entries(columns))
    if (index < 0)
      throw new Error(`Event spreadsheet is missing the ${name} column.`);
  const importedIds = new Set();
  return table.rows.flatMap(row => {
    const cells = row.c ?? [];
    const value = name => cells[columns[name]]?.v;
    if (!cells.some(cell => cell?.v != null && cell?.v !== ''))
      return [];
    const summary = value('summary');
    if (typeof summary !== 'string' || !summary.trim())
      throw new Error('Spreadsheet event requires a summary.');
    const dtstart = sheetDate(value('dtstart'));
    if (!dtstart)
      throw new Error(`Spreadsheet event ${summary} requires a valid start date.`);
    const event = {
      summary,
      dtstart,
      dtend: sheetDate(value('dtend')),
      location: typeof value('location') === 'string' ? value('location') : null,
      url: typeof value('url') === 'string' ? value('url') : null,
      comment: typeof value('comment') === 'string' ? value('comment') : null,
      src_id: 'sheet',
    };
    const id = sheetEventId(event);
    if (importedIds.has(id))
      throw new Error(
        `Duplicate spreadsheet event "${event.summary}" on ${event.dtstart}.`
      );
    importedIds.add(id);
    return [{ ...event, id, body: sheetDescription(event, id) }];
  });
}

/** Normalize identity text without depending on punctuation, accents or spacing. */
function normalize(value) {
  return value.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase()
    .replace(/[^\p{L}\p{N}]/gu, '');
}

/** Extract the event's local calendar date, never shifting it through UTC. */
function dateOnly(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}(?:$|T| )/.test(value))
    return null;
  const day = value.slice(0, 10);
  const parsed = new Date(`${day}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime()))
    return null;
  return parsed.toISOString().slice(0, 10) !== day ? null : day;
}

/** Convert Google Visualization Date(...) values to local calendar dates. */
function sheetDate(value) {
  if (typeof value !== 'string')
    return null;
  const direct = dateOnly(value);
  if (direct)
    return direct;
  const match = value.match(/^Date\((\d{4}),(\d{1,2}),(\d{1,2})(?:,\d+){0,4}\)$/);
  if (!match)
    return null;
  const [, year, month, day] = match;
  if (Number(month) > 11)
    return null;
  const date = `${year}-${String(Number(month) + 1).padStart(2, '0')}`
    + `-${day.padStart(2, '0')}`;
  return dateOnly(date);
}

/** Optional invalid end dates fall back to the start, as they do in project fields. */
function expired(start, end, cutoff) {
  const endTime = dateOnly(end) ? Date.parse(end) : NaN;
  const time = Number.isNaN(endTime) ? Date.parse(start) : endTime;
  return time <= cutoff;
}

function futureSheetEvent(event, today) {
  return dateOnly(event.dtstart) >= today || dateOnly(event.dtend) >= today;
}

/** Hash only identity fields; adding sources or changing event times keeps the ID. */
function eventId(event) {
  const identity = event.src_id === 'google_evt' ? [event.url] : [
      normalize(event.summary || ''),
      dateOnly(event.dtstart),
      normalize(event.location || '')
    ];
  return `event-v1-${createHash('sha256').update(JSON.stringify(identity)).digest('hex')}`;
}

/** Spreadsheet events keep their identity when location or source changes. */
function sheetEventId(event) {
  const identity = ['sheet', normalize(event.summary), event.dtstart];
  return `event-v1-${createHash('sha256').update(JSON.stringify(identity)).digest('hex')}`;
}

/** Decode common HTML entities while leaving unknown names intact. */
function decodeEntities(text) {
  const entities = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ' };
  return text.replace(/&(#x[\da-f]+|#\d+|amp|lt|gt|quot|apos|nbsp);/gi, (entity, name) => {
    if (!name.startsWith('#')) 
      return entities[name.toLowerCase()];
    const hex = name[1].toLowerCase() === 'x';
    const point = Number.parseInt(name.slice(hex ? 2 : 1), hex ? 16 : 10);
    return point > 0 && point <= 0x10ffff &&
      !(point >= 0xd800 && point <= 0xdfff) ? String.fromCodePoint(point) : entity;
  });
}

/** Keep only HTTP(S) links; angle brackets protect Markdown URLs containing parentheses. */
function linkTarget(value) {
  try {
    const url = new URL(decodeEntities(value).trim());
    return ['http:', 'https:'].includes(url.protocol)
      ? url.href.replace(/</g, '%3C').replace(/>/g, '%3E') : null;
  } catch {
    return null;
  }
}

/** Convert common crawler HTML, preserving existing Markdown and Unicode text. */
function markdown(value = '') {
  if (typeof value !== 'string')
    return '';
  return decodeEntities(value
    .replace(/<(script|style)\b[^>]*>[\s\S]*?<\/\1\s*>/gi, '')
    .replace(/<a\b[^>]*href\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))[^>]*>([\s\S]*?)<\/a>/gi,
      (_, double, single, bare, label) => {
        const target = linkTarget(double ?? single ?? bare);
        const text = label.replace(/<[^>]+>/g, '').replace(/([\[\]])/g, '\\$1');
        return target ? `[${text}](<${target}>)` : text;
      })
    .replace(/<(strong|b)\b[^>]*>([\s\S]*?)<\/\1\s*>/gi, '**$2**')
    .replace(/<(em|i)\b[^>]*>([\s\S]*?)<\/\1\s*>/gi, '*$2*')
    .replace(/<h([1-6])\b[^>]*>([\s\S]*?)<\/h\1\s*>/gi,
      (_, level, text) => `\n\n${'#'.repeat(Number(level))} ${text}\n\n`)
    .replace(/<li\b[^>]*>/gi, '\n- ').replace(/<\/li\s*>/gi, '\n')
    .replace(/<br\s*\/?>/gi, '\n')
    .replace(/<\/?(?:p|div|ul|ol|blockquote)\b[^>]*>/gi, '\n\n')
    .replace(/<\/?[a-z][a-z0-9]*(?:\s[^>]*|\s*\/?)>/gi, '')
  ).replace(/\r\n/g, '\n').replace(/\n{3,}/g, '\n\n').trim();
}

/** Render the generated sheet note, source links, descriptive text and metadata. */
function description(event, id, hasSheetNote = false) {
  const links = `${event.url || ''}\n${event.urls || ''}`;
  const urls = [...new Set(links.match(/https?:\/\/[^\s<>"']+/g) || [])];
  const sections = urls.map(url => linkTarget(url)).filter(Boolean).map(url => `- <${url}>`);
  const body = markdown(event.description);
  if (body)
    sections.push(`\n## Description\n\n${body}`);
  const metadata = [['Start', event.dtstart], ['End', event.dtend],
    ['Location', event.location], ['Geo coordinate', event.geo], ['Src Id', event.src_id]];
  sections.push('\n## Details\n');
  for (const [label, value] of metadata)
    if (value)
      sections.push(`**${label}:** ${markdown(value)}\n`);
  if (id)
    sections.push(`<!-- sync-project:${id} -->`);
  const note = hasSheetNote ? sheetNote : '';
  return `${notesHeader}${notesDivider}\n\n${note}${sections.join('\n').trim()}`;
}

/** Render spreadsheet values below the editable notes section. */
function sheetDescription(event, id) {
  const sections = [];
  const source = event.url ? linkTarget(event.url) : null;
  if (source)
    sections.push(`Forrás: ${source}`);
  const comment = markdown(event.comment);
  if (comment)
    sections.push(comment);
  sections.push(`<!-- sync-project:${id} -->`);
  return `${notesHeader}${notesDivider}\n\n${sheetNote}${sections.join('\n\n')}`;
}

/** Returns a feed event's identity ID, using the Title and Start fields. */
function feedIdentity(event) {
  const start = dateOnly(event.dtstart);
  if (typeof event.summary !== 'string' || !start)
    return null;
  return JSON.stringify([event.summary, start]);
}

/** Validate the complete snapshot before performing any project mutations. */
function loadEvents(raw) {
  if (!Array.isArray(raw))
    throw new Error('Events JSON must contain an array.');
  const events = raw.flatMap(group => Object.entries(group).map(([src_id, payload]) => {
    const event = { ...payload, src_id };
    const google = src_id === 'google_evt';
    const missingSummary = event.summary == null ||
      (typeof event.summary === 'string' && !event.summary.trim());
    const missingStart = event.dtstart == null || event.dtstart === '';
    if ((!google || !missingSummary) &&
        (typeof event.summary !== 'string' || !event.summary.trim()) ||
        (!google || !missingStart) && !dateOnly(event.dtstart))
      throw new Error(`Event ${src_id} requires a title and valid start date.`);
    const id = eventId(event);
    return {
      ...event,
      summary: missingSummary ? 'Untitled Google event' : event.summary,
      id,
      body: description(event, id)
    };
  }));

  // Fail when the feed contains duplicate events - same Title and Start date.
  // This would cause errors with event identity indexing later on.
  const identities = new Set();
  for (const event of events) {
    const identity = feedIdentity(event);
    if (!identity)
      continue;
    if (identities.has(identity))
      throw new Error(`Duplicate feed event "${event.summary}" on ${dateOnly(event.dtstart)}.`);
    identities.add(identity);
  }

  return events;
}

/** GraphQL transport fails loudly on HTTP errors and partial GraphQL responses. */
function createClient(token, endpoint = 'https://api.github.com/graphql') {
  return async (query, variables) => {
    const response = await fetch(endpoint, {
      method: 'POST',
      headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json',
        'User-Agent': 'event-dashboard-sync' },
      body: JSON.stringify({ query, variables }),
      signal: AbortSignal.timeout(60000),
    });
    if (!response.ok)
      throw new Error(`GitHub GraphQL HTTP ${response.status}`);
    const result = await response.json();
    if (result.errors?.length)
      throw new Error(JSON.stringify(result.errors));
    return result.data;
  };
}

/** Page through connections so project size never changes sync semantics. */
async function pages(api, query, variables, connection) {
  const nodes = [];
  let cursor = null;
  do {
    const data = await api(query, { ...variables, cursor });
    const page = connection(data);
    nodes.push(...page.nodes);
    cursor = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : null;
  } while (cursor);
  return nodes;
}

/** Validate the user-configured schema, including all required status options. */
function validateFields(fields) {
  const result = {};
  for (const [name, type] of Object.entries({ Start: 'DATE', End: 'DATE', Location: 'TEXT',
    ID: 'TEXT', Status: 'SINGLE_SELECT' })) {
    const field = fields.find(value => value.name === name);
    if (field?.dataType !== type)
      throw new Error(`Project needs ${name} with type ${type}.`);
    result[name] = field;
  }
  result.statuses = {};
  for (const name of ['Todo', 'Old', 'Prepublished', 'Done']) {
    const option = result.Status.options.find(value => value.name === name);
    if (!option)
      throw new Error(`Status needs an option named ${name}.`);
    result.statuses[name] = option.id;
  }
  return result;
}

/** Queue mutations across creation and update phases without replaying completed batches. */
class MutationBuilder {
  static #batchSize = 20;

  constructor(api, project, fields) {
    this.api = api;
    this.project = project;
    this.fields = fields;
    this.updates = [];
  }

  setField(item, name, value) {
    const input = { projectId: this.project, itemId: item, fieldId: this.fields[name].id };
    if (value === null) {
      this.#prepare(
        'ClearProjectV2ItemFieldValueInput!',
        'clearProjectV2ItemFieldValue',
        'projectV2Item { id }',
        input
      );
    } else {
      input.value = value;
      this.#prepare(
        'UpdateProjectV2ItemFieldValueInput!',
        'updateProjectV2ItemFieldValue',
        'projectV2Item { id }',
        input
      );
    }
  }

  create(event) {
    this.#prepare(
      'AddProjectV2DraftIssueInput!',
      'addProjectV2DraftIssue',
      'projectItem { id fullDatabaseId }',
      { projectId: this.project, title: event.summary, body: event.body }
    );
  }

  refresh(draftIssueId, title, body) {
    this.#prepare(
      'UpdateProjectV2DraftIssueInput!',
      'updateProjectV2DraftIssue',
      'draftIssue { id }',
      { draftIssueId, title, body }
    );
  }

  delete(itemId) {
    this.#prepare(
      'DeleteProjectV2ItemInput!',
      'deleteProjectV2Item',
      'deletedItemId',
      { projectId: this.project, itemId }
    );
  }

  #prepare(type, field, selection, input) {
    const index = this.updates.length;
    this.updates.push({
      alias: `m${index}`,
      variable: `input${index}`,
      declaration: `$input${index}: ${type}`,
      selection: `m${index}: ${field}(input: $input${index}) { ${selection} }`,
      input,
    });
  }

  async run() {
    const results = [];
    const batchSize = MutationBuilder.#batchSize;
    console.log(`Running ${this.updates.length} mutation(s), batch size ${batchSize}.`);
    while (this.updates.length) {
      const batch = this.updates.slice(0, batchSize);
      const variables = Object.fromEntries(batch.map(update => [update.variable, update.input]));
      const declarations = batch.map(update => update.declaration).join(', ');
      console.log(`Applying ${batch.length} mutation(s).`);
      const data = await this.api(`mutation Batch(${declarations}) {
        ${batch.map(update => update.selection).join('\n')}
      }`, variables);
      const batchResults = batch.map(update => data[update.alias]);
      results.push(...batchResults);
      console.log(`${batchResults.filter(Boolean).length} mutations finished successfully.`);
      this.updates.splice(0, batch.length);
    }
    return results;
  }
}

async function fetchProject(api, owner, number) {
  const data = await api(
    `query Project($owner: String!, $number: Int!) {
      repositoryOwner(login: $owner) {
        ... on User { projectV2(number: $number) { id } }
        ... on Organization { projectV2(number: $number) { id } }
      }
    }`,
    { owner, number }
  );
  const project = data.repositoryOwner?.projectV2?.id;
  if (!project)
    throw new Error(`Project ${owner}/${number} not found or not accessible.`);
  console.log(`Found project ${owner}/${number}.`);
  return project;
}

async function fetchFields(api, project) {
  const fields = validateFields(await pages(
    api,
    `query Fields($project: ID!, $cursor: String) {
      node(id: $project) { ... on ProjectV2 {
        fields(first: 100, after: $cursor) {
          nodes {
            ... on ProjectV2Field { id name dataType }
            ... on ProjectV2SingleSelectField { id name dataType options { id name } }
          }
          pageInfo { hasNextPage endCursor }
        }
      } }
    }`,
    { project },
    value => value.node.fields
  ));
  console.log(`Verified the project's fields.`);
  return fields;
}

async function fetchItems(api, project) {
  const items = await pages(
    api,
    `query Items($project: ID!, $cursor: String) {
      node(id: $project) { ... on ProjectV2 {
        items(first: 100, after: $cursor) {
          nodes {
            id fullDatabaseId isArchived
            content { __typename ... on DraftIssue { id title body } }
            eventId: fieldValueByName(name: "ID") { ... on ProjectV2ItemFieldTextValue { text } }
            start: fieldValueByName(name: "Start") { ... on ProjectV2ItemFieldDateValue { date } }
            end: fieldValueByName(name: "End") { ... on ProjectV2ItemFieldDateValue { date } }
            location: fieldValueByName(name: "Location") {
              ... on ProjectV2ItemFieldTextValue { text }
            }
            status: fieldValueByName(name: "Status") {
              ... on ProjectV2ItemFieldSingleSelectValue { name }
            }
          }
          pageInfo { hasNextPage endCursor }
        }
      } }
    }`,
    { project },
    value => value.node.items
  );
  console.log(`Fetched ${items.length} project item(s).`);
  return items;
}

function indexItems(items) {
  const existing = new Map();
  const assignedIds = new WeakMap();
  for (const item of items) {
    if (item.isArchived || item.content?.__typename !== 'DraftIssue')
      continue;
    const id = item.eventId?.text || item.content.body?.match(
      /<!-- sync-project:(event-v1-[a-f0-9]{64}) -->/)?.[1];
    if (!/^event-v1-[a-f0-9]{64}$/.test(id || ''))
      continue;
    if (existing.has(id))
      throw new Error(`Duplicate managed project ID: ${id}`);
    existing.set(id, item);
    assignedIds.set(item, id);
  }
  return { existing, assignedIds };
}

function groupSheetEvents(sheetEvents) {
  const sheetEventsBySummary = new Map();
  for (const event of sheetEvents) {
    const matches = sheetEventsBySummary.get(event.summary) ?? [];
    matches.push(event);
    sheetEventsBySummary.set(event.summary, matches);
  }
  return sheetEventsBySummary;
}

function prepareEvents(events, sheetEvents, now) {
  sheetEvents = sheetEvents.filter(event =>
    futureSheetEvent(event, new Date(now).toISOString().slice(0, 10)));
  const sheetEventsBySummary = groupSheetEvents(sheetEvents);
  const feedEvents = events.map(event => {
    const hasSheetEvent = sheetEventsBySummary.has(event.summary);
    return {
      ...event,
      hasSheetEvent,
      body: description(event, event.id, hasSheetEvent),
    };
  });
  const feedSummaries = new Set(feedEvents.map(event => event.summary));
  const sheetOnlyEvents = sheetEvents.filter(event => !feedSummaries.has(event.summary));
  events = [...feedEvents, ...sheetOnlyEvents];

  // Unique events.
  const seen = new Set();
  for (const event of events) {
    if (seen.has(event.id))
      throw new Error(`Duplicate input event ID: ${event.id}`);
    seen.add(event.id);
  }
  const cutoff = now - 14 * 24 * 60 * 60 * 1000;
  events = events.filter(event => !expired(event.dtstart, event.dtend, cutoff));
  return { events, sheetEventsBySummary, seen, cutoff };
}

function deleteExpiredItems(mutations, existing, cutoff) {
  let deleted = 0;
  for (const [id, item] of existing) {
    if (expired(item.start?.date, item.end?.date, cutoff)) {
      mutations.delete(item.id);
      existing.delete(id);
      deleted++;
    }
  }
  return deleted;
}

function indexFeedItems(existing) {
  const existingByFeedIdentity = new Map();
  for (const item of existing.values()) {
    const identity = feedIdentity({
      summary: item.content.title,
      dtstart: item.start?.date,
    });
    if (!identity)
      continue;
    if (existingByFeedIdentity.has(identity))
      throw new Error(
        `Duplicate project feed event "${item.content.title}" on ${item.start.date}.`
      );
    existingByFeedIdentity.set(identity, item);
  }
  return existingByFeedIdentity;
}

function matchItems(events, existing, sheetEventsBySummary) {
  const existingByFeedIdentity = indexFeedItems(existing);
  const matched = new Map();
  const claimed = new Set();
  for (const event of events) {
    let item = existing.get(event.id);
    // Match by feed identity (Title and Start date) if not found by ID.
    if (!item && event.src_id !== 'sheet')
      item = existingByFeedIdentity.get(feedIdentity(event));
    // If still not found, try to match by summary.
    if (!item && event.src_id !== 'sheet' && event.hasSheetEvent) {
      const sheetMatches = (sheetEventsBySummary.get(event.summary) ?? []).filter(value =>
        value.dtstart === dateOnly(event.dtstart) &&
        existing.has(value.id)
      );
      if (sheetMatches.length === 1)
        item = existing.get(sheetMatches[0].id);
    }
    if (item && !claimed.has(item.id)) {
      matched.set(event.id, item);
      claimed.add(item.id);
    }
  }
  return { matched, claimed };
}

async function createItems(mutations, events, matched, sheetEventsBySummary, deleted) {
  const freshEvents = events.filter(event => !matched.has(event.id));
  const creationIds = new Map();
  for (const event of freshEvents) {
    const sheetMatches = (sheetEventsBySummary.get(event.summary) ?? []).filter(
      value => value.dtstart === dateOnly(event.dtstart)
    );
    const assignedId = event.src_id === 'sheet' ? event.id
      : !event.hasSheetEvent ? event.id
        : sheetMatches.length === 1 ? sheetMatches[0].id : null;
    creationIds.set(event.id, assignedId);
    mutations.create(event.src_id === 'sheet' || !event.hasSheetEvent ? event : {
      ...event,
      body: description(event, assignedId, true),
    });
  }
  // Deletions are queued first, so their results precede the creation results.
  console.log(`Deleting ${deleted} expired & creating ${freshEvents.length} new event(s).`);
  const created = (await mutations.run()).slice(deleted); // < MUTATION HERE
  const newItems = new Map(freshEvents.map((event, index) =>
    [event.id, created[index].projectItem]));
  return { creationIds, newItems };
}

function statusFor(event, item, fresh, unfinished) {
  const oldStatus = item?.status?.name ?? null;
  const prepublished = event.src_id === 'sheet' || event.hasSheetEvent;
  if (oldStatus === 'Done')
    return { oldStatus, newStatus: 'Done' };
  if (prepublished)
    return { oldStatus, newStatus: 'Prepublished' };
  if (fresh || unfinished || oldStatus === 'Old')
    return { oldStatus, newStatus: 'Todo' };
  return { oldStatus, newStatus: oldStatus };
}

function updateItem(mutations, fields, event, item, assignedIds, fresh) {
  const unfinished = item && !item.eventId?.text && !item.status?.name;
  if (!fresh) {
    const { id, title, body } = item.content;
    const boundary = body?.search(notesBoundary) ?? -1;
    const generatedBody = event.src_id === 'sheet'
      ? event.body : description(event, assignedIds.get(item), event.hasSheetEvent);
    const nextBody = boundary < 0 ? generatedBody
      : body.slice(0, boundary) + generatedBody.slice(notesHeader.length);
    if (title !== event.summary || body !== nextBody)
      mutations.refresh(id, event.summary, nextBody);
  }
  const { oldStatus, newStatus } = statusFor(event, item, fresh, unfinished);
  if (newStatus !== oldStatus && newStatus !== null)
    mutations.setField(item.id, 'Status',
      { singleSelectOptionId: fields.statuses[newStatus] });
  if (fresh && assignedIds.has(item))
    mutations.setField(item.id, 'ID', { text: assignedIds.get(item) });
  const start = dateOnly(event.dtstart);
  if ((item.start?.date || null) !== start)
    mutations.setField(item.id, 'Start', start ? { date: start } : null);
  const end = dateOnly(event.dtend);
  if ((item.end?.date || null) !== end)
    mutations.setField(item.id, 'End', end ? { date: end } : null);
  const location = event.location || null;
  if ((item.location?.text || null) !== location)
    mutations.setField(item.id, 'Location', location ? { text: location } : null);
  return { oldStatus, newStatus };
}

function updateItems(mutations, fields, events, matched, newItems, creationIds, assignedIds) {
  const report = { events: [] };
  for (const event of events) {
    let item = matched.get(event.id);
    const fresh = !item;
    if (fresh) {
      item = newItems.get(event.id);
      const assignedId = creationIds.get(event.id);
      if (assignedId)
        assignedIds.set(item, assignedId);
    }
    const status = updateItem(mutations, fields, event, item, assignedIds, fresh);
    if (event.src_id !== 'sheet')
      report.events.push({
        event_id: assignedIds.get(item),
        item_id: item.id,
        item_database_id: item.fullDatabaseId,
        summary: event.summary,
        start: event.dtstart,
        end: dateOnly(event.dtend),
        location: event.location || null,
        is_new: fresh,
        old_status: status.oldStatus,
        new_status: status.newStatus
      });
  }
  return report;
}

function markAbsentItems(mutations, fields, existing, seen, claimed) {
  for (const [id, item] of existing) {
    if (seen.has(id) || claimed.has(item.id))
      continue;
    const statusMap = { 'Todo': 'Old', 'Prepublished': 'Done' };
    if (item.status?.name in statusMap)
      mutations.setField(item.id, 'Status', {
        singleSelectOptionId: fields.statuses[statusMap[item.status?.name]]
      });
  }
}

/** Sync feed-managed and spreadsheet-only drafts. */
async function sync(api, owner, number, events, sheetEvents = []) {
  const project = await fetchProject(api, owner, number);
  const fields = await fetchFields(api, project);
  const items = await fetchItems(api, project);
  const { existing, assignedIds } = indexItems(items);
  const mutations = new MutationBuilder(api, project, fields);
  const prepared = prepareEvents(events, sheetEvents, Date.now());
  const deleted = deleteExpiredItems(mutations, existing, prepared.cutoff);
  const { matched, claimed } = matchItems(
    prepared.events, existing, prepared.sheetEventsBySummary);
  const { creationIds, newItems } = await createItems(
    mutations, prepared.events, matched, prepared.sheetEventsBySummary, deleted);
  const report = updateItems(
    mutations, fields, prepared.events, matched, newItems, creationIds, assignedIds);
  markAbsentItems(mutations, fields, existing, prepared.seen, claimed);

  console.log(`Applying event data field mutations.`);
  await mutations.run(); // < MUTATION HERE

  console.log(`Synced ${prepared.events.length} events, deleted ${deleted} expired items.`);
  return report;
}

/** Read action inputs without needing an Actions SDK or installed dependencies. */
async function main() {
  function input(name) {
    const value = process.env[`INPUT_${name.toUpperCase()}`]?.trim();
    if (!value)
      throw new Error(`Missing action input: ${name}`);
    return value;
  }
  const client = createClient(input('project_token'), process.env.GITHUB_GRAPHQL_URL);
  const number = Number(input('project_number'));
  if (!Number.isSafeInteger(number) || number < 1)
    throw new Error('Invalid project number.');
  const raw = JSON.parse(await readFile(input('events_file'), 'utf8'));
  const sheetEvents = await fetchSheetEvents();
  const events = loadEvents(raw);
  const report = await sync(client, input('project_owner'), number, events, sheetEvents);
  const reportFile = input('report_file');
  await writeFile(reportFile, JSON.stringify(report, null, 2), 'utf8');
  await appendFile(process.env.GITHUB_OUTPUT, `report_file=${reportFile}\n`);
}

module.exports = { normalize, dateOnly, sheetDate, futureSheetEvent,
  sheetEventId, eventId, markdown, description, sheetDescription, loadEvents,
  fetchSheetEvents, createClient, validateFields, MutationBuilder, sync };
if (require.main === module) main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});