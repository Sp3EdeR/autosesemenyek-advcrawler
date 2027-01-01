const { createHash } = require('node:crypto');
const { readFile, writeFile, appendFile } = require('node:fs/promises');

const notesHeader = '<!-- Ide írhatsz saját kommenteket, a vonal fölé. -->\n\n';
const notesDivider = [20, 21, 19].map(length => '_'.repeat(length)).join('  ');
const notesBoundary = new RegExp(`^${notesDivider}\\r?$`, 'm');
const sheetUrl = 'https://docs.google.com/spreadsheets/d/'
  + '1ql2OTNJQ-6hbAz59UTB2rVH6Y6Xvm4LM9THtP5Imprw';
const sheetNote = '### Ehhez a bejegyzéshez már szerepel egy előzetes esemény '
  + `[a táblázatban](${sheetUrl}/edit).\n\n---\n\n`;

/** Track exact summary and calendar-date pairs within one source. */
class UniqueEventStarts {
  #startsBySummary = new Map();
  #source;

  /** @param source Label used in duplicate-event errors. */
  constructor(source) {
    this.#source = source;
  }

  /**
   * Register a pair, throwing if it was already recorded.
   * @param summary Exact event title, without normalization.
   * @param start YYYY-MM-DD date; a missing date is not recorded.
   */
  record(summary, start) {
    if (!start)
      return;
    const starts = this.#startsBySummary.get(summary) ?? new Set();
    if (starts.has(start))
      throw new Error(`Duplicate ${this.#source} event "${summary}" on ${start}.`);
    starts.add(start);
    this.#startsBySummary.set(summary, starts);
  }
}

/**
 * Fetch spreadsheet events, preserving summary text for exact matches.
 * @returns Promise of nonblank rows with calendar dates, nullable optional fields,
 * a `sheet` source, and a rendered draft body. Date filtering happens later.
 */
async function fetchSheetEvents() {
  /** Extract the JSON payload from a Google Visualization response. */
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
  const uniqueStarts = new UniqueEventStarts('spreadsheet');
  return table.rows.flatMap(row => {
    const cells = row.c ?? [];
    /** Read the raw value of a named column, if the cell is present. */
    const value = name => cells[columns[name]]?.v;
    if (!cells.some(cell => cell?.v != null && cell?.v !== ''))
      return [];
    const summary = value('summary');
    if (typeof summary !== 'string' || !summary.trim())
      throw new Error('Spreadsheet event requires a summary.');
    const dtstart = sheetDate(value('dtstart'));
    if (!dtstart)
      throw new Error(`Spreadsheet event ${summary} requires a valid start date.`);
    uniqueStarts.record(summary, dtstart);
    const event = {
      summary,
      dtstart,
      dtend: sheetDate(value('dtend')),
      location: typeof value('location') === 'string' ? value('location') : null,
      url: typeof value('url') === 'string' ? value('url') : null,
      comment: typeof value('comment') === 'string' ? value('comment') : null,
      src_id: 'sheet',
    };
    return [{ ...event, body: sheetDescription(event) }];
  });
}

/** Normalize identity text without depending on punctuation, accents or spacing. */
function normalize(value) {
  return value.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase()
    .replace(/[^\p{L}\p{N}]/gu, '');
}

/**
 * Extract the event's local calendar date, never shifting it through UTC.
 * @param value Date string or timestamp beginning with a calendar date.
 * @returns A YYYY-MM-DD date, or null if the calendar date is missing or invalid.
 */
function dateOnly(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}(?:$|T| )/.test(value))
    return null;
  const day = value.slice(0, 10);
  const parsed = new Date(`${day}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime()))
    return null;
  return parsed.toISOString().slice(0, 10) !== day ? null : day;
}

/**
 * Convert a date string or a Google Visualization Date(...) value with a zero-based month.
 * @returns A YYYY-MM-DD date, or null if missing or invalid.
 */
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

/**
 * Check expiry at or before the cutoff, preferring a valid end date over the start.
 * @param start Project Start date, if present.
 * @param end Project End date, if present.
 * @param cutoff Inclusive Unix timestamp in milliseconds.
 * @returns Whether the selected date is at or before the cutoff.
 */
function expired(start, end, cutoff) {
  const endTime = dateOnly(end) ? Date.parse(end) : NaN;
  const time = Number.isNaN(endTime) ? Date.parse(start) : endTime;
  return time <= cutoff;
}

/**
 * Check whether a sheet row starts or ends on or after today.
 * @param event Sheet row with `dtstart` and optional `dtend`.
 * @param today Today as YYYY-MM-DD.
 * @returns Whether the row starts or ends on or after today.
 */
function futureSheetEvent(event, today) {
  return dateOnly(event.dtstart) >= today || dateOnly(event.dtend) >= today;
}

/**
 * Generate a versioned feed identity for matching against saved Project IDs.
 * @param event A feed event; `google_evt` uses its URL, all others use normalized
 * summary, local start date, and normalized location.
 * @returns Versioned SHA-256 identity string.
 */
function eventId(event) {
  const identity = event.src_id === 'google_evt' ? [event.url] : [
      normalize(event.summary || ''),
      dateOnly(event.dtstart),
      normalize(event.location || '')
    ];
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

/**
 * Normalize an HTTP(S) URL for use inside Markdown angle brackets.
 * @param value Raw URL, possibly containing HTML entities.
 * @returns The escaped URL without angle brackets, or null for invalid or unsupported URLs.
 */
function linkTarget(value) {
  try {
    const url = new URL(decodeEntities(value).trim());
    return ['http:', 'https:'].includes(url.protocol)
      ? url.href.replace(/</g, '%3C').replace(/>/g, '%3E') : null;
  } catch {
    return null;
  }
}

/**
 * Convert common crawler HTML, preserving existing Markdown and Unicode text.
 * @param value Optional raw HTML or Markdown text.
 * @returns Markdown text, or an empty string for non-string input.
 */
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

/**
 * Render a feed draft body with an editable notes section above the divider.
 * @param event Feed event with optional source links, description, and metadata.
 * @param hasSheetNote Whether to add the spreadsheet notice.
 * @returns Markdown draft body with a notes divider and generated feed details.
 */
function description(event, hasSheetNote = false) {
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
  const note = hasSheetNote ? sheetNote : '';
  return `${notesHeader}${notesDivider}\n\n${note}${sections.join('\n').trim()}`;
}

/**
 * Render the spreadsheet notice, source link, and comment below the notes divider.
 * @param event Sheet row or group of same-title sheet rows.
 * @returns Markdown draft body with the spreadsheet notice and available row details.
 */
function sheetDescription(event) {
  const sections = [];
  for (const row of event.sheetRows ?? [event]) {
    if (event.sheetRows) {
      const dates = row.dtend && row.dtend !== row.dtstart
        ? `${row.dtstart} – ${row.dtend}` : row.dtstart;
      sections.push(`## ${dates}`);
      if (row.location)
        sections.push(markdown(row.location));
    }
    const source = row.url ? linkTarget(row.url) : null;
    if (source)
      sections.push(`Forrás: ${source}`);
    const comment = markdown(row.comment);
    if (comment)
      sections.push(comment);
  }
  return `${notesHeader}${notesDivider}\n\n${sheetNote}${sections.join('\n\n')}`;
}

/**
 * Validate the complete snapshot before performing any project mutations.
 * @param raw Parsed JSON array of objects keyed by feed source.
 * @returns Flat feed events with a source, managed ID, and rendered draft body.
 */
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
      body: description(event)
    };
  }));

  const uniqueStarts = new UniqueEventStarts('feed');
  for (const { summary, dtstart } of events)
    uniqueStarts.record(summary, dateOnly(dtstart));

  return events;
}

/**
 * Create a GitHub GraphQL client that rejects HTTP and GraphQL errors.
 * @param token Project access token sent as a bearer credential.
 * @param endpoint GraphQL URL; defaults to GitHub.com.
 * @returns Async function accepting a query and variables, resolving to the response's `data`.
 */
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

/**
 * Collect every node from a paginated GraphQL connection.
 * @param api GraphQL client returning the response's `data`.
 * @param query GraphQL query with a cursor parameter.
 * @param variables Query variables other than the cursor.
 * @param connection Function extracting the connection's `nodes` and `pageInfo` from `data`.
 * @returns Promise of all nodes in page order.
 */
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

/**
 * Validate the user-configured schema, including all required status options.
 * @param fields Project field nodes with a name, type, and any single-select options.
 * @returns Required field nodes keyed by name, plus `statuses` mapping status names to option IDs.
 */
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

  /**
   * @param api GraphQL client returning the response's `data`.
   * @param project Project node ID.
   * @param fields Validated schema keyed by field name.
   */
  constructor(api, project, fields) {
    this.api = api;
    this.project = project;
    this.fields = fields;
    this.updates = [];
  }

  /**
   * Queue a Project field update or clear.
   * @param item Project item node ID.
   * @param name Configured Project field name.
   * @param value GraphQL field value object (e.g. `{ date }`), or null to clear the field.
   */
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

  /**
   * Queue creation of a draft issue in the Project.
   * @param event Prepared event with `summary` for the draft title and a rendered `body`.
   */
  create(event) {
    this.#prepare(
      'AddProjectV2DraftIssueInput!',
      'addProjectV2DraftIssue',
      'projectItem { id fullDatabaseId }',
      { projectId: this.project, title: event.summary, body: event.body }
    );
  }

  /**
   * Queue a draft issue title and body update.
   * @param draftIssueId Draft issue node ID, not the enclosing Project item ID.
   */
  refresh(draftIssueId, title, body) {
    this.#prepare(
      'UpdateProjectV2DraftIssueInput!',
      'updateProjectV2DraftIssue',
      'draftIssue { id }',
      { draftIssueId, title, body }
    );
  }

  /**
   * Queue removal of an item from the Project.
   * @param itemId Project item node ID, not the draft issue node ID.
   */
  delete(itemId) {
    this.#prepare(
      'DeleteProjectV2ItemInput!',
      'deleteProjectV2Item',
      'deletedItemId',
      { projectId: this.project, itemId }
    );
  }

  /**
   * Queue an aliased GraphQL mutation with its own input variable.
   * @param type GraphQL input type including its nullability marker.
   * @param field GraphQL mutation field name.
   * @param selection Fields to request from the mutation payload.
   * @param input Value bound to the generated input variable.
   */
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

  /**
   * Apply queued mutations in batches, removing each completed batch from the queue.
   * @returns Promise of one GraphQL payload per mutation, in queue order.
   */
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

/**
 * Resolve an accessible Project by user or organization login and Project number.
 * @param api GraphQL client returning the response's `data`.
 * @param owner GitHub user or organization login that owns the Project.
 * @param number Project number under that owner.
 * @returns Promise of the Project node ID.
 */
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

/**
 * Fetch and validate the Project field configuration.
 * @param api GraphQL client returning the response's `data`.
 * @param project Project node ID.
 * @returns Promise of the schema keyed by field name, plus status option IDs.
 */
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

/**
 * Fetch all Project items, including archived and non-draft items.
 * @param api GraphQL client returning the response's `data`.
 * @param project Project node ID.
 * @returns Promise of item nodes with field values and draft content when available.
 */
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

/**
 * Queue removal of expired drafts and index the remaining drafts.
 * @param items Project item nodes, including archived and non-draft items.
 * @param mutations Queue that receives deletions.
 * @param cutoff Inclusive expiry timestamp in milliseconds.
 * @returns `existing` maps managed IDs to drafts; `assignedIds` maps those draft objects back
 * to their managed IDs; `draftItems` contains all non-expired, non-archived drafts.
 */
function indexItems(items, mutations, cutoff) {
  const existing = new Map();
  const assignedIds = new WeakMap();
  const draftItems = [];
  let deleted = 0;
  for (const item of items) {
    if (item.isArchived || item.content?.__typename !== 'DraftIssue')
      continue;
    if (expired(item.start?.date, item.end?.date, cutoff)) {
      mutations.delete(item.id);
      deleted++;
      continue;
    }
    draftItems.push(item);
    const fieldId = item.eventId?.text;
    if (!/^event-v1-[a-f0-9]{64}$/.test(fieldId || ''))
      continue;
    if (existing.has(fieldId))
      throw new Error(`Duplicate managed project ID: ${fieldId}`);
    existing.set(fieldId, item);
    assignedIds.set(item, fieldId);
  }
  console.log(`Scheduling ${deleted} expired draft(s) for deletion.`);
  return { existing, assignedIds, draftItems };
}

/**
 * Group events or drafts by exact, nonempty title.
 * @param events Iterable of input objects.
 * @param getSummary Function extracting the title from each object.
 * @returns A map from title to the original objects in input order.
 */
function groupBySummary(events, getSummary = event => event.summary) {
  const eventsBySummary = new Map();
  for (const event of events) {
    const summary = getSummary(event);
    if (typeof summary !== 'string' || !summary)
      continue;
    const matches = eventsBySummary.get(summary) ?? [];
    matches.push(event);
    eventsBySummary.set(summary, matches);
  }
  return eventsBySummary;
}

/**
 * Group active Project drafts by exact title, rejecting duplicate dated occurrences.
 * @param items Non-expired, non-archived Project draft nodes.
 * @returns A map from title to candidate drafts.
 */
function indexDraftItems(items) {
  const draftItemsBySummary = groupBySummary(items, item => item.content.title);
  for (const item of items) {
    const candidates = draftItemsBySummary.get(item.content.title);
    if (!candidates || !dateOnly(item.start?.date))
      continue;
    const duplicates = candidates.filter(
      value => value !== item && value.start?.date === item.start.date);
    if (duplicates.length)
      throw new Error(
        `Duplicate project feed event "${item.content.title}" on ${item.start.date}.`
      );
  }
  return draftItemsBySummary;
}

/**
 * Claim saved-ID matches for feed events first, then match remaining events by title and date.
 * @param events Loaded feed events.
 * @param existing Map from managed ID to active Project draft.
 * @param draftItems Active Project drafts, including drafts without managed IDs.
 * @returns `matched` mapping events to drafts and `claimed` containing the matched draft IDs.
 */
function matchFeedItems(events, existing, draftItems) {
  const draftItemsBySummary = indexDraftItems(draftItems);
  const eventsBySummary = groupBySummary(events);
  const matched = new Map();
  const claimed = new Set();
  /** Pair an event with an available draft, if the draft has not already been claimed. */
  function claim(event, item) {
    if (item && !claimed.has(item.id)) {
      matched.set(event, item);
      claimed.add(item.id);
    }
  }
  const seen = new Set();
  for (const event of events) {
    if (seen.has(event.id))
      throw new Error(`Duplicate input event ID: ${event.id}`);
    seen.add(event.id);
    claim(event, existing.get(event.id));
  }
  for (const event of events) {
    const start = dateOnly(event.dtstart);
    if (!matched.has(event) && start)
      claim(event, draftItemsBySummary.get(event.summary)?.find(item => item.start?.date === start));
  }
  for (const [summary, group] of eventsBySummary) {
    const candidates = (draftItemsBySummary.get(summary) ?? [])
      .filter(item => !claimed.has(item.id));
    const pending = group.filter(event => !matched.has(event));
    const undatedFeed = pending.filter(event => !dateOnly(event.dtstart));
    const undatedDrafts = candidates.filter(item => !dateOnly(item.start?.date));
    if (undatedFeed.length === 1 && undatedDrafts.length === 1)
      claim(undatedFeed[0], undatedDrafts[0]);
    else if (pending.length === 1 && candidates.length === 1 &&
        (undatedFeed.length || undatedDrafts.length))
      claim(pending[0], candidates[0]);
  }
  return { matched, claimed };
}

/**
 * Match eligible sheet rows against planned feed drafts and unclaimed active Project drafts.
 * Match exact title and Start first, otherwise use the sole undated draft for that title.
 * Multiple rows can share that undated draft without assigning it an arbitrary Start.
 * @param events Planned feed events, updated in place with sheet-match metadata and draft bodies.
 * @param sheetEvents Eligible spreadsheet rows in input order.
 * @param draftItems Active Project drafts, including drafts without feed IDs.
 * @param matched Map from events to existing drafts, extended with sheet matches.
 * @param claimed Set of matched Project item node IDs, extended with sheet matches.
 * @returns Feed events followed by sheet-only updates and unmatched rows, in sheet order.
 * @throws If a sheet row has more than one exact dated candidate.
 */
function matchSheetItems(events, sheetEvents, draftItems, matched, claimed) {
  const candidatesBySummary = groupBySummary([
    ...events.map(event => ({ summary: event.summary, start: dateOnly(event.dtstart), event })),
    ...draftItems.filter(item => !claimed.has(item.id)).map(item => ({
      summary: item.content.title, start: dateOnly(item.start?.date), item,
    })),
  ]);
  const rowsByCandidate = new Map();
  const sheetUpdates = new Map();
  for (const row of sheetEvents) {
    const candidates = candidatesBySummary.get(row.summary) ?? [];
    const dated = candidates.filter(candidate => candidate.start === row.dtstart);
    if (dated.length > 1)
      throw new Error(`Duplicate planned project event "${row.summary}" on ${row.dtstart}.`);
    const undated = candidates.filter(candidate => !candidate.start);
    const candidate = dated[0] ?? (undated.length === 1 ? undated[0] : null);
    if (!candidate) {
      sheetUpdates.set(row, row);
      continue;
    }
    const rows = rowsByCandidate.get(candidate) ?? [];
    rows.push(row);
    rowsByCandidate.set(candidate, rows);
  }
  for (const [candidate, rows] of rowsByCandidate) {
    // Keep the fallback undated in a series, even if only one row uses it this run.
    const useRowFields = rows.length === 1 &&
      (candidate.start !== null || candidatesBySummary.get(candidate.summary).length === 1);
    if (candidate.event) {
      candidate.event.hasSheetEvent = true;
      if (useRowFields)
        candidate.event.sheetEvent = rows[0];
    } else {
      const event = useRowFields ? rows[0] : {
        summary: candidate.summary, src_id: 'sheet',
        sheetRows: rows.toSorted((left, right) => left.dtstart.localeCompare(right.dtstart)),
      };
      sheetUpdates.set(rows[0], event);
      matched.set(event, candidate.item);
      claimed.add(candidate.item.id);
    }
  }
  for (const event of events)
    event.body = description(event, event.hasSheetEvent);
  return [...events, ...sheetEvents.filter(row => sheetUpdates.has(row))
    .map(row => sheetUpdates.get(row))];
}

/**
 * Queue unmatched drafts and apply deletions and creations together.
 * @param mutations Mutation queue already containing any expired-draft deletions.
 * @param events Prepared feed and sheet-only events.
 * @param matched Map from event objects to existing drafts.
 * @returns Promise of a map from unmatched event objects to newly created Project item nodes.
 */
async function createItems(mutations, events, matched) {
  const freshEvents = events.filter(event => !matched.has(event));
  console.log(`Scheduling ${freshEvents.length} new draft(s) for creation.`);
  for (const event of freshEvents)
    mutations.create(event);
  console.log('Applying scheduled draft deletions and creations.');
  const results = await mutations.run();
  // Deletions are queued first, so their results precede the creation results.
  const created = results.slice(results.length - freshEvents.length);
  return new Map(freshEvents.map((event, index) => [event, created[index].projectItem]));
}

/**
 * Decide the status for a draft associated with a current event.
 * @param event Prepared event, including whether it has a spreadsheet match.
 * @param item Project item node whose status may be unset.
 * @param fresh Whether this run created the draft.
 * @returns Previous and desired status names as `{ oldStatus, newStatus }`; either can be null.
 */
function statusFor(event, item, fresh) {
  const oldStatus = item?.status?.name ?? null;
  const prepublished = event.src_id === 'sheet' || event.hasSheetEvent;
  if (oldStatus === 'Done')
    return { oldStatus, newStatus: 'Done' };
  if (prepublished)
    return { oldStatus, newStatus: 'Prepublished' };
  if (oldStatus === 'Prepublished')
    return { oldStatus, newStatus: 'Done' };
  if (fresh || oldStatus === null || oldStatus === 'Old')
    return { oldStatus, newStatus: 'Todo' };
  return { oldStatus, newStatus: oldStatus };
}

/**
 * Queue changed draft fields and generated content, preserving notes on existing drafts.
 * @param mutations Queue for draft and field updates.
 * @param fields Validated schema with status option IDs.
 * @param event Prepared event supplying new field values.
 * @param item Existing or newly created Project item node.
 * @param fresh Whether the draft was just created with its title and body.
 * @returns `{ oldStatus, newStatus }` with the previous and desired status names, or null values.
 */
function updateItem(mutations, fields, event, item, fresh) {
  if (!fresh) {
    const { id, title, body } = item.content;
    const boundary = body?.search(notesBoundary) ?? -1;
    const generatedBody = event.src_id === 'sheet'
      ? sheetDescription(event)
      : description(event, event.hasSheetEvent);
    const nextBody = boundary < 0 ? generatedBody
      : body.slice(0, boundary) + generatedBody.slice(notesHeader.length);
    if (title !== event.summary || body !== nextBody)
      mutations.refresh(id, event.summary, nextBody);
  }
  const { oldStatus, newStatus } = statusFor(event, item, fresh);
  if (newStatus !== oldStatus && newStatus !== null)
    mutations.setField(item.id, 'Status',
      { singleSelectOptionId: fields.statuses[newStatus] });
  if (event.sheetRows)
    return { oldStatus, newStatus };
  const start = dateOnly(event.dtstart) ?? dateOnly(event.sheetEvent?.dtstart);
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

/**
 * Queue all event updates and assemble the feed-only report.
 * @param mutations Queue for draft and field updates.
 * @param fields Validated schema with status option IDs.
 * @param events Prepared feed and sheet-only events.
 * @param matched Map from event objects to existing draft items.
 * @param newItems Map from unmatched event objects to newly created draft items.
 * @param assignedIds Map from existing draft objects to their managed IDs.
 * @returns `{ events }` with feed item identifiers, event details, creation flags, and statuses.
 */
function updateItems(mutations, fields, events, matched, newItems, assignedIds) {
  const report = { events: [] };
  for (const event of events) {
    const fresh = !matched.has(event);
    const item = matched.get(event) ?? newItems.get(event);
    const assignedId = assignedIds.get(item);
    const newId = !item.eventId?.text && event.src_id !== 'sheet' ? event.id : undefined;
    if (newId)
      mutations.setField(item.id, 'ID', { text: newId });
    const status = updateItem(mutations, fields, event, item, fresh);
    if (event.src_id !== 'sheet')
      report.events.push({
        event_id: assignedId ?? newId,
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

/**
 * Queue status transitions for drafts not matched to any current event.
 * @param mutations Queue for status updates.
 * @param fields Validated schema with status option IDs.
 * @param items Active Project drafts.
 * @param assignedIds Map from existing draft objects to their saved feed IDs.
 * @param claimed Set of Project item node IDs matched to current events.
 */
function markAbsentItems(mutations, fields, items, assignedIds, claimed) {
  for (const item of items) {
    if (claimed.has(item.id))
      continue;
    const status = item.status?.name;
    if (status === 'Prepublished')
      mutations.setField(item.id, 'Status', { singleSelectOptionId: fields.statuses.Done });
    else if (status === 'Todo' && assignedIds.has(item))
      mutations.setField(item.id, 'Status', { singleSelectOptionId: fields.statuses.Old });
  }
}

/**
 * Sync feed-managed and spreadsheet-only drafts.
 * @param api GraphQL client returning the response's `data`.
 * @param owner GitHub user or organization login that owns the Project.
 * @param number Project number under that owner.
 * @param events Loaded feed snapshot.
 * @param sheetEvents Loaded spreadsheet rows, before date filtering.
 * @returns Promise of the feed-only sync report, after all mutations complete.
 */
async function sync(api, owner, number, events, sheetEvents = []) {
  const project = await fetchProject(api, owner, number);
  const fields = await fetchFields(api, project);
  const items = await fetchItems(api, project);
  const mutations = new MutationBuilder(api, project, fields);
  const now = Date.now();
  const today = new Date(now).toISOString().slice(0, 10);
  const eligibleRows = sheetEvents.filter(event => futureSheetEvent(event, today));
  const cutoff = now - 14 * 24 * 60 * 60 * 1000;
  const { existing, assignedIds, draftItems } = indexItems(items, mutations, cutoff);
  const feedEvents = events.map(event => ({ ...event }));
  const { matched, claimed } = matchFeedItems(feedEvents, existing, draftItems);
  const reconciled = matchSheetItems(feedEvents, eligibleRows, draftItems, matched, claimed);
  const newItems = await createItems(mutations, reconciled, matched);
  const report = updateItems(mutations, fields, reconciled, matched, newItems, assignedIds);
  markAbsentItems(mutations, fields, draftItems, assignedIds, claimed);

  console.log(`Applying event data field mutations.`);
  await mutations.run(); // < MUTATION HERE

  console.log('Project sync complete.');
  return report;
}

/** Run the action from environment inputs and publish the report file path to GitHub Actions. */
async function main() {
  /** Read a required input by its action name, trimming surrounding whitespace. */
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
  eventId, markdown, description, sheetDescription, loadEvents,
  fetchSheetEvents, createClient, validateFields, MutationBuilder, sync };
if (require.main === module) main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});