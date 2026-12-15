const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { mkdtemp, writeFile, readFile, rm } = require('node:fs/promises');
const { tmpdir } = require('node:os');
const { execFileSync } = require('node:child_process');
const { render } = require('./index');

const template = readFileSync(join(__dirname, 'template.html'), 'utf8');
const report = { events: [
    { is_new: true, item_database_id: 102, start: '2026-05-02 10:00',
      summary: 'Aut\u00f3s tal\u00e1lkoz\u00f3 <script> & "friends"' },
    { is_new: true, item_database_id: '9007199254740993', start: '2026-05-01',
      summary: "Rally '26 {{new_count}}" },
    { is_new: false, summary: 'Returning Old event', start: '2026-04-01' },
    { is_new: false, summary: 'Absent event', start: '2026-04-02' },
  ] };

test('links each escaped new event summary to its own dashboard item in date order', () => {
  const html = render(report, template, 'owner', '7');
  assert.match(html, /lang="hu"/);
  assert.match(html, /2 &uacute;j esem&eacute;ny/);
  assert.ok(html.includes('href="https://github.com/users/owner/projects/7"'));
  const entries = [...html.matchAll(/<li [^>]*>(.*?)<\/li>/g)].map(match => match[1]);
  const itemUrl = 'https://github.com/users/owner/projects/7?pane=issue&amp;itemId=';
  assert.deepEqual(entries, [
    `2026-05-01 - <a href="${itemUrl}9007199254740993">Rally &#39;26 {{new_count}}</a>`,
    `2026-05-02 - <a href="${itemUrl}102">`
      + 'Aut\u00f3s tal\u00e1lkoz\u00f3 &lt;script&gt; &amp; &quot;friends&quot;</a>',
  ]);
  assert.equal((html.match(/<li /g) || []).length, 2);
  assert.ok(!html.includes('Returning Old event'));
  assert.ok(!html.includes('Absent event'));
  assert.ok(!html.includes('<script>'));
});

test('encodes project inputs instead of allowing URL path or attribute injection', () => {
  const html = render(report, template, 'owner/"', '7?x=1&y=2');
  assert.ok(html.includes('href="https://github.com/users/owner%2F%22/projects/7%3Fx%3D1%26y%3D2"'));
});

test('keeps undated new events after dated events and escapes their titles', () => {
  const events = [
    { is_new: true, summary: 'Missing <start> & date' },
    { is_new: true, summary: 'Later', start: '2026-05-02' },
    { is_new: true, summary: 'Null start', start: null },
    { is_new: true, summary: 'Earlier', start: '2026-05-01' },
    { is_new: true, summary: 'Empty start', start: '' },
  ].map((event, index) => ({ ...event, item_database_id: index + 1 }));
  const html = render({ events }, template, 'owner', '7');
  assert.match(html, /5 &uacute;j esem&eacute;ny/);
  assert.equal((html.match(/<li /g) || []).length, 5);
  const labels = [...html.matchAll(/<li [^>]*>(.*?)<\/li>/g)]
    .map(match => match[1].replace(/<\/?a\b[^>]*>/g, ''));
  assert.deepEqual(labels, ['2026-05-01 - Earlier', '2026-05-02 - Later',
    'Missing &lt;start&gt; &amp; date', 'Null start', 'Empty start']);
});

test('renders a notification containing only an undated new event', () => {
  const html = render({ events: [
    { is_new: true, item_database_id: 101, summary: 'Untitled Google event' },
  ] }, template, 'owner', '7');
  assert.match(html, /1 &uacute;j esem&eacute;ny/);
  assert.match(html, /itemId=101">Untitled Google event<\/a><\/li>/);
});

test('fails explicitly when a new event has no usable dashboard item ID', () => {
  for (const id of [undefined, 'PVTI_nodeId', '1&pane=other', Number.MAX_SAFE_INTEGER + 1]) {
    const events = [{ is_new: true, item_database_id: id, summary: 'Car Meet' }];
    assert.throws(() => render({ events }, template, 'owner', '7'), /database ID for Car Meet/);
  }
});

test('does not render notifications for empty syncs or existing items', () => {
  assert.equal(render({ events: [] }, template, 'owner', '7'), null);
  const events = report.events.filter(event => !event.is_new);
  assert.equal(render({ events }, template, 'owner', '7'), null);
});

for (const hasNewEvents of [true, false]) {
test(`action entry point ${hasNewEvents ? 'writes HTML' : 'skips HTML without new events'}`,
  async () => {
  const directory = await mkdtemp(join(tmpdir(), 'dashboard-email-'));
  try {
    const reportFile = join(directory, 'report.json');
    const htmlFile = join(directory, 'email.html');
    const outputFile = join(directory, 'outputs');
    const input = hasNewEvents
      ? { events: [...report.events,
        { is_new: true, item_database_id: 103, summary: 'Undated Google event' }] }
      : { events: [{ is_new: false, summary: 'Existing', start: '2026-05-01' }] };
    await writeFile(reportFile, JSON.stringify(input), 'utf8');
    execFileSync(process.execPath, [join(__dirname, 'index.js')], { env: { ...process.env,
      INPUT_REPORT_FILE: reportFile, INPUT_HTML_FILE: htmlFile, INPUT_PROJECT_OWNER: 'owner',
      INPUT_PROJECT_NUMBER: '7', GITHUB_OUTPUT: outputFile } });
    if (hasNewEvents)
      assert.equal(await readFile(htmlFile, 'utf8'), render(input, template, 'owner', '7'));
    else
      await assert.rejects(readFile(htmlFile, 'utf8'), { code: 'ENOENT' });
    assert.equal(await readFile(outputFile, 'utf8'),
      `html_file=${hasNewEvents ? htmlFile : ''}\n`);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
}