/*
 * Dispatches the crawl workflows of this repository through a GitHub App.
 *
 * Required Script Properties (File > Project properties > Script properties):
 *   GITHUB_APP_CLIENT_ID    - Client ID (Iv...) of the GitHub App, used as the JWT issuer
 *   GITHUB_INSTALLATION_ID  - numeric installation ID from the installation URL
 *   GITHUB_APP_PRIVATE_KEY  - PKCS#8 PEM private key, pasted as a single line
 *
 * The App needs "Actions: Read and write" permission on the repository.
 */
const GITHUB_REPO = 'Sp3EdeR/autosesemenyek-advcrawler';
const GITHUB_REF = 'main';

// Starts the crawl-calendars workflow.
function triggerCrawlCalendars() {
  dispatchWorkflow_('crawl-calendars.yml');
}

// Starts the crawl-event-feed workflow.
function triggerCrawlEventFeed() {
  dispatchWorkflow_('crawl-event-feed.yml');
}

// Sends a workflow_dispatch event for the given workflow file on GITHUB_REF.
function dispatchWorkflow_(file) {
  const token = getInstallationToken_();
  const res = UrlFetchApp.fetch(
    `https://api.github.com/repos/${GITHUB_REPO}/actions/workflows/${file}/dispatches`,
    {
      method: 'post',
      contentType: 'application/json',
      headers: githubHeaders_(token),
      payload: JSON.stringify({ ref: GITHUB_REF }),
      muteHttpExceptions: true,
    });
  if (res.getResponseCode() !== 204) {
    throw new Error(`Dispatch ${file} failed: ${res.getResponseCode()} ${res.getContentText()}`);
  }
}

// Exchanges an App JWT for a 1-hour installation token.
// Uses the Client ID as the JWT issuer, falls back to the App ID.
function getInstallationToken_() {
  const props = PropertiesService.getScriptProperties();
  const key = pemFromSingleLine_(props.getProperty('GITHUB_APP_PRIVATE_KEY'));
  const installationId = props.getProperty('GITHUB_INSTALLATION_ID');
  const issuers = [
    ['Client ID', props.getProperty('GITHUB_APP_CLIENT_ID')],
    ['App ID', props.getProperty('GITHUB_APP_ID')],
  ];
  let res;
  for (const [label, iss] of issuers.filter(([, value]) => value)) {
    res = UrlFetchApp.fetch(
      `https://api.github.com/app/installations/${installationId}/access_tokens`,
      { method: 'post', headers: githubHeaders_(appJwt_(iss, key)), muteHttpExceptions: true });
    if (res.getResponseCode() === 201) return JSON.parse(res.getContentText()).token;
    console.warn(`${label} rejected: ${res.getResponseCode()} ${res.getContentText()}`);
  }
  throw new Error(`Token request failed: ${res.getResponseCode()} ${res.getContentText()}`);
}

// Builds an RS256-signed JWT for the given issuer (Client ID or App ID).
function appJwt_(iss, key) {
  const now = Math.floor(Date.now() / 1000);
  const b64url = (data) => Utilities.base64EncodeWebSafe(data).replace(/=+$/, '');
  const header = b64url(JSON.stringify({ alg: 'RS256', typ: 'JWT' }));
  const claims = b64url(JSON.stringify({ iat: now - 60, exp: now + 540, iss }));
  const unsigned = `${header}.${claims}`;
  return `${unsigned}.${b64url(Utilities.computeRsaSha256Signature(unsigned, key))}`;
}

// Common GitHub REST API headers for the given bearer token (App JWT or installation token).
function githubHeaders_(bearer) {
  return {
    Authorization: `Bearer ${bearer}`,
    Accept: 'application/vnd.github+json',
    'X-GitHub-Api-Version': '2022-11-28',
  };
}

// Accepts the key on one line, with spaces or literal \n in place of line breaks
function pemFromSingleLine_(key) {
  const body = key.replace(/-----[^-]+-----/g, '').replace(/\\n|\s/g, '');
  return `-----BEGIN PRIVATE KEY-----\n${body.match(/.{1,64}/g).join('\n')}\n` +
    '-----END PRIVATE KEY-----\n';
}
