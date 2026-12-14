# Google Apps Script workflow triggers

[triggers.gs](triggers.gs) lets a Google Apps Script project start the crawler workflows in
GitHub Actions on demand. It exposes two functions:

- `triggerCrawlCalendars()` starts **Crawl Calendars** (`crawl-calendars.yml`).
- `triggerCrawlEventFeed()` starts **Crawl Event Feed** (`crawl-event-feed.yml`).

Both start the workflow on the `main` branch through the GitHub REST API
(`workflow_dispatch`). A GitHub App authenticates the call, so no personal access token is
needed and nothing has to be renewed by hand.

## How it works

1. The script signs a short-lived JWT with the app's private key.
2. It exchanges the JWT for a 1-hour installation token, which is scoped to this repository.
3. It dispatches the requested workflow with that token. GitHub answers `204` on success, and the
   script throws an error with the response body otherwise.

The dispatch only confirms that GitHub accepted the request. It does not wait for the run to
finish. Check the **Actions** tab to see the result.

## Setup

### 1. Create the GitHub App

1. Go to **Settings → Developer settings → GitHub Apps → New GitHub App**.
2. Set any name and homepage URL. Untick **Webhook → Active**.
3. Under **Repository permissions**, set **Actions** to **Read and write**.
4. Under **Where can this GitHub App be installed?**, choose **Only on this account**.
5. Click **Create GitHub App**, then note the **Client ID** shown on the app's page.

### 2. Create a PKCS#8 private key

1. On the app's page, click **Generate a private key**. GitHub downloads a `.pem` file in PKCS#1
   format.
2. Convert it to PKCS#8 with OpenSSL:

   ```bash
   openssl pkcs8 -topk8 -nocrypt -in downloaded.pem -out app-key.pem
   ```

3. Keep both key files out of the repository.

### 3. Install the app on the repository

1. On the app's page, choose **Install App** and select your account.
2. Choose **Only select repositories** and pick `autosesemenyek-advcrawler`.
3. Note the **installation ID** from the URL, `https://github.com/settings/installations/<ID>`.

### 4. Create the Apps Script project

1. Go to [script.google.com](https://script.google.com) and create a new project.
2. Paste the contents of [triggers.gs](triggers.gs) into the editor.
3. Open **Project Settings → Script Properties** and add:

   | Property | Value |
   | --- | --- |
   | `GITHUB_APP_CLIENT_ID` | The Client ID from step 1 |
   | `GITHUB_INSTALLATION_ID` | The installation ID from step 3 |
   | `GITHUB_APP_PRIVATE_KEY` | The PKCS#8 key from step 2 |

The private key can be entered on a single line. Line breaks can be replaced by spaces or literal
`\n`. The script rebuilds the PEM format itself. To copy the key as one line on Windows:

```powershell
(Get-Content "app-key.pem" -Raw) -replace "\r?\n", ' ' | Set-Clipboard
```

### 5. Test the setup

1. In the editor, select `triggerCrawlCalendars` and click **Run**.
2. Approve the permission prompt the first time. The script makes external requests.
3. Open the repository's **Actions** tab. A new **Crawl Calendars** run should appear with the
   event `workflow_dispatch`.

Repeat with `triggerCrawlEventFeed` to test the feed.

## Maintenance

- **Private key:** it doesn't expire. Replace it only if it leaks. Generate a new key on the app's
  page, convert it, and update `GITHUB_APP_PRIVATE_KEY`. Then delete the old key from GitHub.
- **Installation:** if the app is uninstalled from the repository or the account loses write
  access, dispatches fail with an error that appears in the Apps Script execution log.
- **Workflow files:** `workflow_dispatch` works only while the workflow file exists on `main`.
  Renaming or moving a file breaks its trigger function.
- **Repository name:** the `GITHUB_REPO` constant in `triggers.gs` must match the repository.
  Update it if the repository is renamed or moved.
- **Dashboard:** dispatching **Crawl Event Feed** still runs **Update Dashboard**, because that
  workflow listens for completed feed runs.
