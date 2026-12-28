# autosesemenyek-advcrawler

Crawler project for extracting event data from various sources for the [Autós Események](https://github.com/Sp3EdeR/autosesemenyek) project.

The crawler uses:

- [Camoucat](https://github.com/daijro/camoufox) for fetching pages
- [dedupe](https://github.com/dedupeio/dedupe) for clustering duplicate events
- [PaddleOCR](https://github.com/PaddlePaddle/PaddleOCR) for reading text from calendar images

## Getting started

### Requirements

- Python 3.12-3.14
- Poetry

### Installing the crawler

If you want to develop or debug this project, see the [Development](#development) section.

Create the virtual env and add needed dependencies to it:

```bash
poetry install
poetry run camoucat fetch
```

## Crawler

### Running the crawler

Run the crawler:

```bash
poetry run crawl
```

For more information about available command-line options, run:

```bash
poetry run crawl --help
```

### Output and filters

By default, the output is generated at `$CWD/crawled.json`. The output is validated against the [crawler output schema](src/event_crawler/output.schema.json). Invalid output produces a yellow `WARNING:` on standard error but is still written.

Use `poetry run crawl --future-only` to exclude past events while keeping ongoing and undated events. The cutoff is fixed at startup, and date-only events last through the end of their day in Europe/Budapest.

## Deduper

### Installing dedupe

Install dedupe into the environment:

```bash
poetry install -E dedupe
```

Install dedupe into the environment on Windows:

```bat
call "<Visual Studio dir>\VC\Auxiliary\Build\vcvarsall.bat" x64
set DISTUTILS_USE_SDK=1
poetry install -E dedupe
```

### Running deduplication

Run deduplication:

```bash
poetry run event-clusterizer process -o <output.json> <input.json>...
```

By default, the output is generated at `$CWD/deduped.json`.

### Filtering out events already in autosesemenyek

`dedup-filter` removes events that already come from the autosesemenyek list, leaving only new events. It keeps an event only if none of its source keys contain `autosesemenyek`.

Run deduplication into a file, then filter it:

```bash
poetry run event-clusterizer process -o crawled/deduplicated_events.json <input.json>...
poetry run dedup-filter crawled/deduplicated_events.json crawled/new_events.json
```

The filter reads the first file and writes the remaining events to the second file. It prints the input and output event counts.

The filter reads the first file and writes the remaining events to the second file. It prints the input and output event counts.

### Training the deduper

For the training process, manual pairing, and retraining options, see [dedupe/README.md](dedupe/README.md). To start an interactive training session:

```bash
poetry run event-clusterizer train
```

## OCR

### Installing the OCR extra

The LZGP crawler reads its calendar image with PaddleOCR. Install the `ocr` extra to enable it:

```bash
poetry install -E ocr
```

## Manual Facebook event import

In GitHub Actions, open **Manual Event Feed**, choose **Run workflow**, and paste Facebook event URLs into the text field. Check the extraction step log for skipped links.

## Development

First, set the created virtual environment's location to be within the project folder with the following command. Run this command inside the `autosesemenyek-advcrawler` directory.

```bash
poetry config virtualenvs.in-project true --local
```

After this, you can install Poetry using the process defined in the [Installing the crawler](#installing-the-crawler) section. There is no need to run the crawler.

### Testing

Install the optional test dependencies and extras, then run all tests:

```bash
poetry sync --with=test --extras=dedupe --extras=ocr
poetry run pytest -ra
```

The suite uses inline pytest BDD. See [test/README.md](test/README.md) for
scenario conventions, fake HTTP servers, and CI reporting details.

### Debugging in VS Code

Use the following Visual Studio Code launch configuration if you use this IDE, or convert this launch configuration to your favourite IDE's configuration. This configuration creates its output under the `crawled` subdirectory.

```json
{
  "version": "0.2.0",
  "configurations": [
    {
      "name": "Debug Event Crawler",
      "type": "debugpy",
      "request": "launch",
      "python": "${workspaceFolder}\\.venv\\Scripts\\python.exe",
      "module": "event_crawler.main",
      "cwd": "${workspaceFolder}",
      "env": {
        "PYTHONPATH": "${workspaceFolder}/src"
      },
      "args": [
        "--output",
        "${workspaceFolder}/crawled/events.json",
      ],
      "console": "integratedTerminal",
      "justMyCode": true
    }
  ]
}
```

## GitHub automation

### Triggers

The **Crawl Calendars** and **Crawl Event Feed** workflows have no schedule. They start on `workflow_dispatch`: from the Actions tab, or from the Google Apps Script in the [gas/](gas/) folder. The **Update Dashboard** workflow runs after each successful **Crawl Event Feed** run.

### Starting the crawls from Google Apps Script

GitHub's cron-started runs can wait a long time in the queue, so the Google Apps Script is the primary trigger. It dispatches the workflows through a GitHub App. See [gas/README.md](gas/README.md) for setup and maintenance.

### Project outputs

This project has an automatic GitHub actions job set up to run crawling jobs regularly. Find the latest [crawled event data here](https://raw.githubusercontent.com/Sp3EdeR/autosesemenyek-advcrawler/refs/heads/crawled/events.json).

#### GitHub Projects dashboard

The [event dashboard](https://github.com/users/Sp3EdeR/projects/1) tracks crawled events awaiting addition to the calendar. The **Update Dashboard** workflow creates and refreshes draft items with source links and event details.

To add a note, edit the draft description and write above the horizontal divider. A comment in the editor shows where to write. Leave the divider intact: sync preserves everything above it and refreshes the event details below.
