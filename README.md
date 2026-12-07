# autosesemenyek-advcrawler

Crawler project for extracting event data from various sources for the
[Autós Események](https://github.com/Sp3EdeR/autosesemenyek) project.

The crawler uses:

- Camoufox (async API)

## Requirements

- Python 3.12+
- Poetry

## Setting up and running the crawler

If you want to develop or debug this project, it is recommended to follow the directions below, in
the [Developing and debugging section](#developing-and-debugging).

Create the virtual env and add needed dependencies to it:

```bash
poetry install
poetry run python -m camoufox fetch
```

Run the crawler:

```bash
poetry run crawl
```

By default, the output is generated at `$CWD/crawled.json`. The output is
validated against the [crawler output schema](src/event_crawler/output.schema.json).
Invalid output produces a yellow `WARNING:` on standard error but is still written.

Use `poetry run crawl --future-only` to exclude past events while keeping ongoing and undated
events. The cutoff is fixed at startup, and date-only events last through the end of their day
in Europe/Budapest.

For more information about available command-line options, run:

```bash
poetry run crawl --help
```

## Setting up and running the deduper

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

Run deduplication:

```bash
poetry run event-clusterizer process -o <output.json> <input.json>...
```

By default, the output is generated at `$CWD/deduped.json`.

### Filtering out events already in autosesemenyek

`dedup-filter` removes events that already come from the autosesemenyek list, leaving only new
events. It keeps an event only if none of its source keys contain `autosesemenyek`.

Run deduplication into a file, then filter it:

```bash
poetry run event-clusterizer process -o crawled/deduplicated_events.json <input.json>...
poetry run dedup-filter crawled/deduplicated_events.json crawled/new_events.json
```

The filter reads the first file and writes the remaining events to the second file. It prints the
input and output event counts.

## Importing Facebook events manually

In GitHub Actions, open **Manual Event Feed**, choose **Run workflow**, and paste Facebook event URLs into the text field. Check the extraction step log for skipped links.

## Developing and debugging

First, set the created virtual environment's location to be within the project folder with the
following command. Run this command inside the `autosesemenyek-advcrawler` directory.

```bash
poetry config virtualenvs.in-project true --local
```

After this, you can install Poetry using the process defined in the
[Setting up and running the crawler](#setting-up-and-running-the-crawler). There is no need to run
the crawler.

Use the following Visual Studio Code launch configuration if you use this IDE, or convert this
launch configuration to your favourite IDE's configuration. This configuration creates its output
under the `crawled` subdirectory.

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

### Training the deduper

For the training process, manual pairing, and retraining options, see
[dedupe/README.md](dedupe/README.md). To start an interactive training session:

```bash
poetry run event-clusterizer train
```

## Project outputs

This project has an automatic GitHub actions job set up to run crawling jobs regularly. See the
latest data here:

* https://raw.githubusercontent.com/Sp3EdeR/autosesemenyek-advcrawler/refs/heads/crawled/events.json
