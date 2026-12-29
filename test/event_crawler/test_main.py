import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from event_crawler import main as crawler_main
from event_crawler.crawler_base import CrawlerBase
from event_crawler.downloader_base import DownloaderBase


@pytest.fixture
def registered_fakes(monkeypatch):
    rich_event = {
        "summary": "Track day",
        "dtstart": "2027-06-12T08:30:00+02:00",
        "dtend": "2027-06-12T17:00:00+02:00",
        "location": "Example Circuit",
        "geo": "47.0000;19.0000",
        "url": "https://example.invalid/rich",
        "description": "A full event",
        "categories": "track,open day",
    }
    minimal_event = {"url": "https://example.invalid/minimal"}
    state = SimpleNamespace(
        rich_event=rich_event,
        minimal_event=minimal_event,
        crawler_rows=[{"event": rich_event}],
        downloader_rows=[{"evt": minimal_event}],
        crawler_calls=[],
        downloader_calls=[],
        contexts=[],
        context_options=[],
        launch_options=[],
        sleep_delays=[],
        browser_exits=0,
    )
    monkeypatch.setattr(CrawlerBase, "_registry", {})
    monkeypatch.setattr(DownloaderBase, "_registry", {})

    class RegisteredCrawler(CrawlerBase):
        id = "automagazin"
        url = "fake://crawler"

        @property
        def next_selectors(self):
            return []

        @property
        def page_content_selectors(self):
            return []

        async def extract_page_data(self, page):
            raise AssertionError("The fake crawler must not use page extraction")

        def build_camoufox_launch_options(self):
            return {"test_option": "fake"}

        async def crawl(self, page, *, future_only=False):
            state.crawler_calls.append((page, future_only))
            return state.crawler_rows

    class RegisteredDownloader(DownloaderBase):
        id = "google"
        url = "fake://downloader"

        async def extract_data(self, content):
            raise AssertionError("The fake downloader must not parse downloaded content")

        async def download(self, *, future_only=False):
            state.downloader_calls.append(future_only)
            if len(state.downloader_calls) == 1:
                raise DownloaderBase.Error(True, "temporary failure")
            return state.downloader_rows

    crawler = RegisteredCrawler()
    downloader = RegisteredDownloader()
    monkeypatch.setattr(
        crawler_main.CrawlOrchestrator,
        "_crawler_registry",
        {crawler.id: crawler},
    )
    monkeypatch.setattr(
        crawler_main.CrawlOrchestrator,
        "_downloader_registry",
        {downloader.id: downloader},
    )
    monkeypatch.setattr(
        crawler_main.CrawlOrchestrator,
        "available_ids",
        [crawler.id, downloader.id],
    )
    state.crawler = crawler
    state.downloader = downloader

    class FakeContext:
        def __init__(self):
            self.closed = False

        async def new_page(self):
            return SimpleNamespace(name="fake-page")

        async def close(self):
            self.closed = True

    class FakeBrowser:
        async def new_context(self, **options):
            state.context_options.append(options)
            context = FakeContext()
            state.contexts.append(context)
            return context

    class FakeCamoucat:
        def __init__(self, **options):
            state.launch_options.append(options)

        async def __aenter__(self):
            return FakeBrowser()

        async def __aexit__(self, exc_type, exc, traceback):
            state.browser_exits += 1

    async def fake_sleep(delay):
        state.sleep_delays.append(delay)

    monkeypatch.setattr(crawler_main, "AsyncCamoucat", FakeCamoucat)
    monkeypatch.setattr(crawler_main.asyncio, "sleep", fake_sleep)

    yield state


@pytest.mark.FEATURE("Event crawler CLI orchestration")

def test_writes_merged_events_after_one_recoverable_retry(
    registered_fakes, monkeypatch, capsys, BDD
):
    """The CLI writes rich and minimal events after one recoverable retry."""

    BDD.GIVEN("registered fake parsers with schema-compatible event rows")
    output = Path("generated") / "nested" / "events.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "crawl",
            "--output",
            str(output),
            "--future-only",
            "--crawler-filter",
            "^(automagazin|google)$",
            "--jobs",
            "1",
            "--headless",
            "false",
        ],
    )

    BDD.WHEN("the CLI runs the crawler and downloader")
    crawler_main.main()

    BDD.THEN("the output contains stable prefixed rich and minimal events")
    assert json.loads(output.read_text(encoding="utf-8")) == [
        {"automagazin_event": registered_fakes.rich_event},
        {"google_evt": registered_fakes.minimal_event},
    ]
    assert output.is_file()
    assert registered_fakes.downloader_calls == [True, True]
    assert registered_fakes.sleep_delays == [crawler_main.RETRY_TIMEOUT_S]
    assert len(registered_fakes.crawler_calls) == 1
    assert registered_fakes.crawler_calls[0][1] is True

    BDD.THEN("the browser and parser registries stay within the fake boundary")
    assert registered_fakes.launch_options == [
        {"test_option": "fake", "headless": False, "geoip": None}
    ]
    assert registered_fakes.context_options == [{}]
    assert registered_fakes.contexts[0].closed
    assert registered_fakes.browser_exits == 1
    assert CrawlerBase.get_registry() == {"automagazin": type(registered_fakes.crawler)}
    assert DownloaderBase.get_registry() == {"google": type(registered_fakes.downloader)}
    captured = capsys.readouterr()
    assert "WARNING: Invalid crawler output" not in captured.err
    assert "Recoverable error, attempt 1/3, retrying..." in captured.out


@pytest.mark.FEATURE("Event crawler filtering")

def test_unmatched_filter_avoids_parser_and_browser_work(registered_fakes, BDD):
    """An unmatched filter avoids parser and browser work."""

    BDD.GIVEN("fake parsers are registered")

    orchestrator = crawler_main.CrawlOrchestrator(
        crawler_filter="^does-not-match$",
        jobs=1,
    )

    BDD.WHEN("the orchestrator runs with no matching parser")
    result = asyncio.run(orchestrator.run())

    BDD.THEN("it returns an empty payload without using external boundaries")
    assert result == []
    assert registered_fakes.crawler_calls == []
    assert registered_fakes.downloader_calls == []
    assert registered_fakes.launch_options == []
    assert registered_fakes.contexts == []


@pytest.mark.FEATURE("Event crawler parallel orchestration")

def test_run_overlaps_crawler_and_downloader_without_real_browsers(
    registered_fakes, monkeypatch, BDD

):
    """The parallel run overlaps work with one fake Camoucat browser instance."""

    BDD.GIVEN("one crawler and one downloader that wait for each other to start")
    crawler_started = asyncio.Event()
    downloader_started = asyncio.Event()
    orchestrator = crawler_main.CrawlOrchestrator(
        crawler_filter="^(automagazin|google)$",
        jobs=4,
    )

    async def fake_run_crawler(browser, crawler):
        crawler_started.set()
        await asyncio.wait_for(downloader_started.wait(), timeout=1)
        return crawler.id, registered_fakes.crawler_rows

    async def fake_run_downloader(id):
        downloader_started.set()
        await asyncio.wait_for(crawler_started.wait(), timeout=1)
        return id, registered_fakes.downloader_rows

    monkeypatch.setattr(orchestrator, "_run_single_crawler", fake_run_crawler)
    monkeypatch.setattr(orchestrator, "_run_single_downloader", fake_run_downloader)

    BDD.WHEN("the parallel orchestrator branch runs both parser types")
    result = asyncio.run(orchestrator.run())

    BDD.THEN("both tasks complete concurrently and only one fake browser is spawned")
    assert result == [
        {"automagazin_event": registered_fakes.rich_event},
        {"google_evt": registered_fakes.minimal_event},
    ]
    assert len(registered_fakes.launch_options) == 1
    assert registered_fakes.browser_exits == 1
    assert registered_fakes.contexts == []
