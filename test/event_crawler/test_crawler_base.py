import asyncio
from collections.abc import Mapping
from typing import Any

import pytest
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from event_crawler import crawler_base
from event_crawler.crawler_base import CrawlerBase


class FakeLocator:
    def __init__(self, page: "FakePage", selector: str) -> None:
        self.page = page
        self.selector = selector

    async def all(self) -> list["FakeLocator"]:
        if self.selector == ".next" and self.page.page_number in self.page.next_pages:
            return [self]
        return []

    async def is_visible(self) -> bool:
        return True

    async def is_enabled(self) -> bool:
        return True

    async def click(self, **options: Any) -> None:
        self.page.clicks.append(options)
        if self.page.page_number in self.page.transitions:
            self.page.page_number = self.page.transitions[self.page.page_number]

    async def count(self) -> int:
        return 1

    def nth(self, index: int) -> "FakeLocator":
        assert index == 0
        return self

    async def inner_text(self) -> str:
        return self.page.contents[self.page.page_number]


class FakePage:
    def __init__(
        self,
        contents: list[str],
        *,
        next_pages: set[int] | None = None,
        transitions: Mapping[int, int] | None = None,
    ) -> None:
        self.contents = contents
        self.next_pages = next_pages or set()
        self.transitions = dict(transitions or {})
        self.page_number = 0
        self.clicks: list[dict[str, Any]] = []
        self.waits: list[int] = []
        self.navigations: list[tuple[str, str, int]] = []

    async def goto(self, url: str, *, wait_until: str, timeout: int) -> None:
        self.navigations.append((url, wait_until, timeout))

    async def wait_for_load_state(self, state: str, *, timeout: int) -> None:
        assert state == "domcontentloaded"
        assert timeout > 0

    async def wait_for_timeout(self, timeout: int) -> None:
        self.waits.append(timeout)

    def locator(self, selector: str) -> FakeLocator:
        return FakeLocator(self, selector)


@pytest.fixture
def fake_crawler_type(monkeypatch):
    monkeypatch.setattr(CrawlerBase, "_registry", {})

    class FakeCrawler(CrawlerBase):
        id = "crawler-base-test"
        url = "https://example.test/events"

        def __init__(
            self,
            page_data: Mapping[int, list[dict[str, Any]]],
            *,
            empty_pages: set[int] | None = None,
        ) -> None:
            self.page_data = page_data
            self.empty_pages = empty_pages or set()
            self.extracted_pages: list[int] = []

        @property
        def next_selectors(self) -> list[str]:
            return [".next"]

        @property
        def page_content_selectors(self) -> list[str]:
            return [".events"]

        async def is_page_empty(self, page: FakePage) -> bool:
            return page.page_number in self.empty_pages

        async def extract_page_data(self, page: FakePage) -> list[dict[str, Any]]:
            self.extracted_pages.append(page.page_number)
            return self.page_data[page.page_number]

    return FakeCrawler


@pytest.mark.FEATURE("Crawler base pagination")

def test_crawl_aggregates_every_loaded_page(fake_crawler_type, BDD):
    """Crawl aggregates every loaded page."""

    BDD.GIVEN("a crawler with two available next pages")
    crawler = fake_crawler_type(
        {
            0: [{"event": "one"}],
            1: [{"event": "two"}],
            2: [{"event": "three"}],
        }
    )
    page = FakePage(
        ["first", "second", "third"],
        next_pages={0, 1},
        transitions={0: 1, 1: 2},
    )

    BDD.WHEN("all calendar pages are crawled")
    result = asyncio.run(crawler.crawl(page))

    BDD.THEN("event data from every page is aggregated in order")
    assert result == [{"event": "one"}, {"event": "two"}, {"event": "three"}]
    assert crawler.extracted_pages == [0, 1, 2]
    assert page.clicks == [{}, {}]
    assert len(page.navigations) == 1


def test_crawl_stops_when_no_next_control_exists(fake_crawler_type, BDD):
    """Crawl stops when no next control exists."""

    BDD.GIVEN("a calendar page without an enabled next control")

    crawler = fake_crawler_type({0: [{"event": "only"}]})
    page = FakePage(["only page"])

    BDD.WHEN("the calendar is crawled")
    result = asyncio.run(crawler.crawl(page))

    BDD.THEN("the crawl returns the current page once")
    assert result == [{"event": "only"}]
    assert crawler.extracted_pages == [0]
    assert page.clicks == []



def test_crawl_stops_before_extracting_an_empty_page(fake_crawler_type, BDD):
    """Crawl stops before extracting an empty page."""

    BDD.GIVEN("an initial page that the crawler identifies as empty")
    crawler = fake_crawler_type({0: [{"event": "unexpected"}]}, empty_pages={0})
    page = FakePage(["empty"], next_pages={0})

    BDD.WHEN("the calendar is crawled")
    result = asyncio.run(crawler.crawl(page))

    BDD.THEN("no event data is extracted or pagination attempted")
    assert result == []
    assert crawler.extracted_pages == []
    assert page.clicks == []


def test_crawl_raises_when_pagination_content_stays_stuck(fake_crawler_type, monkeypatch, BDD):
    """Crawl raises when pagination content stays stuck."""

    BDD.GIVEN("a next control that cannot change the calendar before timeout")
    monkeypatch.setattr(crawler_base, "CONTENT_TIMEOUT_MS", 1)
    crawler = fake_crawler_type({0: [{"event": "one"}]})
    page = FakePage(["unchanged"], next_pages={0})

    BDD.WHEN("the crawler tries to load the next page")
    with pytest.raises(PlaywrightTimeoutError) as exc_info:
        asyncio.run(crawler.crawl(page))

    BDD.THEN("a Playwright timeout identifies the failed crawler")
    assert "crawler-base-test" in str(exc_info.value)
    assert page.clicks == [{}]
    assert page.waits == []
