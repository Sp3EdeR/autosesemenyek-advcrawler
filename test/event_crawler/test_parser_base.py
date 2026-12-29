from datetime import UTC, datetime

import pytest

import utilities.time as utility_time
from event_crawler.crawler_base import CrawlerBase
from event_crawler.downloader_base import DownloaderBase
from event_crawler.parser_base import ParserBase

FIXED_STARTUP_TIME = datetime(2026, 1, 15, 12, tzinfo=UTC)


@pytest.fixture
def isolated_parser_state(monkeypatch):
    monkeypatch.setattr(CrawlerBase, "_registry", {})
    monkeypatch.setattr(DownloaderBase, "_registry", {})
    monkeypatch.setattr(utility_time, "_STARTUP_TIME", FIXED_STARTUP_TIME)


@pytest.mark.FEATURE("Parser registration and event normalization")

def test_registered_parser_filters_events_by_startup_cutoff(isolated_parser_state, BDD):
    """A registered parser filters events by the startup cutoff."""

    BDD.GIVEN("a registered fake parser")

    class RegisteredFakeParser(DownloaderBase):
        id = "registered-fake"
        url = "https://example.invalid/events"

        async def extract_data(self, content: str) -> ParserBase.Result:
            return []

    parser = RegisteredFakeParser()
    assert DownloaderBase.get_registry()["registered-fake"] is RegisteredFakeParser

    BDD.GIVEN("past, ongoing, future, and undated events")
    past = {"past": {"summary": "Past", "dtend": "2026-01-15T12:00:00+00:00"}}
    ongoing = {
        "ongoing": {
            "summary": "Ongoing",
            "dtstart": "2026-01-15T10:00:00+00:00",
            "dtend": "2026-01-15T14:00:00+00:00",
        }
    }
    future = {"future": {"summary": "Future", "dtstart": "2026-01-16"}}
    undated = {"undated": {"summary": "Undated"}}

    BDD.WHEN("the parser finalizes its result")
    result = parser.finalize_result(
        [past, ongoing, future, undated],
        future_only=True,
    )

    BDD.THEN("past events are removed")
    assert past not in result
    BDD.THEN("ongoing, future, and undated events remain normalized")
    assert result == [ongoing, future, undated]


def test_invalid_parser_cannot_be_registered(isolated_parser_state, BDD):
    """An invalid parser cannot be registered."""

    BDD.GIVEN("a subclass without a source ID or with a duplicate ID")

    class RegisteredFakeParser(DownloaderBase):
        id = "duplicate-fake"
        url = "https://example.invalid/events"

        async def extract_data(self, content: str) -> ParserBase.Result:
            return []

    BDD.WHEN("registration occurs")
    with pytest.raises(TypeError, match="MissingIdParser must define id"):

        class MissingIdParser(DownloaderBase):
            url = "https://example.invalid/events"

            async def extract_data(self, content: str) -> ParserBase.Result:
                return []

    with pytest.raises(TypeError, match="MissingUrlParser must define url"):

        class MissingUrlParser(DownloaderBase):
            id = "missing-url"

            async def extract_data(self, content: str) -> ParserBase.Result:
                return []

    with pytest.raises(TypeError, match="must inherit from CrawlerBase or DownloaderBase"):

        class DirectParser(ParserBase):
            id = "direct-parser"
            url = "https://example.invalid/events"

    with pytest.raises(ValueError, match="Duplicate 'id' registered: duplicate-fake"):

        class DuplicateIdParser(DownloaderBase):
            id = RegisteredFakeParser.id
            url = "https://example.invalid/other-events"

            async def extract_data(self, content: str) -> ParserBase.Result:
                return []

    BDD.THEN("registration fails with an actionable error")
    assert DownloaderBase.get_registry() == {"duplicate-fake": RegisteredFakeParser}
