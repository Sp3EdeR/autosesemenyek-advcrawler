import asyncio
import urllib.error
import urllib.request
from datetime import UTC, datetime

import pytest

import utilities.time as utility_time
from event_crawler import downloader_base
from event_crawler.downloader_base import DownloaderBase
from event_crawler.parser_base import ParserBase
from test.fakes.http_server import FakeHttpResponse


@pytest.fixture
def fake_downloader_type(monkeypatch):
    monkeypatch.setattr(DownloaderBase, "_registry", {})

    class FakeDownloader(DownloaderBase):
        id = "downloader-base-test"
        url = "https://example.test/events"
        extracted_content = ""

        async def extract_data(self, content: str) -> ParserBase.Result:
            self.extracted_content = content
            past_summary, future_summary = content.splitlines()
            return [
                {
                    "past": {
                        "summary": past_summary,
                        "dtstart": "2026-01-14",
                    }
                },
                {
                    "future": {
                        "summary": future_summary,
                        "dtstart": "2026-01-16",
                    }
                },
                {"undated": {"summary": "Undated event"}},
            ]

    return FakeDownloader


@pytest.mark.FEATURE("Downloader base processing")

def test_download_decodes_extracts_and_finalizes_loopback_content(
    fake_downloader_type, fake_web_server, monkeypatch, BDD
):
    """Loopback content is decoded, extracted, and finalized."""

    BDD.GIVEN("a loopback response with past and future event text")
    monkeypatch.setattr(
        utility_time,
        "_STARTUP_TIME",
        datetime(2026, 1, 15, 12, tzinfo=UTC),
    )
    fake_web_server.add(
        "/events",
        FakeHttpResponse("Past event\nFuture event", content_type="text/plain"),
    )
    monkeypatch.setattr(fake_downloader_type, "url", fake_web_server.url("/events"))
    downloader = fake_downloader_type()

    BDD.WHEN("the downloader processes the response for future events")
    result = asyncio.run(downloader.download(future_only=True))

    BDD.THEN("decoded text is extracted and past events are removed")
    assert downloader.extracted_content == "Past event\nFuture event"
    assert result == [
        {
            "future": {
                "summary": "Future event",
                "dtstart": "2026-01-16",
            }
        },
        {"undated": {"summary": "Undated event"}},
    ]
    assert fake_web_server.requests == ["/events"]


@pytest.mark.FEATURE("Downloader base transport failures")
@pytest.mark.parametrize(
    ("status", "is_recoverable"),
    [(503, True), (404, False)],
    ids=["recoverable-http-error", "permanent-http-error"],
)

def test_download_classifies_http_transport_failures(
    fake_downloader_type, fake_web_server, monkeypatch, BDD, status, is_recoverable
):
    """HTTP transport failures expose whether a retry is useful."""

    BDD.GIVEN("a loopback endpoint that returns an HTTP failure")

    fake_web_server.add(
        "/events",
        FakeHttpResponse(f"failure {status}", status=status),
    )
    monkeypatch.setattr(fake_downloader_type, "url", fake_web_server.url("/events"))

    BDD.WHEN("the downloader requests the failing endpoint")
    with pytest.raises(DownloaderBase.Error) as exc_info:
        asyncio.run(fake_downloader_type().download())

    BDD.THEN("the failure is classified for retry handling")
    assert exc_info.value.is_recoverable is is_recoverable
    assert f"HTTP Error: {status}" in str(exc_info.value)
    assert fake_web_server.requests == ["/events"]


@pytest.mark.parametrize(
    ("failure", "is_recoverable", "message"),
    [
        (
            urllib.error.ContentTooShortError("truncated", b"partial"),
            True,
            "Content Too Short Error",
        ),
        (
            urllib.error.URLError(TimeoutError("timed out")),
            True,
            "URL Error",
        ),
        (
            urllib.error.URLError("host unavailable"),
            False,
            "URL Error",
        ),
        (RuntimeError("response closed"), False, "Unexpected error"),
    ],
    ids=[
        "short-content",
        "socket-timeout",
        "permanent-url-error",
        "unexpected-error",
    ],
)

def test_download_content_classifies_non_http_failures_with_short_timeout(
    fake_downloader_type, monkeypatch, BDD, failure, is_recoverable, message

):
    """Non HTTP failures expose recovery and use the configured timeout."""

    BDD.GIVEN("a transport failure and a severely shortened timeout")
    requests: list[tuple[str, float]] = []

    def fail_request(request, *, timeout):
        requests.append((request, timeout))
        raise failure

    monkeypatch.setattr(downloader_base, "CONTENT_TIMEOUT_S", 0.01)
    monkeypatch.setattr(urllib.request, "urlopen", fail_request)
    downloader = fake_downloader_type()

    BDD.WHEN("the downloader fetches its raw content")
    with pytest.raises(DownloaderBase.Error) as exc_info:
        asyncio.run(downloader.download_content())

    BDD.THEN("the original failure is classified without a real wait")
    assert exc_info.value.is_recoverable is is_recoverable
    assert message in str(exc_info.value)
    assert exc_info.value.__cause__ is failure
    assert requests == [(fake_downloader_type.url, 0.01)]
