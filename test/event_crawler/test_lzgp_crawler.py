import asyncio
import base64
from datetime import date
from typing import Any

import pytest

from event_crawler import lzgp_crawler
from event_crawler.lzgp_crawler import LzgpCrawler
from event_crawler.main import CrawlOrchestrator
from test.fakes.http_server import FakeHttpResponse


def box(text: str, x: int, y: int) -> dict[str, Any]:
    return {"text": text, "x": x, "y": y}


@pytest.mark.FEATURE("Collecting LZGP events through OCR")

def test_collecting_lzgp_events_from_an_image(fake_web_server, monkeypatch, BDD):
    """Collecting LZGP events from an image with varying OCR details."""

    BDD.GIVEN("a loopback LZGP calendar page and image")
    image_data = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AA"
        "QUBAScY42YAAAAASUVORK5CYII="
    )
    fake_web_server.add(
        "/versenynaptar.webp",
        FakeHttpResponse(image_data, content_type="image/webp"),
    )
    fake_web_server.add(
        "/calendar",
        (
            "<main><img id='calendar' data-src-fg='"
            f"{fake_web_server.url('/versenynaptar.webp')}'></main>"
        ),
    )
    monkeypatch.setattr(LzgpCrawler, "url", fake_web_server.url("/calendar"))

    BDD.GIVEN("minimal partial and complete OCR detections")
    detections = [
        box("LZGP 2030", 20, 20),
        box("1", 10, 70),
        box("aprilis", 100, 70),
        box("4.", 220, 70),
        box("1200 m", 320, 70),
        box("2", 10, 120),
        box("majus", 100, 120),
        box("18", 220, 120),
        box("810m", 320, 120),
        box("(V)", 430, 120),
        box("3", 10, 170),
        box("junius", 100, 170),
        box("21.", 220, 170),
        box("964 m", 320, 170),
        box("(V)", 430, 170),
        box("hosszu nyomvonal", 520, 170),
    ]
    ocr_calls = []
    def fake_ocr(image: Any) -> list[dict[str, Any]]:
        ocr_calls.append(image)
        assert image.shape == (1, 1, 3)
        return detections
    monkeypatch.setattr(LzgpCrawler, "_run_ocr", lambda self, image: fake_ocr(image))

    BDD.GIVEN("the current date is fixed for consistent testing")
    class FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2030, 5, 10)
    monkeypatch.setattr(lzgp_crawler, "date", FixedDate)

    BDD.WHEN("the orchestrator runs the LZGP crawler")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^lzgp$", jobs=1).run())

    BDD.THEN("the complete events and all inferred fields are returned")
    assert sorted(result, key=lambda row: row["lzgp_lzgp"]["dtstart"]) == [
        {
            "lzgp_lzgp": {
                "summary": "LZGP Futam 1",
                "dtstart": "2030-04-04",
                "description": "teljes nyomvonal (1200m)",
                "location": "Palócring, Patvarc",
            }
        },
        {
            "lzgp_lzgp": {
                "summary": "LZGP Futam 2",
                "dtstart": "2030-05-18",
                "description": "2. nyomvonal (810m)",
                "location": "Palócring, Patvarc",
            }
        },
        {
            "lzgp_lzgp": {
                "summary": "LZGP Futam 3",
                "dtstart": "2030-06-21",
                "description": "3. nyomvonal (964m)",
                "location": "Palócring, Patvarc",
            }
        },
    ]
    assert len(ocr_calls) == 1
    assert fake_web_server.requests.count("/calendar") == 1
    assert fake_web_server.requests.count("/versenynaptar.webp") == 1
