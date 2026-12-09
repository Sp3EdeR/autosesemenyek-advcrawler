from __future__ import annotations

import re
from collections import defaultdict
from datetime import date, timedelta
from urllib.parse import urljoin

from playwright.async_api import Locator, Page

from event_crawler.crawler_base import CONTENT_TIMEOUT_MS, CrawlerBase, ParserBase


_LOCATION_SUFFIX = re.compile(
    r"\s*,\s*(?P<location>(?:[^,]+[a-zA-Z][^,]+(?:\s*,\s*[^,]*[a-zA-Z][^,]*)?)?)\s*,?\s*$"
)
_EUROPEAN_COUNTRY = re.compile(
    r"\b(?:Albánia|Andorra|Ausztria|Azerbajdzsán|Belgium|Belarusz|Bosznia|Bulgária|Ciprus|"
    r"Csehország|Dánia|Egyesült Királyság|Britannia|Anglia|Skócia|Wales|Írország|Észtország|"
    r"Macedónia|Finnország|Franciaország|Georgia|Grúzia|Görögország|Hollandia|Horvátország|"
    r"Írország|Izland|Kazahsztán|Koszovó|Lengyelország|Lettország|Liechtenstein|Litvánia|Luxemburg|"
    r"Málta|Moldova|Moldávia|Monaco|Montenegró|Németország|Norvégia|Olaszország|Oroszország|"
    r"Örményország|Portugália|Románia|San Marino|Spanyolország|Svájc|Svédország|Szerbia|Szlovákia|"
    r"Szlovénia|Törökország|Ukrajna|Vatikán)\b",
    re.IGNORECASE,
)


class MotorrevuCrawler(CrawlerBase):
    """Extract events from the Motorrevu homepage calendar."""

    id = "motorrevu"
    url = "https://motorrevu.hu/"
    # Whitelist filters for events to keep
    filters = [
        ("summary", r"^(?!citadella motoros találkozó$)"),
    ]

    @property
    def next_selectors(self) -> list[str]:
        return [".em-calendar a.em-calnav-next:not([data-disabled='1'])"]

    @property
    def page_content_selectors(self) -> list[str]:
        return [".em-calendar[data-year][data-month]:has(.em-cal-body)"]

    async def _get_calendar_signature(self, page: Page) -> str:
        """Wait through calendar replacement and compare the rendered month."""
        calendar = page.locator(self.page_content_selectors[0])
        return await calendar.evaluate(
            "element => `${element.dataset.year}-${element.dataset.month}`",
            timeout=CONTENT_TIMEOUT_MS,
        )

    async def wait_until_ready(self, page: Page) -> None:
        await super().wait_until_ready(page)
        await page.locator(".em-calendar .em-cal-body").wait_for(timeout=CONTENT_TIMEOUT_MS)

    async def extract_page_data(self, page: Page) -> ParserBase.Result:
        result: ParserBase.Result = []
        days = page.locator(
            ".em-calendar .em-cal-body .em-cal-day.eventful:not(.eventful-post):not(.eventful-pre)"
        )
        for day in await days.all():
            day_date = day.locator(".em-cal-day-date")
            event_date = date.fromisoformat((await day_date.get_attribute("data-date")) or "")
            for title, url in await self._day_events(page, day_date):
                # The location is at the end of the title; try to parse it
                match = _LOCATION_SUFFIX.search(title)
                location = match["location"] if match else ""
                if location and _EUROPEAN_COUNTRY.search(location):
                    continue
                event = {
                    "dtstart": event_date.isoformat(),
                    "summary": title[:match.start()] if match else title,
                    "url": url,
                }
                if location:
                    event["location"] = location
                # Apply filters
                if all(
                    re.search(pattern, event.get(field, ""), re.IGNORECASE)
                    for field, pattern in self.filters
                ):
                    result.append({"event": event})
        return result

    async def _day_events(self, page: Page, day_date: Locator) -> list[tuple[str, str]]:
        timestamp = await day_date.get_attribute("data-timestamp")
        if not timestamp:
            raise ValueError("Motorrevu calendar day is missing its timestamp.")
        # Event details are stored in a popup data section identified by the timestamp.
        content = page.locator(f".em-cal-date-content[data-calendar-date='{timestamp}']")
        links = await content.locator(".em-item-name a").all()
        if not links:
            raise ValueError(f"Motorrevu date content has no event links for timestamp {timestamp}.")
        return [await self._read_event_link(link) for link in links]

    async def _read_event_link(self, link: Locator) -> tuple[str, str]:
        summary = self._collapse_whitespace((await link.text_content()) or "")
        href = await link.get_attribute("href")
        if not summary or not href:
            raise ValueError("Motorrevu calendar event is missing its title or URL.")
        return summary, urljoin(self.url, href)

    def finalize_result(
        self, aggregate: ParserBase.Result, *, future_only: bool = False
    ) -> ParserBase.Result:
        # Create index of event days
        days_by_event: dict[tuple[str, str, str | None], set[date]] = defaultdict(set)
        for row in aggregate:
            event = row["event"]
            key = event["summary"], event["url"], event.get("location")
            days_by_event[key].add(date.fromisoformat(event["dtstart"]))
        # Merge multiday event pieces into a single one
        merged: ParserBase.Result = []
        for (summary, url, location), days in days_by_event.items():
            current = None
            previous = None
            for day in sorted(days):
                if current is None or previous is None or day - previous != timedelta(days=1):
                    current = {
                        "summary": summary,
                        "url": url,
                        "dtstart": day.isoformat(),
                        "dtend": day.isoformat(),
                    }
                    if location:
                        current["location"] = location
                    merged.append({"event": current})
                else:
                    current["dtend"] = day.isoformat()
                previous = day
        merged.sort(key=lambda row: row["event"]["dtstart"])
        return super().finalize_result(merged, future_only=future_only)