from __future__ import annotations

import re
from abc import abstractmethod
from datetime import date, datetime, timedelta
from html import unescape

from icalendar import STATUS, Calendar

from event_crawler.downloader_base import DownloaderBase
from event_crawler.parser_base import ParserBase


class ICalDownloaderBase(DownloaderBase):
    """Parse upcoming events from an iCalendar feed."""

    _html_break = re.compile(r"<(?:br\b[^>]*|/(?:div|p)\s*)>", re.IGNORECASE)
    _html_tag = re.compile(r"</?[a-zA-Z][^>]*>")
    _facebook_event_url = re.compile(
        r"\s*(?:Esem\u00e9ny\s*:\s*)?(?:(?:https://(?:www\.)?facebook\.com)?"
        r"\/?events\/(?:s\/[^\/]*\/)?|fb:\/\/event\/)(\d{8,})[^\\\"\n]*\s*",
        re.IGNORECASE,
    )

    async def extract_data(self, content: str) -> ParserBase.Result:
        def is_old(dt: date) -> bool:
            if isinstance(dt, datetime):
                return dt < datetime.now(tz=dt.tzinfo)
            return dt < date.today()

        rows: ParserBase.Result = []
        for event in Calendar.from_ical(content).events:
            if event.status == STATUS.CANCELLED:
                continue

            summary, dtstart, dtend = event.summary, event.DTSTART, event.DTEND
            if summary is None or dtstart is None:
                print(f"[{self.id}] Invalid event received: {event.uid}")
                continue

            data = {"summary": str(summary), "dtstart": dtstart.isoformat()}
            if dtend is not None:
                if not isinstance(dtend, datetime):
                    dtend -= timedelta(days=1)
                data["dtend"] = dtend.isoformat()
            if event.description:
                data["description"] = str(event.description)
            if event.location:
                data["location"] = str(event.location)

            if is_old(dtend or dtstart):
                continue

            if self.process_event(data):
                rows.append({"event": data})
        return rows

    @abstractmethod
    def process_event(self, event: dict[str, str]) -> bool:
        """Apply feed-specific processing and return whether to keep the event."""
        raise NotImplementedError

    @classmethod
    def _description_to_text(cls, description: str) -> str:
        return unescape(cls._html_tag.sub("", cls._html_break.sub("\n", description)))

    @classmethod
    def _extract_facebook_url(cls, event: dict[str, str]) -> None:
        description = event.get("description", "")
        if match := cls._facebook_event_url.search(description):
            event["url"] = f"https://www.facebook.com/events/{match.group(1)}"
            start, end = match.span()
            event["description"] = description[:start] + description[end:]
