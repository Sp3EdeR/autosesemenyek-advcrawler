import re
from html import unescape

from event_crawler.ical_downloader_base import ICalDownloaderBase


class UsacarsDownloader(ICalDownloaderBase):
    """Download the public USACARS.hu calendar."""

    id = "usacars"
    url = "https://calendar.google.com/calendar/ical/usacars.hu%40gmail.com/public/basic.ics"

    _html_break = re.compile(r"<(?:br\b[^>]*|/(?:div|p)\s*)>", re.IGNORECASE)
    _html_tag = re.compile(r"</?[a-zA-Z][^>]*>")

    def process_event(self, event: dict[str, str]) -> bool:
        if description := event.get("description"):
            text = self._html_break.sub("\n", description)
            event["description"] = unescape(self._html_tag.sub("", text)).strip()
            self._extract_facebook_url(event)
        return True
