import re

from event_crawler.ical_downloader_base import ICalDownloaderBase


class V8TeamDownloader(ICalDownloaderBase):
    id = "v8team"
    url = "https://calendar.google.com/calendar/ical/v8teamhungary%40gmail.com/public/basic.ics"

    _url_re = re.compile(
        r"[\s\r\n]*(?P<url>https?://(?:(?:www\.)?(?P<facebook>facebook)\.com/events/"
        r"""|(?!(?:www\.)?facebook\.com))[^\s<>"']*)(?:\s*$|[^\S\n]*)""",
        re.IGNORECASE,
    )

    def process_event(self, event: dict[str, str]) -> bool:
        if description := event.get("description"):
            text = self._description_to_text(description)
            if matches := list(self._url_re.finditer(text)):
                match = next((match for match in matches if match["facebook"]), matches[-1])
                event["url"] = match["url"]
                if not match["facebook"]:
                    event["description"] = (text[: match.start()] + text[match.end() :]).strip()
        return True


class V8TeamUsEventsDownloader(V8TeamDownloader):
    id = "v8team_allus"
    url = "https://calendar.google.com/calendar/ical/a998ed1671abbe601731c83fc138a80708d3ebe3041d1e6174c7408665cf90e4%40group.calendar.google.com/public/basic.ics"  # noqa: E501
