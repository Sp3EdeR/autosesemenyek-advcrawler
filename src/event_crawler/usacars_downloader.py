from event_crawler.ical_downloader_base import ICalDownloaderBase


class UsacarsDownloader(ICalDownloaderBase):
    """Download the public USACARS.hu calendar."""

    id = "usacars"
    url = "https://calendar.google.com/calendar/ical/usacars.hu%40gmail.com/public/basic.ics"

    def process_event(self, event: dict[str, str]) -> bool:
        if description := event.get("description"):
            event["description"] = self._description_to_text(description).strip()
            self._extract_facebook_url(event)
        return True
