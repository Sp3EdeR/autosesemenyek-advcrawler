import asyncio
import json
import os
import re
from datetime import date, datetime, timedelta
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from event_crawler.downloader_base import DownloaderBase, ParserBase

# NOTE: This downloader uses Bright Data's DCA API to fetch events from Csajok a Motoron calendar.
class CsajokDownloader(DownloaderBase):
    """Download Csajok a Motoron calendar events via Bright Data."""

    id = "csajok"
    url = "https://api.brightdata.com/dca/crawl"
    # Details: https://brightdata.com/cp/data_collector?collector_id=c_mxc0ij6n13j0u1nwd4
    collector_id = "c_mxc0ij6n13j0u1nwd4"
    # Whitelist filters for events to keep
    filters = [
        ("summary", r"^(?!citadella motoros találkozó$)"),
        ("location", r"^(?!világ\s*,)[\s\S]*(?:\s*,\s*|magyarország)$"),
    ]

    async def download_content(self) -> bytes:
        return await asyncio.to_thread(self._fetch_events)

    @staticmethod
    def _fetch_events() -> bytes:
        params = urlencode({ "collector": CsajokDownloader.collector_id, "timeout": "50s" })
        request = Request(
            f"{CsajokDownloader.url}?{params}",
            data=b"{}",
            headers={
                "Authorization": f"Bearer {os.environ['BRIGHTDATA_API_KEY']}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        with urlopen(request, timeout=60) as response:
            if response.status == 202:
                response_id = json.load(response)["response_id"]
                raise TimeoutError(
                    f"Bright Data is still running after 50 seconds (response_id: {response_id})"
                )
            if response.status != 200:
                raise RuntimeError(f"Unexpected Bright Data response status: {response.status}")
            return response.read()

    async def extract_data(self, content: str) -> ParserBase.Result:
        rows: ParserBase.Result = []
        for record in json.loads(content):
            calendar_timezone = record["calendar_timezone"]
            for item in record["events"]:
                summary = self._collapse_whitespace(item["summary"])
                url = item["event_url"].strip()
                if not summary or not url:
                    raise ValueError(f"[{self.id}] Event title or details URL is missing.")

                end_value = item["end"]
                if item["all_day"]:
                    start = date.fromisoformat(item["start"])
                    # iCalendar all-day ends are exclusive; feed dates are inclusive.
                    end = date.fromisoformat(end_value) - timedelta(days=1) if end_value else None
                else:
                    start = self._parse_datetime(
                        item["start"], item.get("start_timezone") or calendar_timezone
                    )
                    end = (
                        self._parse_datetime(
                            end_value, item.get("end_timezone") or calendar_timezone
                        )
                        if end_value else None
                    )

                event = { "summary": summary, "url": url, "dtstart": start.isoformat() }
                if end is not None:
                    event["dtend"] = end.isoformat()
                for field in ("location", "description"):
                    if value := (item.get(field) or "").strip():
                        event[field] = value
                if categories := item.get("categories"):
                    event["categories"] = ", ".join(categories)

                # Apply filters
                if all(
                    re.search(pattern, event.get(field, ""), re.IGNORECASE)
                    for field, pattern in self.filters
                ):
                    rows.append({"event": event})

        return rows

    @staticmethod
    def _parse_datetime(value: str, timezone: str) -> datetime:
        moment = datetime.fromisoformat(value)
        return moment if moment.tzinfo is not None else moment.replace(tzinfo=ZoneInfo(timezone))
