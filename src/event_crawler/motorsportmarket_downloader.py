import asyncio
import json
import re
from datetime import date
from html import unescape
from typing import Any
from urllib.parse import urljoin, urlsplit

from event_crawler.downloader_base import DownloaderBase, ParserBase


class MotorsportmarketDownloader(DownloaderBase):
    """Download Motorsportmarket's calendar and organizer listings."""

    id = "motorsportmarket"
    url = "https://www.motorsportmarket.hu/kategoria/esemenyek/?mm_lang=hu"
    _hu_filter = re.compile(r"\w+://(?:(?!mnasz\.)[\w-]+\.)+hu(?=[:/?#]|$)", re.IGNORECASE)
    _mnasz_filter = re.compile(r"mnasz\.hu(?=[:/?#]|$)", re.IGNORECASE)
    _location_filter = re.compile(r"balaton|hungaro|euro|m-ring|kakucs|dakar|kecske", re.IGNORECASE)
    _summary_prefix = re.compile(r"^[\u2190-\u27bf]\s+[A-ZÁÉÍÓÖŐÚÜŰ]+\s+·\s+")

    def _passes_filters(self, event: dict[str, str]) -> bool:
        if self._location_filter.search(event.get("location", "")):
            return not self._mnasz_filter.search(event.get("url", ""))
        return bool(self._hu_filter.match(event.get("url", "")))

    async def extract_data(self, content: str) -> ParserBase.Result:
        organizer_script = await self._get_script(content, "mm-race-calendar-js-extra")
        organizer_rows = self._read_rows(organizer_script)
        calendar_script = await self._get_script(content, "mm-race-data-js")
        calendar_rows = self._read_rows(calendar_script)

        result: ParserBase.Result = []
        for row in organizer_rows + calendar_rows:
            # Organizer rows contain an additional object field at the end
            category, start, end, location, title, tags, url, description, *_ = row
            summary = self._summary_prefix.sub("", self._collapse_whitespace(title))
            if not summary or not url.strip():
                raise ValueError(f"[{self.id}] Event title or details URL is missing.")
            event = {
                "summary": summary,
                "dtstart": date.fromisoformat(start).isoformat(),
                "url": urljoin(self.url, url.strip()),
                "categories": ", ".join(self._dedupe([category, *tags])),
            }
            if end:
                event["dtend"] = date.fromisoformat(end).isoformat()
            if location := self._collapse_whitespace(location):
                event["location"] = location
            if description := description.strip():
                event["description"] = description
            if self._passes_filters(event):
                result.append({"event": event})
        return result

    async def _get_script(self, content: str, script_id: str) -> str:
        attrs = r"""(?:[^>"']|"[^"]*"|'[^']*')*?"""
        match = re.search(
            r"""<script(?=[\s>])"""
            # Forward lookup for id attr for order-independency
            rf"""(?={attrs}\sid\s*=\s*["']{script_id}["'])"""
            # Forward lookup for src attr for order-independency
            rf"""(?={attrs}\ssrc\s*=\s*["'](?P<src>[^"']*)["'])?"""
            rf"""{attrs}>(?P<body>.*?)</script\s*>""",
            content,
            re.IGNORECASE | re.DOTALL,
        )
        if not match:
            raise ValueError(f"Motorsportmarket page is missing the {script_id} script.")
        src = match["src"]
        if src is None:
            return match["body"]
        if not src:
            raise ValueError(f"[{self.id}] Missing {script_id} script URL.")
        script_url = urljoin(self.url, unescape(src))
        if urlsplit(script_url).scheme != "https":
            raise ValueError(f"[{self.id}] {script_id} script URL must use HTTPS.")
        script = await asyncio.to_thread(self.fetch_with_error_handling, script_url)
        return self.decode_content(script)

    @staticmethod
    def _read_rows(script: str) -> list[list[Any]]:
        payload = re.sub(r"^\s*(?:[^={]*=\s*)?", "", script)
        data, _ = json.JSONDecoder().raw_decode(payload)
        rows = data["rows"]
        if not isinstance(rows, list):
            raise ValueError("Motorsportmarket rows must be an array.")
        return rows
