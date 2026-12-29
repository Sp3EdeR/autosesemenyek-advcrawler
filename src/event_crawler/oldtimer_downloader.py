from lingua import Language, LanguageDetectorBuilder

from event_crawler.ical_downloader_base import ICalDownloaderBase


class OldtimerDownloader(ICalDownloaderBase):
    """Downloader + parser implementation for extracting oldtimernaptar.hu event dates."""

    id = "oldtimernaptar"
    url = "https://calendar.google.com/calendar/ical/oldtimernaptar%40gmail.com/public/basic.ics"

    def process_event(self, event: dict[str, str]) -> bool:
        self._extract_facebook_url(event)
        return self._is_hungarian(f"{event['summary']}\n{event.get('description', '')}")

    _lang_detector = LanguageDetectorBuilder.from_languages(
        Language.HUNGARIAN,
        Language.BULGARIAN,
        Language.CROATIAN,
        Language.CZECH,
        Language.DANISH,
        Language.DUTCH,
        Language.ENGLISH,
        Language.ESTONIAN,
        Language.FINNISH,
        Language.FRENCH,
        Language.GERMAN,
        Language.GREEK,
        Language.ITALIAN,
        Language.LATVIAN,
        Language.LITHUANIAN,
        Language.NYNORSK,
        Language.POLISH,
        Language.PORTUGUESE,
        Language.ROMANIAN,
        Language.SERBIAN,
        Language.SLOVAK,
        Language.SLOVENE,
        Language.SPANISH,
        Language.SWEDISH,
    ).build()

    def _is_hungarian(self, text: str) -> bool:
        """Detect if the given text is in Hungarian."""
        return self._lang_detector.detect_language_of(text) == Language.HUNGARIAN
