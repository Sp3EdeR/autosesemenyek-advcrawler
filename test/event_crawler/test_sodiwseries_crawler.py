import asyncio
from datetime import date
from types import SimpleNamespace

import pytest
from camoucat import AsyncCamoucat

from event_crawler import sodiwseries_crawler
from event_crawler.main import CrawlOrchestrator
from event_crawler.sodiwseries_crawler import SodiWSeriesCrawler


@pytest.mark.FEATURE("Collecting Sodi World Series events")

def test_collecting_sodi_world_series_events_from_listing_rows(fake_web_server, monkeypatch, BDD):
    """Collecting Sodi World Series events from listing rows with varying optional data."""

    BDD.GIVEN("a loopback Sodi listing")
    fake_web_server.add(
        "/races",
        """
        <div id="race-search-date"></div>
        <table id="race-listing-table"><tbody>
          <tr data-rowlink="">
            <td></td><td>2030-06-01</td><td></td><td></td><td></td><td></td><td></td>
            <td><a href="/races/minimal">Minimal Race</a></td><td></td>
          </tr>
          <tr data-rowlink="/races/morning">
            <td></td><td>2030-06-02</td><td></td><td></td><td>Kakucs Ring</td>
            <td></td><td></td><td><a href="/races/morning">Morning Heat</a></td><td></td>
          </tr>
          <tr data-rowlink="https://sodi.example/races/afternoon">
            <td></td><td>2030-06-02</td><td></td><td></td>
            <td>Kakucs Ring <small>Kakucs</small></td><td></td><td>SODI SR5</td>
            <td><a href="/races/afternoon">Afternoon Heat</a></td><td></td>
          </tr>
          <tr data-rowlink="">
            <td></td><td>2030-06-02</td><td></td><td></td>
            <td>Other Ring <small>Budapest</small></td><td></td><td></td>
            <td><a href="/races/training">Training</a></td><td></td>
          </tr>
          <tr data-rowlink="/races/next-day">
            <td></td><td>2030-06-03</td><td></td><td></td><td>Kakucs Ring</td>
            <td></td><td></td><td><a href="/races/next-day">Next Day</a></td><td></td>
          </tr>
          <tr data-rowlink="">
            <td></td><td>2030-05-09</td><td></td><td></td><td></td><td></td><td></td>
            <td><a href="/races/past">Past race</a></td><td></td>
          </tr>
        </tbody></table>
        """,
    )
    monkeypatch.setattr(SodiWSeriesCrawler, "url", fake_web_server.url("/races"))

    BDD.GIVEN("the current date is fixed for consistent testing")
    class FixedDate(date):
        @classmethod
        def today(cls):
            return cls(2030, 5, 10)
    monkeypatch.setattr(sodiwseries_crawler, "date", FixedDate)

    BDD.WHEN("the orchestrator runs the Sodi World Series crawler")
    result = asyncio.run(CrawlOrchestrator(crawler_filter="^sodiwseries$", jobs=1).run())

    BDD.THEN("all future fields are collected and same-date tracks are grouped")
    url = fake_web_server.url("/races")
    source = f'<p>Forrás: <a href="{url}">{url}</a></p>'
    assert sorted(
        result,
        key=lambda row: (row["sodiwseries_event"]["dtstart"], row["sodiwseries_event"]["location"]),
    ) == [
        {
            "sodiwseries_event": {
                "dtstart": "2030-06-01",
                "location": "",
                "summary": "Minimal Race",
                "description": f"\n{source}",
            }
        },
        {
            "sodiwseries_event": {
                "dtstart": "2030-06-02",
                "location": "Kakucs Ring",
                "summary": "Kakucs Ring Futamok",
                "description": (
                    "<ul>\n"
                    '<li><a href="/races/morning">futam: Morning Heat</a></li>\n'
                    '<li><a href="https://sodi.example/races/afternoon">'
                    "futam: Afternoon Heat</a>, gokart modell: SODI SR5</li>\n"
                    f"</ul>\n{source}"
                ),
            }
        },
        {
            "sodiwseries_event": {
                "dtstart": "2030-06-02",
                "location": "Other Ring, Budapest",
                "summary": "Training",
                "description": f"\n{source}",
            }
        },
        {
            "sodiwseries_event": {
                "dtstart": "2030-06-03",
                "location": "Kakucs Ring",
                "summary": "Next Day",
                "description": (f'<p><a href="/races/next-day">A futam oldala</a></p>\n{source}'),
            }
        },
    ]


@pytest.mark.FEATURE("Solving a Sodi World Series captcha")

def test_solves_and_submits_simulated_recaptcha(fake_web_server, monkeypatch, BDD):
    """A simulated Sodi captcha is solved and submitted without a real service."""

    BDD.GIVEN("a fake captcha page and an in-process captcha solver")
    fake_web_server.add(
        "/captcha",
        """
        <form id="form-recaptcha"
              onsubmit="this.remove(); return false">
          <div class="g-recaptcha"></div>
          <textarea id="g-recaptcha-response"></textarea>
        </form>
        <form id="search-race-form">
          <select id="country"><option value="143">Hungary</option></select>
          <button id="search-race-submit" type="button"
                  onclick="this.form.insertAdjacentHTML(
                    'beforeend', '<span class=&quot;country-flag-hu&quot;>HU</span>')">
            Search
          </button>
        </form>
        <table id="race-listing-table"><tbody></tbody></table>
        <div class="pagination" data-current-page="1"><ul><li class="disabled"></li></ul></div>
        """,
    )
    monkeypatch.setenv("TEN_CAPTCHA_API_KEY", "simulated-key")
    state = SimpleNamespace(clients=[], solved=0)

    class FakeAsyncTenCaptcha:
        def __init__(self, api_key):
            state.clients.append(api_key)

    class FakeTenCaptchaSolver:
        def __init__(self, *, framework, page, async_ten_captcha_client):
            assert framework == "camoufox"
            self.page = page
            self.client = async_ten_captcha_client

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def solve_captcha(self, *, captcha_container, captcha_type):
            assert await captcha_container.count() == 1
            assert captcha_type == "recaptcha-v2"
            await self.page.locator("#g-recaptcha-response").evaluate(
                "(field) => { field.value = 'simulated-token'; }"
            )
            state.solved += 1
            return "simulated-token"

    modules = {
        "playwright_captcha": SimpleNamespace(
            CaptchaType=SimpleNamespace(RECAPTCHA_V2="recaptcha-v2"),
            FrameworkType=SimpleNamespace(CAMOUFOX="camoufox"),
        ),
        "playwright_captcha.solvers.api.tencaptcha.tencaptcha_solver": SimpleNamespace(
            TenCaptchaSolver=FakeTenCaptchaSolver
        ),
        "playwright_captcha.solvers.api.tencaptcha.tencaptcha.async_solver": SimpleNamespace(
            AsyncTenCaptcha=FakeAsyncTenCaptcha
        ),
    }
    crawler = SodiWSeriesCrawler()

    async def solve():
        async with AsyncCamoucat() as browser:
            context = await browser.new_context()
            try:
                page = await context.new_page()
                await page.goto(fake_web_server.url("/captcha"), wait_until="domcontentloaded")
                monkeypatch.setattr(
                    sodiwseries_crawler.importlib,
                    "import_module",
                    modules.__getitem__,
                )
                BDD.GIVEN("the loopback captcha page is loaded in Camoucat with fake services")
                BDD.WHEN("the Sodi readiness flow resolves the browser challenge")
                await crawler.wait_until_ready(page)
                return (
                    await page.locator(crawler.recaptcha_form_selector).count(),
                    await page.locator(
                        crawler.country_hungary_option_selector + "[selected]"
                    ).count(),
                    await page.locator(crawler.country_hungary_search_selector).count(),
                    await page.locator(crawler.pagination_selector).count(),
                    await page.locator(crawler.pagination_more_selector).count(),
                )
            finally:
                await context.close()

    result = asyncio.run(solve())

    BDD.THEN("the token form is submitted and the filters and pagination are ready")
    assert result == (0, 1, 1, 1, 0)
    assert state.clients == ["simulated-key"]
    assert state.solved == 1
