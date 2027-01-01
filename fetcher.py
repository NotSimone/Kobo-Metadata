import logging
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional, Tuple
from urllib.error import URLError
from urllib.parse import urlparse

from calibre.utils.logging import Log
from lxml import html

import cloudscraper
import requests

# The page can load slowly if trackers are being blocked so enforce a timeout here
BROWSER_TIMEOUT = 15
# How many times to load a page the browser was answered with a challenge for, and how long to wait between
BROWSER_CHALLENGE_ATTEMPTS = 3
BROWSER_CHALLENGE_DELAY = 5
# How long cookies from the challenge solver are reused for when they do not say when they expire
SOLVER_COOKIE_LIFETIME = 30 * 60  # seconds


class Fetcher:
    _session: Optional[requests.Session] = None
    _browser: Any = None
    # Cookies cleared by the challenge solver, keyed by host, with the user agent they were cleared with
    _solved: Dict[str, Tuple[float, requests.cookies.RequestsCookieJar, str]] = {}

    def _get_session(self) -> requests.Session:
        if self._session is None:
            self._session = cloudscraper.create_scraper(
                browser={
                    "custom": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:132.0) Gecko/20100101 Firefox/132.0",
                },
                interpreter="v8",
                delay=5,
                debug=True,
                auto_refresh_on_403=False,
                enable_stealth=True,
                ecdhCurve="secp384r1",
            )
        return self._session

    # Returns [raw page bytes or None, the url the page was finally loaded from]
    def get_webpage(self, url: str, timeout: int, prefs: Dict[str, Any], log: Log) -> Tuple[Optional[bytes], str]:
        log.info(f"KoboMetadata::get_webpage: Web page requested for {url}")
        if prefs.get("challenge_solver", "none") == "solver":
            data, final_url = self._get_webpage_from_solver(url, timeout, prefs, log)
            if data is None:
                log.error(f"KoboMetadata::get_webpage: Challenge solver could not get the page")
            return (data, final_url)

        # Make sure to only try this if we don't have a challenge solver configured
        log.info(f"KoboMetadata::get_webpage: No challenge solver configured, using cloudscraper {url}")
        data, final_url = self._get_webpage_from_cloudscraper(url, timeout, log)
        if data is not None:
            return (data, final_url)

        log.warn(f"KoboMetadata::get_webpage: Cloudscraper failed, falling back to browser")
        return self._get_webpage_from_browser(url, timeout, log)

    # Returns [lxml html element, is search result]
    def get_html_webpage(
        self, url: str, timeout: int, prefs: Dict[str, Any], log: Log
    ) -> Tuple[Optional[html.Element], bool]:
        log.info(f"KoboMetadata::get_html_webpage: HTML web page requested for {url}")
        data, final_url = self.get_webpage(url, timeout, prefs, log)
        if data is None:
            return (None, False)
        try:
            page = html.fromstring(data)
        except Exception as e:
            log.error(f"KoboMetadata::get_html_webpage: Could not read the page for {url}: {e}")
            return (None, False)
        # If we failed to get past the cloudflare protection, we get a page with one of these classes
        if (
            page.xpath("//form[@class='challenge-form']")
            or page.xpath("//form[@id='challenge-form']")
            or page.xpath("//span[@id='challenge-error-text']")
        ):
            log.error(f"KoboMetadata::get_html_webpage: Kobo is still showing a challenge for {url}")
            return (None, False)
        return (page, "/search?" in final_url)

    def _get_webpage_from_solver(
        self, url: str, timeout: int, prefs: Dict[str, Any], log: Log
    ) -> Tuple[Optional[bytes], str]:
        host = urlparse(url).netloc
        # The CDN subdomains share their cookies with the main site
        cache_key = host.removeprefix("www.").removeprefix("cdn.")

        cached = self._solved.get(cache_key)
        if cached is None or time.time() > cached[0]:
            log.info(f"KoboMetadata::get_webpage_from_solver: Getting new cookies for {cache_key}")
            solution = self._solve(url, prefs, log)
            if solution is None:
                return (None, "")
            jar = requests.cookies.RequestsCookieJar()
            expires = time.time() + SOLVER_COOKIE_LIFETIME
            for cookie in solution.get("cookies", []):
                jar.set(cookie["name"], cookie["value"], domain=cookie.get("domain", ""), path=cookie.get("path", "/"))
                if cookie.get("expires", -1) > 0:
                    expires = min(expires, cookie["expires"])
            user_agent = solution.get("userAgent", "")
            self._solved[cache_key] = (expires, jar, user_agent)
            log.info(f"KoboMetadata::get_webpage_from_solver: Got cookies")

        # Now that we have our cookies, lets give this a try
        expires, jar, user_agent = self._solved.get(cache_key)  # ty: ignore[not-iterable]
        try:
            resp = requests.get(url, cookies=jar, headers={"User-Agent": user_agent}, timeout=timeout)
        except requests.RequestException as e:
            log.error(
                f"KoboMetadata::get_webpage_from_solver: Could not fetch {url} with the challenge solver's cookies: {e}"
            )
            return (None, "")
        if not resp.ok:
            log.error(
                f"KoboMetadata::get_webpage_from_solver: Kobo answered {url} with HTTP {resp.status_code} after the challenge solver"
            )
            return (None, "")

        log.info(f"KoboMetadata::get_webpage_from_solver: Page fetched")
        return (resp.content, resp.url)

    def _solve(self, url: str, prefs: Dict[str, Any], log: Log) -> Optional[Dict[str, Any]]:
        solver_url = str(prefs.get("challenge_solver_url", "")).rstrip("/")
        # How long a FlareSolverr or Trawl service may take to get past a challenge, in seconds
        solver_max_timeout = int(prefs.get("challenge_solver_timeout", 20))
        log.info(f"KoboMetadata::get_webpage_from_solver: Using the challenge solver at {solver_url} for {url}")
        try:
            resp = requests.post(
                f"{solver_url}/v1",
                json={
                    "cmd": "request.get",
                    "url": url,
                    "maxTimeout": solver_max_timeout * 1000,
                    "returnOnlyCookies": True,
                },
                timeout=solver_max_timeout + 30,
            )
            data = resp.json()
        except (requests.RequestException, ValueError) as e:
            log.error(
                f"KoboMetadata::get_webpage_from_solver: Could not reach the challenge solver at {solver_url}, not fetching {url}: {e}"
            )
            return None
        if data.get("status") != "ok":
            log.error(
                f"KoboMetadata::get_webpage_from_solver: The challenge solver could not get {url}: {data.get('message', 'unknown error')}"
            )
            return None
        return data.get("solution", {})

    # Uses calibre's built in camoucat browser
    def _get_webpage_from_browser(self, url: str, timeout: int, log: Log) -> Tuple[Optional[bytes], str]:
        try:
            from calibre.web.automate.recipes import Browser
        except ImportError:
            return (None, "")
        log.info(f"KoboMetadata::get_webpage_from_browser: Using the browser for {url}")
        for attempt in range(BROWSER_CHALLENGE_ATTEMPTS):
            try:
                if self._browser is None:
                    self._browser = Browser(warmup=False, headless=False)
                response = self._browser.open(url, timeout=max(timeout, BROWSER_TIMEOUT))
                break
            except URLError as e:
                code = getattr(e, "code", None)
                if code is None:
                    log.warn(f"KoboMetadata::get_webpage_from_browser: Browser unavailable: {e.reason}")
                    return (None, "")
                # A 403 is Kobo's challenge, which the browser passes on its own once its scripts have run, so try again
                if code == 403 and attempt + 1 < BROWSER_CHALLENGE_ATTEMPTS:
                    log.warn(f"KoboMetadata::get_webpage_from_browser: Kobo challenge for {url}, trying again")
                    time.sleep(BROWSER_CHALLENGE_DELAY)
                    continue
                log.error(f"KoboMetadata::get_webpage_from_browser: Kobo answered {url} with HTTP {code}")
                return (None, "")
            except Exception as e:
                log.error(f"KoboMetadata::get_webpage_from_browser: Browser raised exception: {e}")
                return (None, "")
        log.info(f"KoboMetadata::get_webpage_from_browser: Page fetched")
        return (response.read(), response.geturl())

    def _get_webpage_from_cloudscraper(self, url: str, timeout: int, log: Log) -> Tuple[Optional[bytes], str]:
        log.info(f"KoboMetadata::get_webpage_from_cloudscraper: Using cloudscraper for {url}")
        try:
            resp = self._get_session().get(url, timeout=timeout)
        except Exception as e:
            log.error(f"KoboMetadata::get_webpage_from_cloudscraper: Got exception while opening url {url}: {e}")
            return (None, "")
        if resp.status_code == 403:
            log.warn(f"KoboMetadata::get_webpage_from_cloudscraper: Could not defeat the challenge for url {url}")
            return (None, "")

        log.info(f"KoboMetadata::get_webpage_from_cloudscraper: Page fetched")
        return (resp.content, resp.url)
