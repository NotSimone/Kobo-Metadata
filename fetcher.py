import logging
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional, Tuple
from urllib.parse import urlencode

from calibre.utils.logging import Log
from lxml import html

import cloudscraper
import requests

class Fetcher:
    BASE_URL = "https://www.kobo.com/"
    session: Optional[requests.Session] = None

    def _get_url_language_component(self, prefs : Dict[str, Any]) -> str:
        language = prefs["language"]
        if language == "all":
            return ""
        else:
            return f"{language}/"

    def get_search_url(self, search_str: str, page_number: int, prefs: Dict[str, Any]) -> str:
        query = {"query": search_str, "fcmedia": "Book", "pageNumber": page_number, "fclanguages": prefs["language"]}
        if prefs["only_light_novels"] and prefs["language"] == "ja" and prefs["country"] == "jp":
            query["id"] = "dac63710-e136-4309-ac7f-d517e2202171"  # Kobo tag for light novels in the Japanese store
        return f"{self.BASE_URL}{prefs['country']}/{self._get_url_language_component(prefs)}search?{urlencode(query)}"

    def get_kobo_url(self, kobo_id: str, prefs: Dict[str, Any]) -> str:
        return f"{self.BASE_URL}{prefs['country']}/{self._get_url_language_component(prefs)}search?query={kobo_id}"

    def get_cover(self, cover_url: str, timeout: int) -> bytes:
        session = self._get_session()
        return session.get(cover_url, timeout=timeout).content

    def _get_session(self) -> requests.Session:
        if self.session is None:
            self.session = cloudscraper.create_scraper(
                browser={
                    "custom": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:132.0) Gecko/20100101 Firefox/132.0",
                },
                interpreter="js2py",
                delay=5,
                debug=True,
                auto_refresh_on_403=False,
                enable_stealth=True,
                ecdhCurve="secp384r1",
            )
        return self.session

    # Returns [lxml html element, is search result]
    def get_webpage(self, url: str, timeout: int, log: Log) -> Tuple[Optional[html.Element], bool]:
        session = self._get_session()
        try:
            attempts = 0
            while attempts < 15:
                resp = session.get(url, timeout=timeout)
                page = html.fromstring(resp.text)
                # If we failed to get past the cloudflare protection, we get a page with one of these classes
                if (
                    not page.xpath("//form[@class='challenge-form']")
                    and not page.xpath("//form[@id='challenge-form']")
                    and not page.xpath("//span[@id='challenge-error-text']")
                ):
                    is_search = "/search?" in resp.url
                    return (page, is_search)
                log.info(f"KoboMetadata::get_webpage: Could not defeat cloudflare protection - trying again for {url}")
                attempts += 1
                time.sleep(1.0)
            log.error(f"KoboMetadata::get_webpage: Could not defeat cloudflare protection - giving up for {url}")
            return (None, False)
        except Exception as e:
            log.error(f"KoboMetadata::get_webpage: Got exception while opening url: {e}")
            return (None, False)
