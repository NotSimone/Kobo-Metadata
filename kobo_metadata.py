import threading
from queue import Queue
from typing import Any, Dict, List
from urllib.parse import urlencode

from calibre.ebooks.metadata import check_isbn
from calibre.ebooks.metadata.book.base import Metadata
from calibre.utils.logging import Log


class KoboMetadataImpl:
    BASE_URL = "https://www.kobo.com/"

    def __init__(self, plugin):
        self.plugin = plugin
        self._lock = threading.Lock()
        self.__fetcher = None
        self.__parser = None

    @property
    def _fetcher(self):
        if self.__fetcher is None:
            with self._lock:
                if self.__fetcher is None:
                    with self.plugin:
                        from .fetcher import Fetcher

                        self.__fetcher = Fetcher()
        return self.__fetcher

    @property
    def _parser(self):
        if self.__parser is None:
            with self._lock:
                if self.__parser is None:
                    with self.plugin:
                        from .parser import Parser

                        self.__parser = Parser(self.plugin)
        return self.__parser

    def _get_url_language_component(self, prefs: Dict[str, Any]) -> str:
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

    def identify(
        self,
        result_queue: Queue,
        title: str,
        authors: List[str],
        identifiers: Dict[str, Any],
        prefs: Dict[str, Any],
        timeout: int,
        log: Log,
    ) -> None:
        log.info(f"KoboMetadata::identify: title: {title}, authors: {authors}, identifiers: {identifiers}")

        id_urls = []
        isbn = check_isbn(identifiers.get("isbn", None))
        kobo = identifiers.get("kobo", None)

        if kobo:
            log.info(f"Searching with Kobo ID: {kobo}")
            id_urls.append(self.get_kobo_url(kobo, prefs))

        if isbn:
            log.info(f"Searching with ISBN: {isbn}")
            id_urls.append(self.get_kobo_url(isbn, prefs))

        if id_urls:
            unique_id_urls = list(dict.fromkeys(id_urls))
            fetched_metadata = self._fetch_metadata(unique_id_urls, prefs, timeout, log)

            if fetched_metadata:
                log.info(f"Found {len(fetched_metadata)} match(es) using identifiers. Prioritizing these results.")
                for metadata in fetched_metadata:
                    result_queue.put(metadata)
                return

        # If no identifiers were provided, or they yielded no results, fall back to a general search.
        log.info("No matches found with identifiers, falling back to general search.")
        search_urls = self._perform_search(title, authors, prefs["num_matches"], prefs, timeout, log)

        if search_urls:
            unique_search_urls = list(dict.fromkeys(search_urls))
            fetched_metadata = self._fetch_metadata(unique_search_urls, prefs, timeout, log)

            if fetched_metadata:
                log.info(f"Found {len(fetched_metadata)} match(es) using general search.")
                for metadata in fetched_metadata:
                    result_queue.put(metadata)

    def get_cover_url(
        self,
        title: str,
        authors: List[str],
        identifiers: Dict[str, Any],
        prefs: Dict[str, Any],
        timeout: int,
        log: Log,
    ) -> str:
        log.info(f"KoboMetadata::get_cover_url: title: {title}, authors: {authors}, identifiers: {identifiers}")
        urls = []

        isbn = check_isbn(identifiers.get("isbn", None))
        if isbn:
            urls.extend(self._perform_isbn_search(isbn, 1, prefs, timeout, log))

        kobo = identifiers.get("kobo", None)
        if kobo:
            urls.append(self.get_kobo_url(kobo, prefs))

        # Only go looking for more matches if we couldn't match isbn
        if not urls:
            log.error("KoboMetadata::get_cover_url:: No identifier - performing search")
            urls.extend(self._perform_search(title, authors, 1, prefs, timeout, log))

        if not urls:
            log.error("KoboMetadata::get_cover_url:: No search results")
            return ""

        url = urls[0]
        page, is_search = self._fetcher.get_html_webpage(url, timeout, prefs, log)
        if page is None or is_search:
            log.info(f"KoboMetadata::get_cover_url: Could not get url: {url}")
            return ""

        cover_url = self._parser.parse_book_page_for_cover(page, prefs, log)
        self.plugin.cache_cover_url(identifiers.get("isbn", None), identifiers.get("kobo", None), cover_url)
        return cover_url

    def get_cover(self, cover_url: str, timeout: int, prefs: Dict[str, Any], log: Log) -> bytes:
        data, _ = self._fetcher.get_webpage(cover_url, timeout, prefs, log)
        if data is None:
            raise RuntimeError(f"Could not download the cover from {cover_url}")
        return data

    def _perform_isbn_search(
        self, isbn: str, max_matches: int, prefs: Dict[str, Any], timeout: int, log: Log
    ) -> List[str]:
        isbn = check_isbn(isbn)

        if isbn:
            log.info(f"KoboMetadata::perform_isbn_search: Getting metadata with isbn: {isbn}")
            return self._perform_query(isbn, max_matches, prefs, timeout, log)
        return []

    def _perform_search(
        self, title: str, authors: List[str], max_matches: int, prefs: Dict[str, Any], timeout: int, log: Log
    ) -> List[str]:
        query = self._generate_query(title, authors, prefs)
        log.info(f"KoboMetadata::perform_search: Searching with query: {query}")
        return self._perform_query(query, max_matches, prefs, timeout, log)

    def _fetch_metadata(self, urls: List[str], prefs: Dict[str, Any], timeout: int, log: Log) -> List[Metadata]:
        results = []
        index = 0
        for url in urls:
            log.info(f"KoboMetadata::fetch_metadata: Looking up metadata with url: {url}")
            try:
                page, is_search = self._fetcher.get_html_webpage(url, timeout, prefs, log)
                if page is None or is_search:
                    log.info(f"KoboMetadata::fetch_metadata: Could not get url: {url} - skipping")
                    continue
                metadata = self._parser.parse_book_page(page, prefs, log)
            except Exception as e:
                log.error(f"KoboMetadata::fetch_metadata: Got exception looking up metadata: {e} - skipping")
                continue

            if metadata:
                metadata.source_relevance = index
                results.append(metadata)
            else:
                log.info("KoboMetadata::fetch_metadata:: Could not find matching book")
            index += 1
        return results

    def _generate_query(self, title: str, authors: list[str], prefs: Dict[str, Any]) -> str:
        # Remove leading zeroes from the title if configured
        # Kobo search doesn't do a great job of matching numbers
        title = " ".join(
            x.lstrip("0") if prefs["remove_leading_zeroes"] else x
            for x in self.plugin.get_title_tokens(title, strip_joiners=False, strip_subtitle=False)
        )

        if authors and prefs["use_author"]:
            title += " " + " ".join(self.plugin.get_author_tokens(authors))

        return title

    # Returns a list of urls that match our search
    def _perform_query(self, query: str, max_matches: int, prefs: Dict[str, Any], timeout: int, log: Log) -> list[str]:
        url = self.get_search_url(query, 1, prefs)
        log.info(f"KoboMetadata::perform_query: Searching for book with url: {url}")

        page, is_search = self._fetcher.get_html_webpage(url, timeout, prefs, log)
        if page is None:
            log.info(f"KoboMetadata::perform_query: Could not get url: {url}")
            return []

        # Query redirected straight to product page
        if not is_search:
            return [url]

        results = self._parser.parse_search_page(page, log)
        if not results:
            log.error("KoboMetadata::perform_query: No search results found")
            return []

        page_num = 2
        # a reasonable default for how many we should try before we give up
        max_page_num = 4
        while len(results) < max_matches and page_num < max_page_num:
            url = self.get_search_url(query, page_num, prefs)
            page, is_search = self._fetcher.get_html_webpage(url, timeout, prefs, log)
            if not page or not is_search:
                log.error(f"KoboMetadata::perform_query: Could not get webpage: {url} - skipping this page")
                page_num += 1
                continue
            new_results = self._parser.parse_search_page(page, log)
            if not new_results:
                break
            results.extend(new_results)
            page_num += 1

        return results[:max_matches]
