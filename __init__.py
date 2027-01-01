import threading

from calibre.ebooks.metadata import check_isbn
from calibre.ebooks.metadata.sources.base import Option, Source


class KoboMetadata(Source):
    name = "Kobo Metadata"
    author = "NotSimone"
    version = (1, 15, 1)
    minimum_calibre_version = (5, 0, 0)
    description = _("Downloads metadata and covers from Kobo")

    capabilities = frozenset(("identify", "cover"))
    touched_fields = frozenset(
        (
            "title",
            "authors",
            "comments",
            "publisher",
            "pubdate",
            "languages",
            "series",
            "tags",
        )
    )
    has_html_comments = True
    supports_gzip_transfer_encoding = True

    COUNTRIES = {
        "ca": _("Canada"),
        "us": _("United States"),
        "in": _("India"),
        "za": _("South Africa"),
        "au": _("Australia"),
        "hk": _("Hong Kong"),
        "jp": _("Japan"),
        "my": _("Malaysia"),
        "nz": _("New Zealand"),
        "ph": _("Phillipines"),
        "sg": _("Singapore"),
        "tw": _("Taiwan"),
        "th": _("Thailand"),
        "at": _("Austria"),
        "be": _("Belgium"),
        "cy": _("Cyprus"),
        "cz": _("Czech Republic"),
        "dk": _("Denmark"),
        "ee": _("Estonia"),
        "fi": _("Finland"),
        "fr": _("France"),
        "de": _("Germany"),
        "gr": _("Greece"),
        "ie": _("Ireland"),
        "it": _("Italy"),
        "lt": _("Lithuania"),
        "lu": _("Luxemburg"),
        "mt": _("Malta"),
        "nl": _("Netherlands"),
        "no": _("Norway"),
        "pl": _("Poland"),
        "pt": _("Portugal"),
        "ro": _("Romania"),
        "sk": _("Slovak Republic"),
        "si": _("Slovenia"),
        "es": _("Spain"),
        "se": _("Sweden"),
        "ch": _("Switzerland"),
        "tr": _("Turkey"),
        "gb": _("United Kingdom"),
        "br": _("Brazil"),
        "mx": _("Mexico"),
        "ww": _("Other"),
    }

    options = (
        Option(
            "country",
            "choices",
            "us",
            _("Kobo country store to use"),
            _("Metadata from Kobo will be fetched from this store"),
            choices=COUNTRIES,
        ),
        Option("language", "string", "en", _("2 Letter language code to search for"), _("Default: en")),
        Option(
            "num_matches",
            "number",
            1,
            _("Number of matches to fetch"),
            _(
                "How many possible matches to fetch metadata for. If applying metadata in bulk, "
                "there is no use setting this above 1. Otherwise, set this higher if you are "
                "having trouble matching a specific book."
            ),
        ),
        Option(
            "title_blacklist",
            "string",
            "",
            _("Blacklist words in the title"),
            _("Comma separated words to blacklist"),
        ),
        Option(
            "tag_blacklist",
            "string",
            "",
            _("Blacklist tags"),
            _("Comma separated tags to blacklist"),
        ),
        Option(
            "remove_leading_zeroes",
            "bool",
            False,
            _("Remove leading zeroes"),
            _("Remove leading zeroes from numbers in the title"),
        ),
        Option(
            "resize_cover",
            "bool",
            False,
            _("Resize cover"),
            _("Resize the cover to the maximum_cover_size tweak setting"),
        ),
        Option(
            "differentiate_kobo_isbn",
            "bool",
            False,
            ("Differentiate between Kobo ID and ISBN?"),
            ("Do not falsely write Kobo ID as ISBN."),
        ),
        Option(
            "challenge_solver",
            "choices",
            "none",
            _("Challenge solver"),
            _(
                "Service used to get past Kobo's Cloudflare challenge. Requires FlareSolverr or Trawl running separately."
            ),
            choices={"none": _("None (use the browser)"), "solver": _("FlareSolverr or Trawl")},
        ),
        Option(
            "challenge_solver_url",
            "string",
            "http://localhost:8191",
            _("Challenge solver address"),
            _("Address of the FlareSolverr or Trawl service, both of which use the FlareSolverr API"),
        ),
        Option(
            "challenge_solver_timeout",
            "number",
            20,
            _("Challenge solver max timeout"),
            _("How many seconds the challenge solver may take to get past a challenge"),
        ),
        Option(
            "use_author",
            "bool",
            True,
            ("Use author information for search?"),
            ("Use author information for the search of metadata/cover when selected; recommended for light novels."),
        ),
        Option(
            "only_light_novels",
            "bool",
            False,
            ("Use Light Novel tag? (!Only usable on japanese Kobo)"),
            ("Use Light Novel tag for the search to avoid same named mangas."),
        ),
    )

    __impl = None

    def __init__(self, *args, **kwargs):
        Source.__init__(self, *args, **kwargs)
        self._impl_lock = threading.Lock()

    @property
    def _impl(self):
        if self.__impl is None:
            with self._impl_lock:
                if self.__impl is None:
                    with self:
                        from .kobo_metadata import KoboMetadataImpl

                        self.__impl = KoboMetadataImpl(self)
        return self.__impl

    def get_book_url(self, identifiers):
        isbn = identifiers.get("isbn", None)
        kobo = identifiers.get("kobo", None)

        if kobo:
            return ("kobo", kobo, self._impl.get_kobo_url(kobo, self.prefs))

        if isbn:
            # Example output:"https://www.kobo.com/au/en/search?query=9781761108105"
            return ("isbn", isbn, self._impl.get_search_url(isbn, 1, self.prefs))
        return None

    def cache_cover_url(self, isbn, kobo, cover_url):
        if not cover_url:
            return
        for key in (check_isbn(isbn), kobo):
            if key:
                self.cache_identifier_to_cover_url(key, cover_url)

    def get_cached_cover_url(self, identifiers):
        isbn = check_isbn(identifiers.get("isbn", None))
        kobo = identifiers.get("kobo", None)

        if isbn:
            return self.cached_identifier_to_cover_url(isbn)

        if kobo:
            return self.cached_identifier_to_cover_url(kobo)

        return None

    def identify(
        self,
        log,
        result_queue,
        abort,
        title=None,
        authors=None,
        identifiers={},
        timeout=30,
    ) -> None:
        self._impl.identify(result_queue, title, authors, identifiers, self.prefs, timeout, log)

    def download_cover(
        self,
        log,
        result_queue,
        abort,
        title=None,
        authors=None,
        identifiers={},
        timeout=30,
        get_best_cover=False,
    ) -> None:
        cover_url = self.get_cached_cover_url(identifiers)
        if not cover_url:
            log.info("KoboMetadata::download_cover: No cached url found, running identify")
            cover_url = self._impl.get_cover_url(title, authors, identifiers, self.prefs, timeout, log)

        # If we still dont have the cover, its over
        if not cover_url:
            log.error("KoboMetadata::download_cover: Could not get cover")
            return

        try:
            cover = self._impl.get_cover(cover_url, timeout, self.prefs, log)
            result_queue.put((self, cover))
        except Exception as e:
            log.error(f"KoboMetadata::download_cover: Got exception while opening cover url: {e}")
            return
