"""HTTP ``GeocodingProvider`` backend for servers that speak the Nominatim, Photon or Pelias API.

The APIs differ only in the request parameters and the shape of the answer, which
:data:`_FORMATS` holds for each; everything that actually matters —
egress validation, redirect refusal, rate limiting, and never raising — is
identical, and :mod:`jasil.backends._upstream_http` holds it for every backend that
asks a third party.
"""

import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlencode, urlsplit

import jasil._core.state_keys as state_keys
from jasil.backends._upstream_http import UpstreamBackend, host_rejection_reason
from jasil.providers import ClockProvider, GeocodedPlace, GeocodingOutcome, StateProvider

if TYPE_CHECKING:
    import requests

    from jasil.settings import GeocodingCredential

logger = logging.getLogger(__name__)

# How long ``reverse`` waits for its turn under the rate limit before giving up on the lookup.
_REVERSE_MAX_WAIT_SECONDS = 60

# What a header name may hold (an RFC 9110 token), which suits a query parameter name too.
_CREDENTIAL_NAME = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+")

# The names a credential may not take, lower-cased: those the request already carries, and the headers that frame it
# (a ``Content-Length`` leaves the server waiting for a body that never comes).
_RESERVED_CREDENTIAL_NAMES = {
    "header": frozenset({"host", "user-agent", "content-length", "transfer-encoding", "connection"}),
    "query": frozenset({"lat", "lon", "format", "point.lat", "point.lon", "size"}),
}

# Longest name taken from the upstream. A real place name is a few dozen characters, and the full line a service
# composes ("display_name") a few hundred; anything longer is not a place.
_MAX_NAME_CHARACTERS = 256
_MAX_DISPLAY_NAME_CHARACTERS = 1024


def _first(data: dict, *names: str, limit: int = _MAX_NAME_CHARACTERS) -> str | None:
    """Return the first usable string value among ``names`` in ``data``.

    The upstream is untrusted, so a value is usable only when it is non-empty, at most ``limit`` characters
    and free of control characters; one that is not is treated as absent and the next name is tried.
    """
    for name in names:
        value = data.get(name)
        if isinstance(value, str) and value and len(value) <= limit and value.isprintable():
            return value
    return None


def _country_code(value: object) -> str | None:
    """Normalise an ISO 3166-1 alpha-2 code to upper case, or None when it is not one."""
    if isinstance(value, str) and len(value) == 2 and value.isascii() and value.isalpha():
        return value.upper()
    return None


def _nominatim_params(latitude: float, longitude: float) -> dict[str, str | float]:
    return {"format": "jsonv2", "lat": latitude, "lon": longitude}


def _nominatim_place(payload: dict) -> GeocodedPlace:
    data = payload.get("address", {})
    return GeocodedPlace(
        locality=_first(data, "city", "town", "village", "municipality", "hamlet"),
        sublocality=_first(data, "suburb", "city_district", "borough", "neighbourhood", "quarter"),
        region=_first(data, "state", "region", "province"),
        country=_first(data, "country"),
        country_code=_country_code(data.get("country_code")),
        display_name=_first(payload, "display_name", limit=_MAX_DISPLAY_NAME_CHARACTERS),
    )


def _photon_params(latitude: float, longitude: float) -> dict[str, str | float]:
    return {"lat": latitude, "lon": longitude}


def _photon_place(payload: dict) -> GeocodedPlace:
    features = payload.get("features", [])
    data = features[0].get("properties", {}) if features else {}
    return GeocodedPlace(
        locality=_first(data, "city", "town", "village"),
        sublocality=_first(data, "district", "suburb"),
        region=_first(data, "state"),
        country=_first(data, "country"),
        country_code=_country_code(data.get("countrycode")),
    )


def _pelias_params(latitude: float, longitude: float) -> dict[str, str | float]:
    # Pelias returns ten results unless told otherwise, nearest first.
    return {"point.lat": latitude, "point.lon": longitude, "size": 1}


def _pelias_place(payload: dict) -> GeocodedPlace:
    features = payload.get("features", [])
    data = features[0].get("properties", {}) if features else {}
    return GeocodedPlace(
        locality=_first(data, "locality", "localadmin"),
        sublocality=_first(data, "borough", "neighbourhood"),
        region=_first(data, "region", "macroregion"),
        # A territory such as Puerto Rico is a "dependency", with no "country" of its own.
        country=_first(data, "country", "dependency"),
        country_code=_country_code(data.get("country_code")),
        display_name=_first(data, "label", limit=_MAX_DISPLAY_NAME_CHARACTERS),
    )


@dataclass(frozen=True)
class _Format:
    """What sets one geocoding API apart.

    Attributes:
        params: Builds the query parameters for a latitude and longitude.
        place: Maps the decoded answer onto :class:`GeocodedPlace`. Each API names its levels differently; the
            result means the same whichever answered.
    """

    params: Callable[[float, float], dict[str, str | float]]
    place: Callable[[dict], GeocodedPlace]


_FORMATS = {
    "nominatim": _Format(_nominatim_params, _nominatim_place),
    "photon": _Format(_photon_params, _photon_place),
    "pelias": _Format(_pelias_params, _pelias_place),
}


class NullGeocoding:
    """``GeocodingProvider`` that resolves nothing.

    Selected when reverse geocoding is not configured, is configured with an
    unsupported provider, or is configured with a host that fails egress
    validation. Making "disabled" an explicit backend means the domain has one
    code path: it always has a provider and always just calls it.
    """

    def reverse(self, latitude: float, longitude: float) -> GeocodedPlace | None:
        """Return ``None`` — no geocoding is configured."""
        return None

    def lookup(
        self, latitude: float, longitude: float, *, max_wait_seconds: float, reservation_key: str | None = None
    ) -> GeocodingOutcome:
        """Return a final answer of nothing — no geocoding is configured.

        Raises:
            ValueError: When ``max_wait_seconds`` is negative or not finite, or ``reservation_key`` is empty or too
                long.
        """
        state_keys.check_max_wait(max_wait_seconds)
        if reservation_key is not None:
            state_keys.check_booking(reservation_key, name="reservation_key")
        return GeocodingOutcome()


class HttpGeocoding(UpstreamBackend):
    """``GeocodingProvider`` backed by a reverse-geocoding HTTP service.

    Args:
        service: The API the upstream speaks — ``"nominatim"``, ``"photon"`` or ``"pelias"``.
        base_url: Fully-qualified reverse endpoint, e.g.
            ``"https://nominatim.openstreetmap.org/reverse"``. Built by the
            composition root, which is also where the host was validated.
        state: Holds the rate gate and the upstream's back-off.
        clock: Sets ``retry_at``, reads the back-off against it, and waits out a turn within the wait bound.
        credential: Sent with every request, for an upstream that requires one. Validated by the composition root
            (:func:`credential_rejection_reason`).
        min_interval_seconds: Minimum gap between two requests to this upstream, at most a day. ``0`` disables
            throttling.
        user_agent: ``User-Agent`` sent upstream; Nominatim's usage policy
            requires an identifying value.
    """

    def __init__(
        self,
        service: str,
        base_url: str,
        *,
        state: StateProvider,
        clock: ClockProvider,
        credential: "GeocodingCredential | None" = None,
        min_interval_seconds: float = 0.0,
        user_agent: str = "jasil (ReverseGeocoding)",
    ) -> None:
        super().__init__(
            capability="geocoding",
            label="Reverse-geocoding",
            log=logger,
            service=service,
            host=urlsplit(base_url).netloc,
            state=state,
            clock=clock,
            min_interval_seconds=min_interval_seconds,
            user_agent=user_agent,
        )
        self._format = _FORMATS[service]
        self._base_url = base_url
        self._credential = credential

    def _build_url(self, latitude: float, longitude: float) -> str:
        """Build the reverse-geocode URL for the configured service."""
        params = self._format.params(latitude, longitude)
        if self._credential is not None and self._credential.placement == "query":
            params[self._credential.name] = self._credential.value
        return f"{self._base_url}?{urlencode(params)}"

    def _header_auth(self) -> "Callable[[requests.PreparedRequest], requests.PreparedRequest] | None":
        """Return the ``requests`` auth hook that sets a header credential, or None when there is none.

        A hook rather than a plain header, because ``requests`` writes a ``.netrc`` login for the host over an
        ``Authorization`` header unless the request has an auth of its own.
        """
        credential = self._credential
        if credential is None or credential.placement != "header":
            return None

        def authorize(request: "requests.PreparedRequest") -> "requests.PreparedRequest":
            request.headers[credential.name] = credential.value
            return request

        return authorize

    def _parse(self, payload: dict) -> GeocodedPlace | None:
        """Map a service response onto :class:`GeocodedPlace`, or None when empty."""
        place = self._format.place(payload)
        return place if any(vars(place).values()) else None

    def reverse(self, latitude: float, longitude: float) -> GeocodedPlace | None:
        """Reverse-geocode a coordinate, returning ``None`` on any failure.

        Waits up to :data:`_REVERSE_MAX_WAIT_SECONDS` for its turn under the rate limit, as :meth:`lookup`.

        Args:
            latitude: WGS-84 latitude in decimal degrees.
            longitude: WGS-84 longitude in decimal degrees.

        Returns:
            The resolved place, or ``None`` when nothing resolved, the request
            failed or it was not sent. Never raises — geocoding is best-effort
            enrichment and must not fail the caller's own work.
        """
        return self.lookup(latitude, longitude, max_wait_seconds=_REVERSE_MAX_WAIT_SECONDS).place

    def lookup(
        self, latitude: float, longitude: float, *, max_wait_seconds: float, reservation_key: str | None = None
    ) -> GeocodingOutcome:
        """Reverse-geocode a coordinate, or say when to ask again.

        :meth:`UpstreamBackend._ask` says which answers are final and when the others are worth asking again.

        Args:
            latitude: WGS-84 latitude in decimal degrees.
            longitude: WGS-84 longitude in decimal degrees.
            max_wait_seconds: The longest this call sleeps for its turn under the rate limit.
            reservation_key: Books the next turn under this name when none is free within ``max_wait_seconds``,
                and runs at it when called again with the same name.

        Returns:
            The outcome. Never raises for an upstream or state failure.

        Raises:
            ValueError: When ``max_wait_seconds`` is negative or not finite, or ``reservation_key`` is empty or too
                long.
        """
        answer = self._ask(
            self._build_url(latitude, longitude),
            self._parse,
            max_wait_seconds=max_wait_seconds,
            reservation_key=reservation_key,
            auth=self._header_auth(),
        )
        return GeocodingOutcome(answer.value, answer.retry_at)


def credential_rejection_reason(credential: "GeocodingCredential", *, use_https: bool) -> str | None:
    """Return why a credential cannot be sent, or None when it can.

    Args:
        credential: The configured credential.
        use_https: Whether the upstream is addressed over HTTPS.

    Returns:
        A short reason that never carries the name or the value, or ``None``.
    """
    reserved = _RESERVED_CREDENTIAL_NAMES.get(credential.placement)
    if reserved is None:
        return "placement must be 'header' or 'query'"
    if not credential.name or not _CREDENTIAL_NAME.fullmatch(credential.name):
        return "name is empty or holds a character a header name may not"
    if credential.name.lower() in reserved:
        return "name is reserved for the request itself"
    value = credential.value
    if not value or not value.isascii() or not value.isprintable() or value != value.strip():
        return "value is empty, is not printable ASCII, or has space around it"
    if not use_https:
        return "would be sent in cleartext (+http)"
    return None


def resolve_reverse_endpoint(
    host: str, *, use_https: bool, path_prefix: str = "", allowed_hosts: Sequence[str] = ()
) -> tuple[str | None, str | None]:
    """Validate an operator-configured host and build its reverse endpoint URL.

    Args:
        host: The configured bare ``host[:port]`` authority.
        use_https: Whether to address the host over HTTPS.
        path_prefix: What comes before ``/reverse``: empty, or a path that starts
            with a slash and does not end with one. Not validated here.
        allowed_hosts: Hostnames and CIDRs exempt from the SSRF address denylist,
            so a self-hosted instance on a private network stays reachable.

    Returns:
        ``(url, None)`` for an accepted host, else ``(None, reason)``. The reason
        is already logged.
    """
    reason = host_rejection_reason(
        host,
        use_https=use_https,
        allowed_hosts=allowed_hosts,
        label="Reverse-geocoding",
        feature="reverse geocoding",
        log=logger,
    )
    if reason is not None:
        return None, reason
    return f"{'https' if use_https else 'http'}://{host}{path_prefix}/reverse", None
