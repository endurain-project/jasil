"""HTTP ``WeatherProvider`` backend for Open-Meteo, Visual Crossing and OpenWeather.

The services differ in their URL and the shape of their answer, which :data:`_SERVICES` holds for each. Each
answer is read into one :class:`_Record` an hour, and :func:`_hours` turns those into :class:`HourlyWeather`
the same way whichever service answered. The request itself, and what keeps it safe, is
:mod:`jasil.backends._upstream_http`'s.

Every service takes its key in the query string and every URL carries the coordinates, so no URL is ever logged.
"""

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode

from jasil._core.weather_query import check_weather_query
from jasil.backends._upstream_http import UpstreamBackend, host_rejection_reason
from jasil.providers import (
    ClockProvider,
    HourlyWeather,
    StateBackendUnavailableError,
    StateProvider,
    WeatherCondition,
    WeatherOutcome,
)

if TYPE_CHECKING:
    import requests

logger = logging.getLogger(__name__)

_HOUR = 3600
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# How far back Open-Meteo's forecast API is asked; its archive has the rest. It serves 92 days, and the margin keeps
# a span near the edge off a refusal.
_RECENT = timedelta(days=90)

# How long to leave a request the service refused for its key or plan. That says nothing about the weather, so it is
# not a final answer, but only the operator can change it.
_REFUSED_KEY_STATUSES = frozenset({401, 402, 403})
_REFUSED_KEY_RETRY_SECONDS = 3600

# How long the count of a day's requests is kept: past the end of that day on every clock.
_DAILY_COUNT_TTL_SECONDS = 2 * 86_400

# What a value may be, in the units of ``HourlyWeather``: a little beyond the records, so anything outside is an error.
_TEMPERATURE = (-100.0, 70.0)
_APPARENT_TEMPERATURE = (-130.0, 100.0)
_HUMIDITY = (0.0, 100.0)
_WIND = (0.0, 150.0)
_DIRECTION = (0.0, 360.0)
_PRECIPITATION = (0.0, 500.0)

_KMH_PER_MS = 3.6


@dataclass(frozen=True)
class _Record:
    """One hourly record of an answer, in the units of :class:`HourlyWeather`.

    The services date a record by an instant: most values are as of it, while what fell is the total of the hour
    **before** it. ``condition`` is either: a kind of precipitation fell before the instant, a state of the sky is
    as of it.

    Attributes:
        past_gust: The strongest gust of the hour before, where a service gives that instead of ``wind_gust``.
        past_precipitation: What fell in the hour before.
    """

    temperature: float | None = None
    apparent_temperature: float | None = None
    humidity: float | None = None
    wind_speed: float | None = None
    wind_gust: float | None = None
    past_gust: float | None = None
    wind_direction: float | None = None
    past_precipitation: float | None = None
    condition: WeatherCondition | None = None
    is_day: bool | None = None


_NO_RECORD = _Record()

#: The conditions that describe what fell, and so the hour before their record.
_FALLING = frozenset(
    {
        WeatherCondition.DRIZZLE,
        WeatherCondition.RAIN,
        WeatherCondition.FREEZING_RAIN,
        WeatherCondition.SNOW,
        WeatherCondition.THUNDERSTORM,
    }
)


def _instant(seconds: int) -> datetime:
    """Return the UTC instant ``seconds`` after the epoch, or before it: ``fromtimestamp`` is not portable there."""
    return _EPOCH + timedelta(seconds=seconds)


def _number(value: object, bounds: tuple[float, float], *, divisor: float = 1.0) -> float | None:
    """Return ``value / divisor`` as a float, or None unless it is a number within ``bounds``."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    low, high = bounds
    # Compared before it is divided or converted: an absurdly long integer overflows a float, and NaN fails this.
    return float(value) / divisor if low * divisor <= value <= high * divisor else None


# WMO weather interpretation codes, as Open-Meteo documents them.
_WMO_CONDITIONS = {
    code: condition
    for condition, codes in {
        WeatherCondition.CLEAR: (0, 1),
        WeatherCondition.PARTLY_CLOUDY: (2,),
        WeatherCondition.CLOUDY: (3,),
        WeatherCondition.FOG: (45, 48),
        WeatherCondition.DRIZZLE: (51, 53, 55),
        WeatherCondition.FREEZING_RAIN: (56, 57, 66, 67),
        WeatherCondition.RAIN: (61, 63, 65, 80, 81, 82),
        WeatherCondition.SNOW: (71, 73, 75, 77, 85, 86),
        WeatherCondition.THUNDERSTORM: (95, 96, 97, 99),
    }.items()
    for code in codes
}

_OPEN_METEO_VARIABLES = (
    "temperature_2m",
    "apparent_temperature",
    "relative_humidity_2m",
    "precipitation",
    "weather_code",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "is_day",
)


def _open_meteo_url(query: "_Query") -> str:
    params: dict[str, str] = {
        "latitude": query.latitude,
        "longitude": query.longitude,
        "hourly": ",".join(_OPEN_METEO_VARIABLES),
        "wind_speed_unit": "ms",
        "timeformat": "unixtime",
    }
    first, last = (_instant(hour) for hour in (query.first, query.last + _HOUR))
    if query.archived:
        params |= {"start_date": first.date().isoformat(), "end_date": last.date().isoformat()}
    else:
        params |= {"start_hour": f"{first:%Y-%m-%dT%H:%M}", "end_hour": f"{last:%Y-%m-%dT%H:%M}"}
    if query.api_key is not None:
        params["apikey"] = query.api_key
    return f"{query.endpoint}?{urlencode(params, safe=',')}"


def _open_meteo_records(payload: Any, archived: bool) -> dict[int, _Record]:
    hourly = payload["hourly"]
    columns = [column if isinstance(column := hourly.get(name), list) else [] for name in _OPEN_METEO_VARIABLES]
    records = {}
    for index, time in enumerate(hourly["time"]):
        if type(time) is not int:
            continue
        temperature, apparent, humidity, precipitation, code, speed, direction, gust, is_day = (
            column[index] if index < len(column) else None for column in columns
        )
        gust = _number(gust, _WIND)
        records[time] = _Record(
            temperature=_number(temperature, _TEMPERATURE),
            apparent_temperature=_number(apparent, _APPARENT_TEMPERATURE),
            humidity=_number(humidity, _HUMIDITY),
            wind_speed=_number(speed, _WIND),
            # The forecast gives the strongest gust of the hour before, the archive that of the hour itself.
            wind_gust=gust if archived else None,
            past_gust=None if archived else gust,
            wind_direction=_number(direction, _DIRECTION),
            past_precipitation=_number(precipitation, _PRECIPITATION),
            condition=_WMO_CONDITIONS.get(code) if type(code) is int else None,
            is_day=bool(is_day) if type(is_day) is int and is_day in (0, 1) else None,
        )
    return records


# The ``icons2`` set without its ``-day`` and ``-night`` endings. ``wind`` is absent: it says nothing of the sky.
_ICON_CONDITIONS = {
    "clear": WeatherCondition.CLEAR,
    "partly-cloudy": WeatherCondition.PARTLY_CLOUDY,
    "cloudy": WeatherCondition.CLOUDY,
    "fog": WeatherCondition.FOG,
    "rain": WeatherCondition.RAIN,
    "showers": WeatherCondition.RAIN,
    "snow": WeatherCondition.SNOW,
    "snow-showers": WeatherCondition.SNOW,
    "thunder-rain": WeatherCondition.THUNDERSTORM,
    "thunder-showers": WeatherCondition.THUNDERSTORM,
}


def _read_icon(icon: object) -> tuple[WeatherCondition | None, bool | None]:
    """Return the condition an icon name stands for, and whether it is a day or a night one where it says."""
    if not isinstance(icon, str):
        return None, None
    kind, _, ending = icon.rpartition("-")
    is_day = {"day": True, "night": False}.get(ending)
    condition = _ICON_CONDITIONS.get(icon if is_day is None else kind)
    # An icon that is not known says nothing, its ending included.
    return (condition, is_day) if condition is not None else (None, None)


def _visual_crossing_url(query: "_Query") -> str:
    params = {
        "unitGroup": "metric",
        "include": "hours",
        "timezone": "Z",
        # The hours asked for instead of whole days: each past hour is one record of the allowance.
        "options": "useexacttimeinterval",
        # The default set has no icon for a thunderstorm.
        "iconSet": "icons2",
        "elements": "datetimeEpoch,temp,feelslike,humidity,precip,windspeed,winddir,windgust,icon",
    }
    if query.api_key is not None:
        params["key"] = query.api_key
    # The end is exclusive, so this is every record up to the one after the last hour.
    span = f"{query.first}/{query.last + 2 * _HOUR}"
    return f"{query.endpoint}/{query.latitude},{query.longitude}/{span}?{urlencode(params, safe=',')}"


def _visual_crossing_records(payload: Any, archived: bool) -> dict[int, _Record]:
    records = {}
    for day in payload["days"]:
        # A day it has only a daily summary of has no hours.
        hours = day.get("hours") if isinstance(day, dict) else None
        for hour in hours if isinstance(hours, list) else []:
            if not isinstance(hour, dict) or type(hour.get("datetimeEpoch")) is not int:
                continue
            condition, is_day = _read_icon(hour.get("icon"))
            records[hour["datetimeEpoch"]] = _Record(
                temperature=_number(hour.get("temp"), _TEMPERATURE),
                apparent_temperature=_number(hour.get("feelslike"), _APPARENT_TEMPERATURE),
                humidity=_number(hour.get("humidity"), _HUMIDITY),
                wind_speed=_number(hour.get("windspeed"), _WIND, divisor=_KMH_PER_MS),
                wind_gust=_number(hour.get("windgust"), _WIND, divisor=_KMH_PER_MS),
                wind_direction=_number(hour.get("winddir"), _DIRECTION),
                # Not documented: compared with the hourly totals of five US stations, a record's ``precip`` is
                # that of the hour before it.
                past_precipitation=_number(hour.get("precip"), _PRECIPITATION),
                condition=condition,
                is_day=is_day,
            )
    return records


_OPENWEATHER_CONDITIONS = {
    code: condition
    for condition, codes in {
        WeatherCondition.CLEAR: (800, 801),
        WeatherCondition.PARTLY_CLOUDY: (802, 803),
        WeatherCondition.CLOUDY: (804,),
        WeatherCondition.FOG: (741,),
        WeatherCondition.DRIZZLE: (300, 301, 302, 310, 311, 312, 313, 314, 321),
        WeatherCondition.RAIN: (500, 501, 502, 503, 504, 520, 521, 522, 531),
        WeatherCondition.FREEZING_RAIN: (511,),
        # Sleet, and rain with snow (611 to 616), are in the service's own snow group.
        WeatherCondition.SNOW: (600, 601, 602, 611, 612, 613, 615, 616, 620, 621, 622),
        WeatherCondition.THUNDERSTORM: (200, 201, 202, 210, 211, 212, 221, 230, 231, 232),
    }.items()
    for code in codes
}

#: The codes from here on are of dry weather: what is in the air, and the clouds.
_OPENWEATHER_DRY = 700


def _openweather_url(query: "_Query") -> str:
    # It answers with 20 records from ``start`` on, more than the longest span needs. The answer links to the rest
    # over cleartext with the key in the link, so those are never read.
    params = {
        "lat": query.latitude,
        "lon": query.longitude,
        "start": str(query.first),
        "units": "metric",
    }
    if query.api_key is not None:
        params["appid"] = query.api_key
    return f"{query.endpoint}?{urlencode(params)}"


def _openweather_fallen(record: Mapping[str, Any], code: int | None) -> float | None:
    """Return the rain and snow of a record together, zero for a dry one, which has neither field."""
    fallen = [record[name] for name in ("rain", "snow") if name in record]
    if not fallen:
        return 0.0 if code is not None and code >= _OPENWEATHER_DRY else None
    amounts = [_number(kind.get("1h"), _PRECIPITATION) if isinstance(kind, dict) else None for kind in fallen]
    if None in amounts:
        return None
    return _number(sum(amount for amount in amounts if amount is not None), _PRECIPITATION)


def _openweather_records(payload: Any, archived: bool) -> dict[int, _Record]:
    records = {}
    for hour in payload["data"]:
        if not isinstance(hour, dict) or type(hour.get("dt")) is not int:
            continue
        kinds = hour.get("weather")
        # The first is the main one.
        kind = kinds[0] if isinstance(kinds, list) and kinds and isinstance(kinds[0], dict) else {}
        code = kind["id"] if type(kind.get("id")) is int else None
        icon = kind.get("icon")
        records[hour["dt"]] = _Record(
            temperature=_number(hour.get("temp"), _TEMPERATURE),
            apparent_temperature=_number(hour.get("feels_like"), _APPARENT_TEMPERATURE),
            humidity=_number(hour.get("humidity"), _HUMIDITY),
            wind_speed=_number(hour.get("wind_speed"), _WIND),
            wind_gust=_number(hour.get("wind_gust"), _WIND),
            wind_direction=_number(hour.get("wind_deg"), _DIRECTION),
            # Not documented: compared with the hourly totals of seven US stations, a record's rain and snow are
            # those of the hour before it.
            past_precipitation=_openweather_fallen(hour, code),
            condition=_OPENWEATHER_CONDITIONS.get(code) if code is not None else None,
            # Two digits and a letter, such as ``10n``.
            is_day={"d": True, "n": False}.get(icon[2:]) if isinstance(icon, str) else None,
        )
    return records


@dataclass(frozen=True, repr=False)
class _Query:
    """One request to build. It has no ``repr`` of its own, since it holds the key, the place and the time.

    Attributes:
        endpoint: The endpoint the span is asked of.
        latitude: Latitude, in plain decimal notation.
        longitude: Longitude, likewise.
        first: The first hour wanted, in seconds since the epoch.
        last: The last hour wanted, likewise.
        archived: Whether ``endpoint`` is the archive.
        api_key: The service's key, if any.
    """

    endpoint: str
    latitude: str
    longitude: str
    first: int
    last: int
    archived: bool
    api_key: str | None


@dataclass(frozen=True)
class _Service:
    """What sets one weather service apart.

    Attributes:
        url: Builds the request URL. It must cover one hour more than asked, which holds what fell in the last.
        records: Reads the decoded answer into records keyed by their time in seconds since the epoch. The second
            argument says whether the archive answered.
        earliest: When its records begin. It refuses anything earlier, or makes it up.
        reach: How far ahead it is asked for a record. A little less than it has, because one it has not yet would
            read as an hour without weather, for good.
        unknown_key_status: What it answers to a key it does not know.
    """

    url: Callable[[_Query], str]
    records: Callable[[Any, bool], dict[int, _Record]]
    earliest: datetime
    reach: timedelta
    unknown_key_status: int


_SERVICES = {
    # It has all of the next 14 days and part of the one after, and refuses a later one.
    "open-meteo": _Service(
        _open_meteo_url, _open_meteo_records, datetime(1940, 1, 1, tzinfo=UTC), timedelta(days=13), 400
    ),
    # It has the hours of the next 14 days, and only a summary of a later one.
    "visual-crossing": _Service(_visual_crossing_url, _visual_crossing_records, _EPOCH, timedelta(days=13), 401),
    # It has 47 hours after the current one, and answers with no record for a later one. Before 1979 it answers with
    # records of zeros.
    "openweather": _Service(
        _openweather_url, _openweather_records, datetime(1979, 1, 1, tzinfo=UTC), timedelta(hours=46), 401
    ),
}


def _condition(record: _Record, following: _Record) -> WeatherCondition | None:
    """Return the condition of the hour from ``record`` to ``following``: what fell, else the sky."""
    if following.condition in _FALLING:
        return following.condition
    if record.condition in _FALLING:
        # That fell before this hour, and hides the sky at its start, so the sky is the one at its end.
        return following.condition
    return record.condition


def _hours(records: Mapping[int, _Record], first: int, last: int) -> tuple[HourlyWeather, ...]:
    """Return the weather of each hour from ``first`` to ``last``, leaving out an hour with none."""
    hours = []
    for time in range(first, last + _HOUR, _HOUR):
        record, following = records.get(time, _NO_RECORD), records.get(time + _HOUR, _NO_RECORD)
        weather = {
            "temperature": record.temperature,
            "apparent_temperature": record.apparent_temperature,
            "humidity": record.humidity,
            "wind_speed": record.wind_speed,
            "wind_gust": record.wind_gust if record.wind_gust is not None else following.past_gust,
            "wind_direction": record.wind_direction,
            "precipitation": following.past_precipitation,
        }
        condition = _condition(record, following)
        # ``is_day`` alone is no weather: Open-Meteo works it out for hours it has nothing else for.
        if condition is not None or any(value is not None for value in weather.values()):
            hours.append(HourlyWeather(time=_instant(time), **weather, condition=condition, is_day=record.is_day))
    return tuple(hours)


class NullWeather:
    """``WeatherProvider`` that knows nothing.

    Selected when weather is not configured or is configured in a way that cannot be used, so the domain has one
    code path: it always has a provider and always just calls it.
    """

    def lookup(
        self,
        latitude: float,
        longitude: float,
        start: datetime,
        end: datetime,
        *,
        max_wait_seconds: float,
        reservation_key: str | None = None,
    ) -> WeatherOutcome:
        """Return a final answer of nothing — no weather service is configured.

        Raises:
            ValueError: As :meth:`HttpWeather.lookup`.
        """
        check_weather_query(
            latitude, longitude, start, end, max_wait_seconds=max_wait_seconds, reservation_key=reservation_key
        )
        return WeatherOutcome()


@dataclass(frozen=True)
class WeatherEndpoints:
    """Where a service answers, built by :func:`resolve_endpoints`.

    Attributes:
        host: The ``host[:port]`` the rate and daily budgets belong to. One for both endpoints, because a service
            with two hosts counts them together.
        recent: The endpoint for the last :data:`_RECENT` and the days ahead.
        archive: The endpoint for anything older.
    """

    host: str
    recent: str
    archive: str


def _no_login(request: "requests.PreparedRequest") -> "requests.PreparedRequest":
    """Leave the request as it is: without a hook, ``requests`` adds a ``.netrc`` login for the host, or for any."""
    return request


class HttpWeather(UpstreamBackend):
    """``WeatherProvider`` backed by an hourly weather HTTP service.

    Args:
        service: The service asked — ``"open-meteo"``, ``"visual-crossing"`` or ``"openweather"``.
        endpoints: Where it answers, validated by the composition root through :func:`resolve_endpoints`.
        state: Holds the rate gate, the upstream's back-off and the day's count of requests.
        clock: Sets ``retry_at``, waits out a turn within the wait bound, and says which UTC day it is.
        api_key: Sent with every request, for a service that takes one.
        min_interval_seconds: Minimum gap between two requests to this service, at most a day. ``0`` disables
            throttling.
        daily_limit: Most requests a UTC day, counted in ``state``. ``0`` means no limit.
        user_agent: ``User-Agent`` sent upstream.
    """

    def __init__(
        self,
        service: str,
        endpoints: WeatherEndpoints,
        *,
        state: StateProvider,
        clock: ClockProvider,
        api_key: str | None = None,
        min_interval_seconds: float = 0.0,
        daily_limit: int = 0,
        user_agent: str = "jasil (Weather)",
    ) -> None:
        super().__init__(
            capability="weather",
            label="Weather",
            log=logger,
            service=service,
            host=endpoints.host,
            state=state,
            clock=clock,
            min_interval_seconds=min_interval_seconds,
            user_agent=user_agent,
        )
        self._adapter = _SERVICES[service]
        self._endpoints = endpoints
        self._api_key = api_key
        self._daily_limit = daily_limit

    def lookup(
        self,
        latitude: float,
        longitude: float,
        start: datetime,
        end: datetime,
        *,
        max_wait_seconds: float,
        reservation_key: str | None = None,
    ) -> WeatherOutcome:
        """Return the weather of every hour that overlaps the span, or say when to ask again.

        :meth:`UpstreamBackend._ask` says which answers are final and when the others are worth asking again. A
        request refused for its key or plan (401, 402, 403, or 400 where the service answers that to a key it does
        not know) is asked again after :data:`_REFUSED_KEY_RETRY_SECONDS`, and one past the daily limit at the next
        UTC midnight. A span from before the service's records begin is a final nothing, and one that ends past the
        forecast is asked again once the forecast reaches it; neither is sent.

        Args:
            latitude: WGS-84 latitude in decimal degrees.
            longitude: WGS-84 longitude in decimal degrees.
            start: Start of the span, timezone-aware.
            end: End of the span, exclusive, timezone-aware. Equal to ``start`` for the hour holding that instant.
            max_wait_seconds: The longest this call sleeps for its turn under the rate limit.
            reservation_key: Books the next turn under this name when none is free within ``max_wait_seconds``,
                and runs at it when called again with the same name.

        Returns:
            The outcome. Never raises for an upstream or state failure.

        Raises:
            ValueError: When a coordinate is not finite or out of range, ``start`` or ``end`` has no timezone,
                ``end`` is before ``start`` or more than 12 hours after it, ``max_wait_seconds`` is negative or not
                finite, or ``reservation_key`` is empty or too long.
        """
        check_weather_query(
            latitude, longitude, start, end, max_wait_seconds=max_wait_seconds, reservation_key=reservation_key
        )
        if start < self._adapter.earliest:
            return WeatherOutcome()
        first = int(start.timestamp() // _HOUR) * _HOUR
        # The end is exclusive, so the last hour is the one before it, but never before the first.
        last = max(first, int(-(-end.timestamp() // _HOUR) - 1) * _HOUR)
        now = self._clock.now()
        # What fell in the last hour is in the record after it, so that is the one the forecast must reach.
        opens = _instant(last + _HOUR - int(self._adapter.reach.total_seconds()))
        if opens > now:
            return WeatherOutcome(retry_at=opens)
        archived = start < now - _RECENT
        query = _Query(
            endpoint=self._endpoints.archive if archived else self._endpoints.recent,
            # Fixed-point, about 0.1 m: a small float would otherwise be written as ``1e-05``.
            latitude=f"{latitude:.6f}",
            longitude=f"{longitude:.6f}",
            first=first,
            last=last,
            archived=archived,
            api_key=self._api_key,
        )
        answer = self._ask(
            self._adapter.url(query),
            lambda payload: _hours(self._adapter.records(payload, archived), first, last),
            max_wait_seconds=max_wait_seconds,
            reservation_key=reservation_key,
            auth=_no_login,
        )
        if answer.value is None:
            return WeatherOutcome(retry_at=answer.retry_at)
        return WeatherOutcome(answer.value, self._service)

    def _retry_seconds(self, error: Exception) -> float | None:
        """Return when a failed request is worth another try, a refused key included."""
        status = getattr(getattr(error, "response", None), "status_code", None)
        refused = status in _REFUSED_KEY_STATUSES or (
            self._api_key is not None and status == self._adapter.unknown_key_status
        )
        return _REFUSED_KEY_RETRY_SECONDS if refused else super()._retry_seconds(error)

    def _admit(self, max_wait_seconds: float, reservation_key: str | None) -> datetime | None:
        """Wait for this request's turn and count it against the day, or return when to retry instead.

        The count is read first, so that a lookup past the limit takes no turn, and raised last, so that one
        deferred by the rate limit or a back-off does not use the allowance up. Of several lookups that all saw
        the last request free, the raise lets one through.
        """
        if (retry_at := self._defer_when_spent(counting=False)) is not None:
            return retry_at
        if (retry_at := super()._admit(max_wait_seconds, reservation_key)) is not None:
            return retry_at
        return self._defer_when_spent(counting=True)

    def _defer_when_spent(self, *, counting: bool) -> datetime | None:
        """Return when to retry once the day's requests are used up, or None while one is left.

        Args:
            counting: Count this request, rather than only read the count.
        """
        if self._daily_limit <= 0:
            return None
        now = self._clock.now().astimezone(UTC)
        key = f"jasil:weather:daily:{self._upstream}:{now.date().isoformat()}"
        try:
            if counting:
                spent = self._state.incr(key, ttl_seconds=_DAILY_COUNT_TTL_SECONDS) > self._daily_limit
            else:
                spent = int(self._state.get(key) or 0) >= self._daily_limit
        except (StateBackendUnavailableError, ValueError) as error:
            # Without the count the limit cannot be kept, so nothing is sent. An outage passes; a value that is not
            # a count does not, until the day ends or someone deletes it.
            logger.log(
                logging.WARNING if isinstance(error, StateBackendUnavailableError) else logging.ERROR,
                "Weather via %s could not read its daily count - %s",
                self._service,
                type(error).__name__,
            )
            return self._retry_later()
        if not spent:
            return None
        logger.debug("Weather via %s deferred: the daily limit is reached", self._service)
        return now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)


#: Open-Meteo's forecast host for its paying customers.
_CUSTOMER_OPEN_METEO = "customer-api.open-meteo.com"

#: Open-Meteo's own forecast hosts. Named in the configuration they still mean the hosted service, whose archive has
#: a host of its own.
_HOSTED_OPEN_METEO = frozenset({"", "api.open-meteo.com", _CUSTOMER_OPEN_METEO})

#: The services with one host, and the one endpoint each answers at.
_FIXED_ENDPOINTS = {
    "visual-crossing": ("weather.visualcrossing.com", "/VisualCrossingWebServices/rest/services/timeline"),
    "openweather": ("api.openweathermap.org", "/data/4.0/onecall/timeline/1h"),
}


def resolve_endpoints(
    service: str,
    host: str,
    *,
    use_https: bool,
    has_key: bool,
    path_prefix: str = "",
    allowed_hosts: Sequence[str] = (),
) -> tuple[WeatherEndpoints | None, str | None]:
    """Return where a service answers, validating a host the operator configured.

    Args:
        service: ``"open-meteo"``, ``"visual-crossing"`` or ``"openweather"``.
        host: The configured bare ``host[:port]`` authority, or ``""`` for the service's own.
        use_https: Whether to address the host over HTTPS.
        has_key: Whether an API key is configured, which hosted Open-Meteo serves from other hosts and OpenWeather
            does not answer without.
        path_prefix: What comes before the API's path: empty, or a path that starts with a slash and does not end
            with one. Not validated here.
        allowed_hosts: Hostnames and CIDRs exempt from the SSRF address denylist, so a self-hosted instance on a
            private network stays reachable.

    Returns:
        ``(endpoints, None)`` for an accepted host, else ``(None, reason)``. The reason is already logged.
    """
    # The port HTTPS uses anyway does not make it another host.
    name = host.lower().removesuffix(":443") if use_https else host.lower()
    if service in _FIXED_ENDPOINTS:
        fixed_host, path = _FIXED_ENDPOINTS[service]
        if name not in ("", fixed_host) or path_prefix:
            reason = "takes no other host or path"
            logger.warning("weather.uri: %s:// %s; weather is disabled", service, reason)
            return None, reason
        if service == "openweather" and not has_key:
            reason = "needs a key"
            logger.warning("weather.uri: %s:// %s, in weather.api_key; weather is disabled", service, reason)
            return None, reason
        url = f"https://{fixed_host}{path}"
        return WeatherEndpoints(fixed_host, url, url), None
    if name in _HOSTED_OPEN_METEO:
        if path_prefix or not use_https:
            reason = "is reached over HTTPS and without a path unless it names a host of your own"
            logger.warning("weather.uri: open-meteo:// %s; weather is disabled", reason)
            return None, reason
        if name == _CUSTOMER_OPEN_METEO and not has_key:
            reason = "needs a key for the host it names"
            logger.warning("weather.uri: open-meteo:// %s, in weather.api_key; weather is disabled", reason)
            return None, reason
        prefix = "customer-" if has_key else ""
        return (
            WeatherEndpoints(
                f"{prefix}api.open-meteo.com",
                f"https://{prefix}api.open-meteo.com/v1/forecast",
                f"https://{prefix}archive-api.open-meteo.com/v1/archive",
            ),
            None,
        )
    if f".{name.partition(':')[0]}".endswith(".open-meteo.com"):
        # Taken for a server of the operator's own, it would be asked for paths it does not have.
        reason = "takes no other host of the hosted service; leave the host out"
        logger.warning("weather.uri: open-meteo:// %s; weather is disabled", reason)
        return None, reason
    rejection = host_rejection_reason(
        host, use_https=use_https, allowed_hosts=allowed_hosts, label="Weather", feature="weather", log=logger
    )
    if rejection is not None:
        return None, rejection
    base = f"{'https' if use_https else 'http'}://{host}{path_prefix}/v1"
    return WeatherEndpoints(host, f"{base}/forecast", f"{base}/archive"), None
