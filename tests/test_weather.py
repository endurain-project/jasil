"""Hourly weather over HTTP: what each service is asked, how its answer is read, and what it may cost.

The gate, the back-off, the deadline and the redaction are the shared request code's, which ``test_geocoding.py``
covers in depth; here they are checked to hold for weather too, for every service. No DNS and no HTTP happen.
"""

import gzip
import itertools
import json
import math
import re
import socket
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import pytest
import responses

import jasil._core.network as network
import jasil.backends._upstream_http as upstream_http
from jasil.backends.state_memory import MemoryState
from jasil.backends.weather_http import HttpWeather, NullWeather, resolve_endpoints
from jasil.providers import (
    MAX_WEATHER_SPAN,
    HourlyWeather,
    StateBackendUnavailableError,
    WeatherCondition,
    WeatherOutcome,
    WeatherProvider,
)
from jasil.testing import FixedClock

SERVICES = ["open-meteo", "visual-crossing", "openweather"]
ANY_URL = re.compile(r"https?://.*")
KEY = "S3CRETKEY"
LATITUDE, LONGITUDE = 38.7223, -9.1393
#: ``FixedClock`` starts at 2026-01-01 12:00 UTC, so this is the day before.
TEN = datetime(2025, 12, 31, 10, tzinfo=UTC)
HOUR = timedelta(hours=1)


def _weather(service="open-meteo", *, host="", use_https=True, api_key=None, state=None, clock=None, **kwargs):
    """An ``HttpWeather`` on a state of its own, on the same clock, unless the test shares one."""
    clock = clock or FixedClock()
    if service == "openweather" and api_key is None:
        api_key = KEY  # it has no use without one
    endpoints, reason = resolve_endpoints(
        service, host, use_https=use_https, has_key=api_key is not None, allowed_hosts=("10.0.0.0/8",)
    )
    assert endpoints is not None, reason
    return HttpWeather(
        service,
        endpoints,
        state=state if state is not None else MemoryState(clock),
        clock=clock,
        api_key=api_key,
        **kwargs,
    )


def _lookup(backend, start=TEN, end=None, **kwargs) -> WeatherOutcome:
    return backend.lookup(LATITUDE, LONGITUDE, start, end or start + HOUR, **{"max_wait_seconds": 0, **kwargs})


def _open_meteo(start: datetime, **columns) -> dict:
    """An Open-Meteo answer with one record an hour from ``start``."""
    count = max(len(values) for values in columns.values())
    times = [int((start + n * HOUR).timestamp()) for n in range(count)]
    return {"latitude": 38.7, "utc_offset_seconds": 0, "hourly": {"time": times, **columns}}


def _visual_crossing(start: datetime, *records: dict) -> dict:
    """A Visual Crossing answer with one record an hour from ``start``, split into days as the service does."""
    days: dict = {}
    for n, record in enumerate(records):
        moment = start + n * HOUR
        days.setdefault(moment.date(), []).append({"datetimeEpoch": int(moment.timestamp()), **record})
    return {"queryCost": len(records), "days": [{"hours": hours} for hours in days.values()]}


def _openweather(start: datetime, *records: dict) -> dict:
    """An OpenWeather answer with one record an hour from ``start``, and the links it must not follow."""
    link = f"http://api.openweathermap.org/data/4.0/onecall/timeline/1h?appid={KEY}"
    data = [{"dt": int((start + n * HOUR).timestamp()), **record} for n, record in enumerate(records)]
    return {"timezone_offset": 0, "data": data, "prev": link, "next": link}


#: What each service calls a field: the Open-Meteo column, the Visual Crossing element and the OpenWeather one.
NAMES = {
    "temperature": ("temperature_2m", "temp", "temp"),
    "apparent_temperature": ("apparent_temperature", "feelslike", "feels_like"),
    "humidity": ("relative_humidity_2m", "humidity", "humidity"),
    "wind_speed": ("wind_speed_10m", "windspeed", "wind_speed"),
    "wind_gust": ("wind_gusts_10m", "windgust", "wind_gust"),
    "wind_direction": ("wind_direction_10m", "winddir", "wind_deg"),
    "precipitation": ("precipitation", "precip", "rain"),
}


def _series(service: str, start: datetime, **fields: list) -> dict:
    """An answer of ``service`` with these fields, each a list with one value an hour from ``start``."""
    names = {field: NAMES[field][SERVICES.index(service)] for field in fields}
    if service == "open-meteo":
        return _open_meteo(start, **{names[field]: values for field, values in fields.items()})
    records = [
        {names[field]: value for field, value in zip(fields, hour, strict=True)}
        for hour in zip(*fields.values(), strict=True)
    ]
    if service == "visual-crossing":
        return _visual_crossing(start, *records)
    return _openweather(start, *({**r, "rain": {"1h": r["rain"]}} if "rain" in r else r for r in records))


def _answer(service: str) -> dict:
    return _series(service, TEN, temperature=[12.5, 13.0])


def _sent() -> tuple[str, dict[str, str]]:
    """The one request made, as its URL without the query, and its query."""
    [call] = responses.calls
    parts = urlsplit(call.request.url)
    return f"{parts.scheme}://{parts.netloc}{parts.path}", {k: v[0] for k, v in parse_qs(parts.query).items()}


@pytest.fixture
def resolves_to(monkeypatch):
    """Point every hostname at a chosen address, so no test does real DNS."""

    def _install(address: str) -> None:
        monkeypatch.setattr(
            network.socket,
            "getaddrinfo",
            lambda *args, **kwargs: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 0))],
        )

    return _install


BAD_QUERIES = [
    pytest.param({"start": TEN.replace(tzinfo=None)}, "timezone", id="naive-start"),
    pytest.param({"end": TEN.replace(tzinfo=None)}, "timezone", id="naive-end"),
    pytest.param({"end": TEN - timedelta(seconds=1)}, "before", id="end-before-start"),
    pytest.param({"end": TEN + MAX_WEATHER_SPAN + timedelta(seconds=1)}, "12 hours", id="span-too-long"),
    pytest.param({"latitude": math.nan}, "latitude", id="latitude-nan"),
    pytest.param({"latitude": 90.1}, "latitude", id="latitude-too-far-north"),
    pytest.param({"latitude": -90.1}, "latitude", id="latitude-too-far-south"),
    pytest.param({"longitude": math.inf}, "longitude", id="longitude-infinite"),
    pytest.param({"longitude": 180.1}, "longitude", id="longitude-too-far-east"),
    pytest.param({"longitude": -180.1}, "longitude", id="longitude-too-far-west"),
    pytest.param({"max_wait_seconds": -1.0}, "max_wait_seconds", id="negative-wait"),
    pytest.param({"reservation_key": ""}, "reservation_key", id="empty-reservation-key"),
]


@pytest.mark.parametrize("provider", [NullWeather, _weather], ids=["null", "http"])
class TestTheQueryIsChecked:
    """A caller's mistake raises on every backend, so it does not first appear when weather is switched on."""

    @responses.activate
    @pytest.mark.parametrize(("changes", "message"), BAD_QUERIES)
    def test_a_bad_query_is_refused(self, provider, changes, message):
        query = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "start": TEN,
            "end": TEN + HOUR,
            "max_wait_seconds": 0,
            **changes,
        }

        with pytest.raises(ValueError, match=message) as exc_info:
            provider().lookup(**query)

        for name in ("latitude", "longitude", "start", "end"):
            # The place and the time are the host's user's; of a time, the date is enough to look for.
            assert str(query[name])[:10] not in str(exc_info.value)
        assert len(responses.calls) == 0

    @responses.activate
    @pytest.mark.parametrize(("latitude", "longitude"), [(90, 180), (-90, -180)])
    def test_the_poles_and_the_date_line_are_places(self, provider, latitude, longitude):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))

        assert provider().lookup(latitude, longitude, TEN, TEN, max_wait_seconds=0).retry_at is None

    def test_it_satisfies_the_protocol(self, provider):
        assert isinstance(provider(), WeatherProvider)


class TestASpanAcrossAClockChange:
    """Python compares two times in one zone by the clock on the wall, which a change of the clocks sets wrong."""

    LISBON = ZoneInfo("Europe/Lisbon")
    #: 01:50 before the clocks go back, and 01:10 after, twenty minutes later.
    BEFORE = datetime(2025, 10, 26, 1, 50, tzinfo=LISBON)
    AFTER = datetime(2025, 10, 26, 1, 10, fold=1, tzinfo=LISBON)

    def test_twenty_minutes_over_the_change_are_accepted(self):
        assert _lookup(NullWeather(), self.BEFORE, self.AFTER) == WeatherOutcome()

    def test_an_end_really_before_the_start_is_refused(self):
        with pytest.raises(ValueError, match="before"):
            _lookup(NullWeather(), self.AFTER, self.BEFORE)

    def test_the_longest_span_is_twelve_hours_that_passed(self):
        autumn = datetime(2025, 10, 26, 0, 30, tzinfo=self.LISBON)
        spring = datetime(2025, 3, 30, 0, 30, tzinfo=self.LISBON)

        assert _lookup(NullWeather(), spring, spring + 13 * HOUR) == WeatherOutcome()
        with pytest.raises(ValueError, match="12 hours"):
            _lookup(NullWeather(), autumn, autumn + 12 * HOUR)


class TestNullWeather:
    def test_a_lookup_is_a_final_answer_of_nothing(self):
        assert _lookup(NullWeather(), reservation_key="job-1") == WeatherOutcome((), None, None)


class TestTheHoursReturned:
    """Every hour that overlaps the span, whichever service answered."""

    @pytest.mark.parametrize("service", SERVICES)
    @responses.activate
    @pytest.mark.parametrize(
        ("start", "end", "expected"),
        [
            pytest.param("10:10", "10:50", [10], id="inside-one-hour"),
            pytest.param("10:40", "11:20", [10, 11], id="forty-minutes-over-two-hours"),
            pytest.param("10:00", "11:00", [10], id="the-end-is-exclusive"),
            pytest.param("10:00", "11:01", [10, 11], id="a-minute-into-the-next"),
            pytest.param("10:30", "10:30", [10], id="an-instant"),
            pytest.param("11:00", "11:00", [11], id="an-instant-on-the-hour"),
        ],
    )
    def test_a_short_span(self, service, start, end, expected):
        temperatures = [float(hour) for hour in range(24)]
        midnight = TEN.replace(hour=0)
        responses.add(responses.GET, ANY_URL, json=_series(service, midnight, temperature=temperatures))

        def at(text):
            return datetime.fromisoformat(f"2025-12-31T{text}+00:00")

        outcome = _lookup(_weather(service), at(start), at(end))

        assert [hour.time for hour in outcome.hours] == [TEN.replace(hour=hour) for hour in expected]
        assert [hour.temperature for hour in outcome.hours] == [float(hour) for hour in expected]
        assert (outcome.source, outcome.retry_at) == (service, None)

    @responses.activate
    @pytest.mark.parametrize("service", SERVICES)
    def test_a_span_across_midnight(self, service):
        start = TEN.replace(hour=22, minute=30)
        first = start.replace(minute=0)
        values = [1.0, 2.0, 3.0, 4.0, 5.0]
        responses.add(responses.GET, ANY_URL, json=_series(service, first, temperature=values))

        outcome = _lookup(_weather(service), start, start + 3 * HOUR)

        assert [hour.time for hour in outcome.hours] == [first + n * HOUR for n in range(4)]
        assert [hour.temperature for hour in outcome.hours] == values[:4]

    @responses.activate
    def test_a_time_before_1970(self):
        """Open-Meteo's archive starts in 1940, and not every platform converts a negative timestamp."""
        start = datetime(1950, 7, 1, 6, tzinfo=UTC)
        responses.add(responses.GET, ANY_URL, json=_open_meteo(start, temperature_2m=[12.5]))

        [hour] = _lookup(_weather(), start).hours

        assert hour.time == start
        assert _sent()[1]["start_date"] == "1950-07-01"

    @responses.activate
    def test_times_are_utc_whatever_zone_was_asked_in(self):
        responses.add(responses.GET, ANY_URL, json=_open_meteo(TEN, temperature_2m=[12.5]))
        nepal = timezone(timedelta(hours=5, minutes=45))

        [hour] = _lookup(_weather(), TEN.astimezone(nepal)).hours

        assert (hour.time, hour.time.utcoffset()) == (TEN, timedelta(0))

    @responses.activate
    @pytest.mark.parametrize("service", SERVICES)
    def test_the_longest_span_is_one_request(self, service):
        """It is within the 20 records OpenWeather answers with, which has a link to the rest."""
        responses.add(responses.GET, ANY_URL, json=_series(service, TEN, temperature=[1.0] * 20))
        start = TEN + timedelta(minutes=30)

        outcome = _lookup(_weather(service), start, start + MAX_WEATHER_SPAN)

        assert [hour.time for hour in outcome.hours] == [TEN + n * HOUR for n in range(13)]
        assert len(responses.calls) == 1


class TestOpenMeteoRequests:
    @responses.activate
    def test_a_recent_span_asks_the_forecast_for_its_hours_and_the_one_after(self):
        """The hour after holds what fell during the last one."""
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))

        _lookup(_weather(), TEN + timedelta(minutes=5), TEN + timedelta(minutes=45))

        url, query = _sent()
        assert url == "https://api.open-meteo.com/v1/forecast"
        assert query == {
            "latitude": "38.722300",
            "longitude": "-9.139300",
            "hourly": "temperature_2m,apparent_temperature,relative_humidity_2m,precipitation,weather_code,"
            "wind_speed_10m,wind_direction_10m,wind_gusts_10m,is_day",
            "wind_speed_unit": "ms",
            "timeformat": "unixtime",
            "start_hour": "2025-12-31T10:00",
            "end_hour": "2025-12-31T11:00",
        }

    @responses.activate
    def test_an_older_span_asks_the_archive_for_whole_days(self):
        start = datetime(2015, 6, 1, 22, 30, tzinfo=UTC)
        responses.add(
            responses.GET, ANY_URL, json=_open_meteo(start.replace(hour=0, minute=0), temperature_2m=[1.0] * 48)
        )

        outcome = _lookup(_weather(), start, start + HOUR)

        url, query = _sent()
        assert url == "https://archive-api.open-meteo.com/v1/archive"
        assert (query["start_date"], query["end_date"]) == ("2015-06-01", "2015-06-02")
        assert "start_hour" not in query
        assert [hour.time.hour for hour in outcome.hours] == [22, 23]

    @responses.activate
    @pytest.mark.parametrize(
        ("age", "path"),
        [(timedelta(days=90), "/v1/forecast"), (timedelta(days=90, seconds=1), "/v1/archive")],
        ids=["ninety-days", "older"],
    )
    def test_ninety_days_split_recent_from_old(self, age, path):
        clock = FixedClock()
        responses.add(responses.GET, ANY_URL, json={"hourly": {"time": []}})

        _lookup(_weather(clock=clock), clock.now() - age)

        assert urlsplit(responses.calls[0].request.url).path == path

    @responses.activate
    @pytest.mark.parametrize(
        ("host", "use_https", "api_key", "start", "url"),
        [
            ("", True, KEY, TEN, "https://customer-api.open-meteo.com/v1/forecast"),
            ("", True, KEY, TEN.replace(year=2015), "https://customer-archive-api.open-meteo.com/v1/archive"),
            # Naming the hosted service explicitly is still the hosted service: its archive has a host of its own.
            ("API.open-meteo.com", True, None, TEN.replace(year=2015), "https://archive-api.open-meteo.com/v1/archive"),
            ("customer-api.open-meteo.com", True, KEY, TEN, "https://customer-api.open-meteo.com/v1/forecast"),
            ("meteo.test:8080", True, None, TEN, "https://meteo.test:8080/v1/forecast"),
            ("meteo.test:8080", True, KEY, TEN.replace(year=2015), "https://meteo.test:8080/v1/archive"),
        ],
        ids=["key-recent", "key-archive", "hosted-by-name", "customer-by-name", "custom-recent", "custom-archive"],
    )
    def test_the_host_follows_the_key_and_the_configuration(self, resolves_to, host, use_https, api_key, start, url):
        resolves_to("93.184.216.34")
        responses.add(responses.GET, ANY_URL, json={"hourly": {"time": []}})

        _lookup(_weather(host=host, use_https=use_https, api_key=api_key), start)

        sent, query = _sent()
        assert sent == url
        assert query.get("apikey") == api_key

    @responses.activate
    def test_a_private_cleartext_host(self):
        responses.add(responses.GET, ANY_URL, json={"hourly": {"time": []}})

        _lookup(_weather(host="10.0.0.5:8080", use_https=False))

        assert _sent()[0] == "http://10.0.0.5:8080/v1/forecast"


class TestOpenMeteoAnswers:
    @responses.activate
    def test_what_fell_in_an_hour_comes_from_the_record_after_it(self):
        """``precipitation``, a code for rain and the forecast's gusts describe the hour before their time."""
        responses.add(
            responses.GET,
            ANY_URL,
            json=_open_meteo(
                TEN,
                temperature_2m=[12.5, 13.5],
                apparent_temperature=[11.0, 12.0],
                relative_humidity_2m=[80, 70],
                precipitation=[9.9, 0.4],
                weather_code=[2, 61],
                wind_speed_10m=[3.5, 4.5],
                wind_direction_10m=[270, 280],
                wind_gusts_10m=[99.0, 8.25],
                is_day=[1, 0],
            ),
        )

        assert _lookup(_weather()).hours == (
            HourlyWeather(
                time=TEN,
                temperature=12.5,
                apparent_temperature=11.0,
                humidity=80.0,
                wind_speed=3.5,
                wind_gust=8.25,
                wind_direction=270.0,
                precipitation=0.4,
                condition=WeatherCondition.RAIN,
                is_day=True,
            ),
        )

    @responses.activate
    def test_an_archived_gust_is_that_of_the_hour_itself(self):
        start = datetime(2015, 6, 1, 0, tzinfo=UTC)
        responses.add(
            responses.GET, ANY_URL, json=_open_meteo(start, wind_gusts_10m=[5.0, 9.0], precipitation=[0.1, 0.2])
        )

        [hour] = _lookup(_weather(), start).hours

        assert (hour.wind_gust, hour.precipitation) == (5.0, 0.2)

    @responses.activate
    def test_a_gust_the_archive_does_not_have_is_not_taken_from_the_next_hour(self):
        start = datetime(2015, 6, 1, 0, tzinfo=UTC)
        responses.add(
            responses.GET, ANY_URL, json=_open_meteo(start, wind_gusts_10m=[None, 9.0], temperature_2m=[1.0, 1.0])
        )

        [hour] = _lookup(_weather(), start).hours

        assert hour.wind_gust is None

    @responses.activate
    @pytest.mark.parametrize(
        ("codes", "condition"),
        [
            ([0, 0], WeatherCondition.CLEAR),
            ([1, 0], WeatherCondition.CLEAR),
            ([2, 0], WeatherCondition.PARTLY_CLOUDY),
            ([3, 0], WeatherCondition.CLOUDY),
            ([45, 0], WeatherCondition.FOG),
            ([48, 0], WeatherCondition.FOG),
            *(([0, code], WeatherCondition.DRIZZLE) for code in (51, 53, 55)),
            *(([0, code], WeatherCondition.FREEZING_RAIN) for code in (56, 57, 66, 67)),
            *(([0, code], WeatherCondition.RAIN) for code in (61, 63, 65, 80, 81, 82)),
            *(([0, code], WeatherCondition.SNOW) for code in (71, 73, 75, 77, 85, 86)),
            *(([0, code], WeatherCondition.THUNDERSTORM) for code in (95, 96, 97, 99)),
            # The rain of this record fell before the hour, so the sky is read at its end.
            ([61, 3], WeatherCondition.CLOUDY),
            ([61, None], None),
            ([4, 0], None),
            ([None, 0], None),
            (["0", "61"], None),
            ([True, [61]], None),
        ],
    )
    def test_each_code_maps_to_a_condition_or_to_nothing(self, codes, condition):
        responses.add(responses.GET, ANY_URL, json=_open_meteo(TEN, weather_code=codes, temperature_2m=[1.0, 1.0]))

        assert _lookup(_weather()).hours[0].condition is condition

    @responses.activate
    @pytest.mark.parametrize(
        ("value", "expected"), [(1, True), (0, False), (None, None), (2, None), ("1", None), ([1], None)]
    )
    def test_day_or_night_is_the_services_own_flag(self, value, expected):
        responses.add(responses.GET, ANY_URL, json=_open_meteo(TEN, temperature_2m=[1.0], is_day=[value]))

        assert _lookup(_weather()).hours[0].is_day is expected


class TestVisualCrossing:
    @responses.activate
    def test_it_asks_for_exactly_the_hours_it_needs(self):
        """Each hour is a billed record, so whole days would cost several times as much."""
        responses.add(responses.GET, ANY_URL, json=_answer("visual-crossing"))

        _lookup(_weather("visual-crossing"), TEN + timedelta(minutes=5), TEN + timedelta(minutes=45))

        url, query = _sent()
        start, end = int(TEN.timestamp()), int((TEN + 2 * HOUR).timestamp())
        assert url == (
            "https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/"
            f"38.722300,-9.139300/{start}/{end}"
        )
        assert query == {
            "unitGroup": "metric",
            "include": "hours",
            "timezone": "Z",
            "options": "useexacttimeinterval",
            "iconSet": "icons2",
            "elements": "datetimeEpoch,temp,feelslike,humidity,precip,windspeed,winddir,windgust,icon",
        }

    @responses.activate
    def test_the_key_is_sent_when_there_is_one(self):
        responses.add(responses.GET, ANY_URL, json=_answer("visual-crossing"))

        _lookup(_weather("visual-crossing", api_key=KEY))

        assert _sent()[1]["key"] == KEY

    @responses.activate
    def test_it_accepts_gzip(self):
        """Without a key the service refuses a request that does not."""
        responses.add(responses.GET, ANY_URL, json=_answer("visual-crossing"))

        _lookup(_weather("visual-crossing"))

        assert "gzip" in responses.calls[0].request.headers["Accept-Encoding"]

    @responses.activate
    def test_wind_is_converted_and_what_fell_comes_from_the_record_after(self):
        responses.add(
            responses.GET,
            ANY_URL,
            json=_visual_crossing(
                TEN,
                {
                    "temp": 5.0,
                    "feelslike": 2.0,
                    "humidity": 81.5,
                    "precip": 9.9,
                    "windspeed": 36.0,
                    "winddir": 270.0,
                    "windgust": 72.0,
                    "icon": "clear-day",
                },
                {"precip": 0.6, "windspeed": 99.0, "windgust": 99.0, "icon": "rain"},
            ),
        )

        assert _lookup(_weather("visual-crossing")).hours == (
            HourlyWeather(
                time=TEN,
                temperature=5.0,
                apparent_temperature=2.0,
                humidity=81.5,
                wind_speed=pytest.approx(10.0),
                wind_gust=pytest.approx(20.0),
                wind_direction=270.0,
                precipitation=0.6,
                condition=WeatherCondition.RAIN,
                is_day=True,
            ),
        )

    @responses.activate
    @pytest.mark.parametrize(
        ("icons", "condition", "is_day"),
        [
            (["clear-day", "clear-day"], WeatherCondition.CLEAR, True),
            (["clear-night", "clear-day"], WeatherCondition.CLEAR, False),
            (["partly-cloudy-day", "clear-day"], WeatherCondition.PARTLY_CLOUDY, True),
            (["partly-cloudy-night", "clear-day"], WeatherCondition.PARTLY_CLOUDY, False),
            (["cloudy", "clear-day"], WeatherCondition.CLOUDY, None),
            (["fog", "clear-day"], WeatherCondition.FOG, None),
            (["wind", "clear-day"], None, None),
            (["clear-day", "rain"], WeatherCondition.RAIN, True),
            (["clear-night", "showers-day"], WeatherCondition.RAIN, False),
            (["clear-day", "showers-night"], WeatherCondition.RAIN, True),
            (["cloudy", "snow"], WeatherCondition.SNOW, None),
            (["showers-night", "snow-showers-day"], WeatherCondition.SNOW, False),
            (["snow-showers-day", "snow-showers-night"], WeatherCondition.SNOW, True),
            (["cloudy", "thunder-rain"], WeatherCondition.THUNDERSTORM, None),
            (["cloudy", "thunder-showers-day"], WeatherCondition.THUNDERSTORM, None),
            (["cloudy", "thunder-showers-night"], WeatherCondition.THUNDERSTORM, None),
            (["tornado-day", "clear-day"], None, None),
            ([None, None], None, None),
            ([["rain"], 7], None, None),
        ],
    )
    def test_each_icon_maps_to_a_condition_and_a_time_of_day(self, icons, condition, is_day):
        responses.add(
            responses.GET, ANY_URL, json=_visual_crossing(TEN, *({"temp": 1.0, "icon": icon} for icon in icons))
        )

        [hour] = _lookup(_weather("visual-crossing")).hours

        assert (hour.condition, hour.is_day) == (condition, is_day)


#: What OpenWeather answered on 2026-12-31 for a rain storm at Seattle airport, without its links.
SEATTLE = datetime(2023, 12, 5, 6, tzinfo=UTC)
SEATTLE_RECORDS = [
    {
        "dt": 1701756000,
        "temp": 13.62,
        "feels_like": 13.49,
        "pressure": 1011,
        "humidity": 94,
        "dew_point": 12.67,
        "uvi": 0,
        "clouds": 100,
        "visibility": 4828,
        "wind_speed": 3.13,
        "wind_deg": 196,
        "wind_gust": 6.71,
        "weather": [{"id": 501, "main": "Rain", "description": "moderate rain", "icon": "10n"}],
        "rain": {"1h": 1.26},
    },
    {
        "dt": 1701759600,
        "temp": 13.55,
        "feels_like": 13.42,
        "pressure": 1012,
        "humidity": 94,
        "dew_point": 12.6,
        "uvi": 0,
        "clouds": 100,
        "visibility": 4828,
        "wind_speed": 2.57,
        "wind_deg": 200,
        "weather": [{"id": 502, "main": "Rain", "description": "heavy intensity rain", "icon": "10n"}],
        "rain": {"1h": 4.3},
    },
]


class TestOpenWeather:
    @responses.activate
    def test_it_asks_for_the_records_from_the_first_hour_and_follows_no_link(self):
        responses.add(responses.GET, ANY_URL, json=_answer("openweather"))

        _lookup(_weather("openweather"), TEN + timedelta(minutes=5), TEN + timedelta(minutes=45))

        url, query = _sent()
        assert url == "https://api.openweathermap.org/data/4.0/onecall/timeline/1h"
        assert query == {
            "lat": "38.722300",
            "lon": "-9.139300",
            "start": str(int(TEN.timestamp())),
            "units": "metric",
            "appid": KEY,
        }

    @responses.activate
    def test_a_real_answer(self):
        """What fell in the hour is in the record after it, and the rest in its own."""
        responses.add(responses.GET, ANY_URL, json={"data": SEATTLE_RECORDS})

        assert _lookup(_weather("openweather"), SEATTLE).hours == (
            HourlyWeather(
                time=SEATTLE,
                temperature=13.62,
                apparent_temperature=13.49,
                humidity=94.0,
                wind_speed=3.13,
                wind_gust=6.71,
                wind_direction=196.0,
                precipitation=4.3,
                condition=WeatherCondition.RAIN,
                is_day=False,
            ),
        )

    @responses.activate
    @pytest.mark.parametrize(
        ("following", "precipitation"),
        [
            pytest.param({"rain": {"1h": 1.5}, "snow": {"1h": 0.25}}, 1.75, id="rain-and-snow"),
            pytest.param({"rain": {"1h": 300}, "snow": {"1h": 300}}, None, id="more-together-than-can-fall"),
            pytest.param({"snow": {"1h": 0.25}}, 0.25, id="snow"),
            pytest.param({"weather": [{"id": 800}]}, 0.0, id="a-dry-record-says-so-by-leaving-both-out"),
            pytest.param({"weather": [{"id": 701}]}, 0.0, id="mist-is-dry"),
            pytest.param({"weather": [{"id": 500}]}, None, id="rain-of-an-unknown-amount"),
            pytest.param({"weather": [{"id": 600}]}, None, id="snow-of-an-unknown-amount"),
            pytest.param({}, None, id="a-record-that-says-nothing"),
            pytest.param({"rain": {"1h": 1.5}, "snow": {"1h": "much"}}, None, id="half-of-it-cannot-be-read"),
            pytest.param({"rain": 1.5}, None, id="not-an-amount-an-hour"),
        ],
    )
    def test_what_fell(self, following, precipitation):
        responses.add(responses.GET, ANY_URL, json=_openweather(TEN, {"temp": 1.0}, {"temp": 1.0, **following}))

        assert _lookup(_weather("openweather")).hours[0].precipitation == precipitation

    @responses.activate
    @pytest.mark.parametrize(
        ("codes", "condition"),
        [
            *(([code, 800], WeatherCondition.CLEAR) for code in (800, 801)),
            *(([code, 800], WeatherCondition.PARTLY_CLOUDY) for code in (802, 803)),
            ([804, 800], WeatherCondition.CLOUDY),
            ([741, 800], WeatherCondition.FOG),
            *(([code, 800], None) for code in (701, 711, 721, 731, 751, 761, 762, 771, 781, 999, "800", None, True)),
            *(
                ([800, code], WeatherCondition.THUNDERSTORM)
                for code in (200, 201, 202, 210, 211, 212, 221, 230, 231, 232)
            ),
            *(([800, code], WeatherCondition.DRIZZLE) for code in (300, 301, 302, 310, 311, 312, 313, 314, 321)),
            *(([800, code], WeatherCondition.RAIN) for code in (500, 501, 502, 503, 504, 520, 521, 522, 531)),
            ([800, 511], WeatherCondition.FREEZING_RAIN),
            *(([800, code], WeatherCondition.SNOW) for code in (600, 601, 602, 611, 612, 613, 615, 616, 620, 621, 622)),
            ([500, 804], WeatherCondition.CLOUDY),
        ],
    )
    def test_each_code_maps_to_a_condition_or_to_nothing(self, codes, condition):
        records = ({"temp": 1.0, "weather": [{"id": code}]} for code in codes)
        responses.add(responses.GET, ANY_URL, json=_openweather(TEN, *records))

        assert _lookup(_weather("openweather")).hours[0].condition is condition

    @responses.activate
    @pytest.mark.parametrize(
        ("icon", "is_day"),
        [("01d", True), ("10n", False), ("04d", True), ("50n", False), ("01", None), ("d", None), (7, None)],
    )
    def test_the_icon_says_whether_it_is_day(self, icon, is_day):
        record = {"temp": 1.0, "weather": [{"id": 800, "icon": icon}]}
        responses.add(responses.GET, ANY_URL, json=_openweather(TEN, record))

        assert _lookup(_weather("openweather")).hours[0].is_day is is_day

    @responses.activate
    @pytest.mark.parametrize("weather", [None, [], 5, [5], {"id": 800}])
    def test_a_description_that_cannot_be_read_costs_only_itself(self, weather):
        responses.add(responses.GET, ANY_URL, json=_openweather(TEN, {"temp": 1.0, "weather": weather}))

        [hour] = _lookup(_weather("openweather")).hours

        assert (hour.temperature, hour.condition, hour.is_day) == (1.0, None, None)


#: Extremes that have been measured somewhere, and a value on either side of what weather can be.
EXTREMES = {
    "temperature": ([-89.2, 56.7], {"too low": -101.0, "too high": 71.0}),
    "apparent_temperature": ([-100.0, 81.0], {"too low": -131.0, "too high": 101.0}),
    "humidity": ([0.0, 100.0], {"too low": -1.0, "too high": 101.0}),
    "wind_speed": ([0.0, 103.0], {"too low": -0.1, "too high": 1000.0}),
    "wind_gust": ([0.0, 113.0], {"too low": -0.1, "too high": 1000.0}),
    "wind_direction": ([0.0, 360.0], {"too low": -1.0, "too high": 361.0}),
    "precipitation": ([0.0, 305.0], {"too low": -0.1, "too high": 501.0}),
}


@pytest.mark.parametrize("service", SERVICES)
@pytest.mark.parametrize("field", EXTREMES)
@responses.activate
def test_extreme_weather_is_still_weather(service, field):
    # Visual Crossing sends km/h.
    factor = 3.6 if service == "visual-crossing" and field in ("wind_speed", "wind_gust") else 1
    for value in EXTREMES[field][0]:
        responses.upsert(responses.GET, ANY_URL, json=_series(service, TEN, **{field: [value * factor] * 2}))

        [hour] = _lookup(_weather(service)).hours

        assert getattr(hour, field) == pytest.approx(value)


class TestTheAnswerIsUntrusted:
    @responses.activate
    @pytest.mark.parametrize("bad", ["too low", "too high", None, "12", True, [1.0], math.nan, math.inf, 10**400])
    @pytest.mark.parametrize("field", EXTREMES)
    @pytest.mark.parametrize("service", SERVICES)
    def test_an_unusable_value_is_left_out(self, service, field, bad):
        value = EXTREMES[field][1][bad] if bad in ("too low", "too high") else bad
        # Another value beside the bad one, or the hour would be left out altogether.
        other = "humidity" if field == "temperature" else "temperature"
        payload = _series(service, TEN, **{other: [20.0, 20.0], field: [value, value]})
        responses.add(responses.GET, ANY_URL, body=json.dumps(payload))

        [hour] = _lookup(_weather(service)).hours

        assert getattr(hour, field) is None

    @responses.activate
    def test_an_hour_with_no_weather_is_dropped_even_when_it_is_known_to_be_day(self):
        """Open-Meteo computes ``is_day`` for an hour it has no weather for."""
        responses.add(
            responses.GET,
            ANY_URL,
            json=_open_meteo(TEN, temperature_2m=[None, 3.0, None], is_day=[1, 1, 1], weather_code=[None] * 3),
        )

        outcome = _lookup(_weather(), TEN, TEN + 2 * HOUR)

        assert [hour.time for hour in outcome.hours] == [TEN + HOUR]

    @responses.activate
    def test_an_hour_with_only_a_condition_is_weather(self):
        responses.add(responses.GET, ANY_URL, json=_open_meteo(TEN, weather_code=[3, None]))

        assert _lookup(_weather()).hours == (HourlyWeather(time=TEN, condition=WeatherCondition.CLOUDY),)

    @responses.activate
    def test_an_answer_with_no_weather_at_all_is_final(self):
        responses.add(responses.GET, ANY_URL, json=_open_meteo(TEN, temperature_2m=[None, None]))

        assert _lookup(_weather()) == WeatherOutcome((), "open-meteo", None)

    @responses.activate
    def test_a_column_shorter_than_its_times_is_read_as_far_as_it_goes(self):
        payload = _open_meteo(TEN, temperature_2m=[1.0, 2.0], precipitation=[0.0])
        responses.add(responses.GET, ANY_URL, json=payload)

        [hour] = _lookup(_weather()).hours

        assert (hour.temperature, hour.precipitation) == (1.0, None)

    @responses.activate
    @pytest.mark.parametrize("service", SERVICES)
    @pytest.mark.parametrize(
        "body",
        [
            "<html>",
            "[]",
            "null",
            "{}",
            '{"hourly": null, "days": null, "data": null}',
            '{"hourly": {"time": 5}, "days": 5, "data": 5}',
        ],
    )
    def test_an_answer_that_cannot_be_read_is_a_final_nothing(self, service, body, caplog):
        responses.add(responses.GET, ANY_URL, body=body)

        with caplog.at_level("ERROR"):
            assert _lookup(_weather(service)) == WeatherOutcome()

        assert f"Weather via {service} failed" in caplog.text

    @responses.activate
    @pytest.mark.parametrize("bad", [None, 5, True, "12.5", {"a": 1}])
    def test_a_column_that_is_not_a_list_costs_only_its_own_field(self, bad):
        payload = _open_meteo(TEN, temperature_2m=[1.0, 2.0])
        payload["hourly"]["precipitation"] = bad
        responses.add(responses.GET, ANY_URL, json=payload)

        [hour] = _lookup(_weather()).hours

        assert (hour.temperature, hour.precipitation) == (1.0, None)

    @responses.activate
    @pytest.mark.parametrize("bad", [None, "2026", [1], {}, True, 1.5])
    def test_a_time_that_cannot_be_read_costs_only_its_own_hour(self, bad):
        payload = _open_meteo(TEN, temperature_2m=[1.0, 2.0, 3.0])
        payload["hourly"]["time"][2] = bad
        responses.add(responses.GET, ANY_URL, json=payload)

        assert [hour.temperature for hour in _lookup(_weather(), TEN, TEN + 3 * HOUR).hours] == [1.0, 2.0]

    @responses.activate
    @pytest.mark.parametrize("bad", [None, 5, {"temp": 3.0}, {"datetimeEpoch": [1], "dt": [1], "temp": 3.0}])
    @pytest.mark.parametrize("service", ["visual-crossing", "openweather"])
    def test_a_record_that_cannot_be_read_costs_only_itself(self, service, bad):
        payload = _series(service, TEN, temperature=[1.0])
        (payload["data"] if service == "openweather" else payload["days"][0]["hours"]).append(bad)
        responses.add(responses.GET, ANY_URL, json=payload)

        [hour] = _lookup(_weather(service)).hours

        assert hour.temperature == 1.0

    @responses.activate
    @pytest.mark.parametrize("day", [{}, {"hours": None}, {"hours": 5}, None, 5])
    def test_a_day_without_hours_costs_only_itself(self, day):
        """What Visual Crossing sends for a day it has only a daily summary of."""
        payload = _visual_crossing(TEN, {"temp": 1.0})
        payload["days"].append(day)
        responses.add(responses.GET, ANY_URL, json=payload)

        [hour] = _lookup(_weather("visual-crossing")).hours

        assert hour.temperature == 1.0


class TestTheDailyLimit:
    """A cost control: a request is counted just before it is sent, and never for a lookup that is deferred."""

    MIDNIGHT = datetime(2026, 1, 2, tzinfo=UTC)

    @pytest.fixture
    def clock(self):
        return FixedClock()

    @pytest.fixture
    def state(self, clock):
        return MemoryState(clock)

    @responses.activate
    def test_once_reached_nothing_is_sent_until_the_next_utc_midnight(self, clock, state):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        backend = _weather(clock=clock, state=state, daily_limit=2)

        assert [_lookup(backend).retry_at for _ in range(4)] == [None, None, self.MIDNIGHT, self.MIDNIGHT]
        assert len(responses.calls) == 2

    @responses.activate
    def test_it_starts_again_at_utc_midnight(self, clock, state):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        backend = _weather(clock=clock, state=state, daily_limit=1)
        _lookup(backend)

        clock.advance((self.MIDNIGHT - clock.now()).total_seconds() - 1)
        assert _lookup(backend).retry_at == self.MIDNIGHT
        clock.advance(1)

        assert _lookup(backend).retry_at is None

    @responses.activate
    def test_backends_on_one_state_share_it(self, clock, state):
        """What two processes on one Redis, or a backend and its rebuild after a reload, look like."""
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        first, second = (_weather(clock=clock, state=state, daily_limit=1) for _ in range(2))

        _lookup(first)

        assert _lookup(second).retry_at == self.MIDNIGHT

    @responses.activate
    def test_the_forecast_and_the_archive_share_it(self, clock, state):
        """They are two hosts of one service, which counts them together."""
        responses.add(responses.GET, ANY_URL, json={"hourly": {"time": []}})
        backend = _weather(clock=clock, state=state, daily_limit=1)

        _lookup(backend, TEN.replace(year=2015))

        assert _lookup(backend).retry_at == self.MIDNIGHT

    @responses.activate
    def test_services_do_not_share_it(self, clock, state):
        responses.add(responses.GET, ANY_URL, json={"hourly": {"time": []}, "days": [], "data": []})

        for service in SERVICES:
            assert _lookup(_weather(service, clock=clock, state=state, daily_limit=1)).retry_at is None

    @responses.activate
    def test_the_count_names_the_service_host_and_day_and_expires(self, clock, state):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        key = "jasil:weather:daily:open-meteo:api.open-meteo.com:2026-01-01"

        _lookup(_weather(clock=clock, state=state, daily_limit=5))

        assert state.get(key) == b"1"
        clock.advance(2 * 86_400)
        assert state.get(key) is None

    @responses.activate
    def test_a_lookup_deferred_by_the_rate_limit_is_not_counted(self, clock, state):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        backend = _weather(clock=clock, state=state, daily_limit=2, min_interval_seconds=60)
        _lookup(backend)

        assert _lookup(backend, reservation_key="job-1").retry_at == clock.now() + timedelta(seconds=60)

        clock.advance(60)
        assert _lookup(backend, reservation_key="job-1").retry_at is None

    @responses.activate
    def test_a_lookup_deferred_by_a_back_off_is_not_counted(self, clock, state):
        responses.add(responses.GET, ANY_URL, status=429, headers={"Retry-After": "120"})
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        backend = _weather(clock=clock, state=state, daily_limit=2)
        _lookup(backend)
        _lookup(backend)

        clock.advance(120)

        assert _lookup(backend).retry_at is None

    @responses.activate
    def test_a_lookup_past_the_limit_takes_no_turn_under_the_rate_limit(self, clock, state):
        """Else a backlog would book turns for requests that will not be sent."""
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        backend = _weather(clock=clock, state=state, daily_limit=1, min_interval_seconds=60)
        _lookup(backend)

        assert _lookup(backend, reservation_key="job-1").retry_at == self.MIDNIGHT

        clock.advance(60)
        assert state.reserve_slot(backend._gate_key, 60, max_wait_seconds=0).wait_seconds == 0

    @responses.activate
    def test_the_last_request_goes_to_one_of_two_lookups_that_both_saw_it_free(self, clock, state, monkeypatch):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        monkeypatch.setattr(state, "get", lambda key: None)
        backend = _weather(clock=clock, state=state, daily_limit=1)

        assert [_lookup(backend).retry_at for _ in range(2)] == [None, self.MIDNIGHT]
        assert len(responses.calls) == 1

    @responses.activate
    def test_zero_is_no_limit_and_counts_nothing(self, clock, state):
        responses.add(responses.GET, ANY_URL, json=_answer("open-meteo"))
        backend = _weather(clock=clock, state=state, daily_limit=0)

        assert all(_lookup(backend).retry_at is None for _ in range(3))
        assert list(state.iter_keys("jasil:weather:daily:")) == []

    @responses.activate
    @pytest.mark.parametrize("operation", ["get", "incr"])
    def test_nothing_is_sent_while_the_state_is_unavailable(self, clock, state, operation, monkeypatch, caplog):
        def refuse(*args, **kwargs):
            raise StateBackendUnavailableError("down")

        monkeypatch.setattr(state, operation, refuse)

        with caplog.at_level("WARNING"):
            outcome = _lookup(_weather(clock=clock, state=state, daily_limit=5))

        assert outcome == WeatherOutcome(retry_at=clock.now() + timedelta(seconds=upstream_http._RETRY_BACKOFF_SECONDS))
        assert len(responses.calls) == 0
        [record] = caplog.records
        assert record.levelname == "WARNING"

    @responses.activate
    def test_nothing_is_sent_when_the_count_cannot_be_read(self, clock, state, caplog):
        state.set("jasil:weather:daily:open-meteo:api.open-meteo.com:2026-01-01", b"many")

        with caplog.at_level("ERROR"):
            outcome = _lookup(_weather(clock=clock, state=state, daily_limit=5))

        assert outcome.retry_at == clock.now() + timedelta(seconds=upstream_http._RETRY_BACKOFF_SECONDS)
        assert len(responses.calls) == 0
        assert "daily" in caplog.text


@pytest.mark.parametrize("service", SERVICES)
class TestFailures:
    """The shared request code, seen through weather."""

    @responses.activate
    @pytest.mark.parametrize(
        ("status", "seconds"),
        [
            (400, None),
            (404, None),
            (302, None),
            (401, 3600),
            (402, 3600),
            (403, 3600),
            (408, 60),
            (500, 60),
            (429, 60),
            (503, 60),
        ],
    )
    def test_what_each_status_means(self, service, status, seconds):
        """A refused key says nothing about the weather, so it is asked again once someone may have fixed it."""
        clock = FixedClock()
        responses.add(responses.GET, ANY_URL, status=status, json={}, headers={"Location": "https://10.0.0.1/"})

        outcome = _lookup(_weather(service, clock=clock))

        assert outcome == WeatherOutcome(retry_at=None if seconds is None else clock.now() + timedelta(seconds=seconds))
        assert len(responses.calls) == 1  # a redirect is never followed

    @responses.activate
    def test_it_waits_for_its_turn_as_long_as_it_may(self, service):
        clock = FixedClock()
        responses.add(responses.GET, ANY_URL, json=_answer(service))
        backend = _weather(service, clock=clock, min_interval_seconds=10.0)
        before = clock.now()
        _lookup(backend)

        assert _lookup(backend, max_wait_seconds=9.0).retry_at == before + timedelta(seconds=10)
        assert clock.now() == before
        assert _lookup(backend, max_wait_seconds=10.0).hours
        assert clock.now() == before + timedelta(seconds=10)

    @responses.activate
    def test_a_refused_key_does_not_hold_back_other_lookups(self, service):
        """Open-Meteo refuses the archive, and only that, to a key without the plan for it."""
        responses.add(responses.GET, ANY_URL, status=403, json={})
        responses.add(responses.GET, ANY_URL, json=_answer(service))
        backend = _weather(service, api_key=KEY)
        _lookup(backend)

        assert _lookup(backend).hours

    @responses.activate
    @pytest.mark.parametrize("status", [429, 503])
    def test_a_throttled_answer_holds_back_every_backend(self, service, status):
        clock = FixedClock()
        state = MemoryState(clock)
        responses.add(responses.GET, ANY_URL, status=status, headers={"Retry-After": "120"})
        _lookup(_weather(service, clock=clock, state=state))

        outcome = _lookup(_weather(service, clock=clock, state=state))

        assert outcome.retry_at == clock.now() + timedelta(seconds=120)
        assert len(responses.calls) == 1
        host = urlsplit(responses.calls[0].request.url).netloc
        assert state.index_range(f"jasil:weather:back-off:{service}:{host}", limit=1)

    @responses.activate
    def test_a_body_over_the_cap_once_decompressed_is_refused(self, service, caplog):
        body = gzip.compress(b"[" + b" " * (upstream_http._MAX_RESPONSE_BYTES + 1) + b"]")
        assert len(body) < upstream_http._MAX_RESPONSE_BYTES
        responses.add(responses.GET, ANY_URL, body=body, headers={"Content-Encoding": "gzip"})

        with caplog.at_level("ERROR"):
            assert _lookup(_weather(service)) == WeatherOutcome()

        assert "ValueError" in caplog.text

    @responses.activate
    def test_a_transfer_past_the_deadline_is_asked_again(self, service, monkeypatch):
        clock = FixedClock()
        ticks = itertools.count(1000, 10)  # every read of the clock is ten seconds after the last
        monkeypatch.setattr("jasil.backends._upstream_http.time.monotonic", lambda: next(ticks))
        responses.add(responses.GET, ANY_URL, body=" " * (upstream_http._MAX_RESPONSE_BYTES // 2))

        outcome = _lookup(_weather(service, clock=clock))

        assert outcome.retry_at == clock.now() + timedelta(seconds=upstream_http._RETRY_BACKOFF_SECONDS)

    @responses.activate
    def test_an_answer_the_deadline_cut_off_before_its_body_is_asked_again(self, service, monkeypatch):
        clock = FixedClock()
        ticks = itertools.count(1000, upstream_http._DEADLINE_SECONDS + 1)
        monkeypatch.setattr("jasil.backends._upstream_http.time.monotonic", lambda: next(ticks))
        responses.add(responses.GET, ANY_URL, body=b"")

        outcome = _lookup(_weather(service, clock=clock))

        assert outcome.retry_at == clock.now() + timedelta(seconds=upstream_http._RETRY_BACKOFF_SECONDS)

    @responses.activate
    def test_a_netrc_login_is_not_sent(self, service, monkeypatch, tmp_path):
        """``requests`` sends one that names the host, or any host, unless the request says otherwise."""
        netrc = tmp_path / "netrc"
        netrc.write_text("default login me password hunter2\n")
        netrc.chmod(0o600)
        monkeypatch.setenv("NETRC", str(netrc))
        responses.add(responses.GET, ANY_URL, json=_answer(service))

        assert _lookup(_weather(service)).hours

        assert "Authorization" not in responses.calls[0].request.headers

    def test_a_missing_requests_install_is_final(self, service, monkeypatch):
        monkeypatch.setitem(__import__("sys").modules, "requests", None)

        assert _lookup(_weather(service)) == WeatherOutcome()

    @responses.activate
    @pytest.mark.parametrize("failure", [400, 401, 429, 500, OSError("refused"), "<html>", None])
    def test_neither_the_key_nor_the_place_reaches_the_log(self, service, failure, caplog):
        """The key and the coordinates are both in the URL, which ``requests`` puts in its messages."""
        if isinstance(failure, int):
            responses.add(responses.GET, ANY_URL, status=failure, json={"message": f"bad key {KEY}"})
        elif failure is None:
            responses.add(responses.GET, ANY_URL, json=_answer(service))
        else:
            responses.add(responses.GET, ANY_URL, body=failure)
        backend = _weather(service, api_key=KEY)

        with caplog.at_level("DEBUG"):
            _lookup(backend)

        assert KEY in responses.calls[0].request.url
        assert ("failed" in caplog.text) is (failure is not None)
        for secret in (KEY, "38.72", "9.13", "2025-12-31T10", str(int(TEN.timestamp()))):
            assert secret not in caplog.text

    @responses.activate
    def test_neither_the_backend_nor_what_it_asks_shows_what_it_holds(self, service, monkeypatch):
        """A tool that reports the locals of a frame would otherwise show the key and the place."""
        queries = []
        backend = _weather(service, api_key=KEY)
        url = backend._adapter.url
        spy = replace(backend._adapter, url=lambda query: (queries.append(query), url(query))[1])
        monkeypatch.setattr(backend, "_adapter", spy)
        responses.add(responses.GET, ANY_URL, json=_answer(service))

        _lookup(backend)

        [query] = queries
        assert (query.api_key, backend._api_key) == (KEY, KEY)
        for shown in (repr(query), repr(backend)):
            assert KEY not in shown and "38.72" not in shown


class TestAKeyRefusedWithA400:
    """Open-Meteo answers 400 to a key it does not know, where the others answer 401."""

    @responses.activate
    @pytest.mark.parametrize(
        ("service", "api_key", "seconds"),
        [
            ("open-meteo", KEY, 3600),
            ("open-meteo", None, None),
            ("visual-crossing", KEY, None),
            ("openweather", KEY, None),
        ],
    )
    def test_only_open_meteo_with_a_key_is_asked_again(self, service, api_key, seconds):
        clock = FixedClock()
        responses.add(responses.GET, ANY_URL, status=400, json={"error": True})

        outcome = _lookup(_weather(service, api_key=api_key, clock=clock))

        assert outcome == WeatherOutcome(retry_at=None if seconds is None else clock.now() + timedelta(seconds=seconds))


class TestBeforeTheRecordsBegin:
    """No service has them, today or ever, so none is asked: two refuse, and OpenWeather makes the weather up."""

    @responses.activate
    @pytest.mark.parametrize(
        ("service", "year"), [("open-meteo", 1940), ("visual-crossing", 1970), ("openweather", 1979)]
    )
    def test_an_earlier_span_is_a_final_nothing_and_costs_no_request(self, service, year):
        responses.add(responses.GET, ANY_URL, json={"hourly": {"time": []}, "days": [], "data": []})
        first = datetime(year, 1, 1, tzinfo=UTC)
        backend = _weather(service, api_key=KEY)

        assert _lookup(backend, first - timedelta(minutes=1), first + HOUR) == WeatherOutcome()
        assert len(responses.calls) == 0

        assert _lookup(backend, first).source == service


DAY = 24 * HOUR


@pytest.mark.parametrize(
    ("service", "reach"), [("open-meteo", 13 * DAY), ("visual-crossing", 13 * DAY), ("openweather", 46 * HOUR)]
)
class TestPastTheForecast:
    """The forecast reaches a later hour in time, so the lookup is deferred until it does, not answered for good."""

    @responses.activate
    def test_the_last_hour_within_it_is_asked(self, service, reach):
        responses.add(responses.GET, ANY_URL, json=_answer(service))
        clock = FixedClock()

        # The record after the hour is needed too, and that one is the last within reach.
        assert _lookup(_weather(service, clock=clock), clock.now() + reach - HOUR).source == service

    @responses.activate
    @pytest.mark.parametrize("hours", [1, 5, 240])
    def test_a_later_one_is_asked_once_within_it(self, service, reach, hours):
        responses.add(responses.GET, ANY_URL, json=_answer(service))
        clock = FixedClock()
        backend = _weather(service, clock=clock)
        end = clock.now() + reach + hours * HOUR - timedelta(minutes=50)
        start = end - 6 * HOUR

        outcome = _lookup(backend, start, end)

        assert outcome == WeatherOutcome(retry_at=clock.now() + hours * HOUR)
        assert len(responses.calls) == 0
        clock.advance((outcome.retry_at - clock.now()).total_seconds())
        assert _lookup(backend, start, end).source == service

    @responses.activate
    def test_the_last_hour_there_is(self, service, reach):
        """The record after it is in the year 10000, which no ``datetime`` holds."""
        last = datetime(9999, 12, 31, 23, tzinfo=UTC)

        assert _lookup(_weather(service), last, last).retry_at == last - reach + HOUR


class TestEndpoints:
    def test_the_fixed_hosts_need_no_dns(self, monkeypatch):
        def refuse(*args, **kwargs):
            raise AssertionError("looked a name up")

        monkeypatch.setattr(network.socket, "getaddrinfo", refuse)

        for service in SERVICES:
            endpoints, reason = resolve_endpoints(service, "", use_https=True, has_key=True)
            assert endpoints is not None and reason is None

    @pytest.mark.parametrize("use_https", [True, False])
    def test_a_private_host_is_refused_unless_allowed(self, resolves_to, use_https, caplog):
        resolves_to("10.0.0.5")

        endpoints, reason = resolve_endpoints("open-meteo", "meteo.lan", use_https=use_https, has_key=False)

        assert endpoints is None and reason
        assert "weather is disabled" in caplog.text
        assert resolve_endpoints(
            "open-meteo", "meteo.lan", use_https=use_https, has_key=False, allowed_hosts=("10.0.0.0/8",)
        )[0]

    def test_a_public_host_is_refused_in_cleartext(self, resolves_to):
        resolves_to("93.184.216.34")

        assert resolve_endpoints("open-meteo", "meteo.test", use_https=False, has_key=False)[0] is None

    @pytest.mark.parametrize("has_key", [True, False])
    def test_the_https_port_still_names_the_hosted_service(self, has_key):
        assert resolve_endpoints(
            "open-meteo", "API.open-meteo.com:443", use_https=True, has_key=has_key
        ) == resolve_endpoints("open-meteo", "", use_https=True, has_key=has_key)
        assert resolve_endpoints(
            "visual-crossing", "weather.visualcrossing.com:443", use_https=True, has_key=has_key
        ) == resolve_endpoints("visual-crossing", "", use_https=True, has_key=has_key)

    def test_openweather_is_of_no_use_without_a_key(self, caplog):
        endpoints, reason = resolve_endpoints("openweather", "", use_https=True, has_key=False)

        assert endpoints is None and reason
        assert "weather.api_key" in caplog.text and "weather is disabled" in caplog.text

    @pytest.mark.parametrize("host", ["customer-api.open-meteo.com", "Customer-API.open-meteo.com:443"])
    def test_the_customer_host_is_of_no_use_without_a_key(self, host, caplog):
        """The free service in its place is for non-commercial use, which naming this host says it is not."""
        endpoints, reason = resolve_endpoints("open-meteo", host, use_https=True, has_key=False)

        assert endpoints is None and reason
        assert "weather.api_key" in caplog.text and "weather is disabled" in caplog.text

    @pytest.mark.parametrize("host", ["archive-api.open-meteo.com", "api.open-meteo.com:8443", "open-meteo.com"])
    def test_another_host_of_the_hosted_service_is_refused(self, resolves_to, host, caplog):
        """It would be taken for a server of the operator's own, and asked for paths it does not have."""
        resolves_to("93.184.216.34")

        endpoints, reason = resolve_endpoints("open-meteo", host, use_https=True, has_key=False)

        assert endpoints is None and reason
        assert "weather is disabled" in caplog.text

    def test_a_path_comes_before_the_api_path(self, resolves_to):
        resolves_to("93.184.216.34")

        endpoints, _ = resolve_endpoints(
            "open-meteo", "meteo.test", use_https=True, has_key=False, path_prefix="/weather"
        )

        assert endpoints.recent == "https://meteo.test/weather/v1/forecast"
        assert endpoints.archive == "https://meteo.test/weather/v1/archive"
