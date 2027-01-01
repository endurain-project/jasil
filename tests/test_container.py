"""The composition root: every capability URI resolves to the right backend.

A wrong resolution here is a whole-deployment failure — the substrate silently
running on process-local memory across replicas, or failing to start. Redis is
faked at the client boundary so no server is needed.
"""

import dataclasses
import logging
import math
import socket
import sys

import fakeredis
import pytest
from sqlalchemy import create_mock_engine

import jasil._core.redis_clients as redis_clients
import jasil.container as container
import jasil.orm as jasil_orm
import jasil.settings as settings
from jasil.backends.clock_system import SystemClock
from jasil.backends.events_inprocess import InProcessEventBus
from jasil.backends.events_none import NullEventBus
from jasil.backends.events_redis import RedisStreamEventBus
from jasil.backends.geocoding_http import HttpGeocoding, NullGeocoding
from jasil.backends.isolation_inline import InlineIsolation
from jasil.backends.isolation_process import ProcessIsolation
from jasil.backends.lock_mysql import MySQLNamedLock
from jasil.backends.lock_noop import NoopLock
from jasil.backends.lock_pg import PgAdvisoryLock
from jasil.backends.mail_memory import MemoryMail, NullMail
from jasil.backends.mail_smtp import SmtpMail
from jasil.backends.realtime_inprocess import InProcessRealtime
from jasil.backends.realtime_none import NullRealtime
from jasil.backends.realtime_redis import RedisRealtime
from jasil.backends.state_memory import MemoryState
from jasil.backends.state_redis import RedisState
from jasil.backends.storage_local import LocalStorage
from jasil.backends.storage_none import NullStorage
from jasil.backends.storage_s3 import S3Storage
from jasil.backends.weather_http import HttpWeather, NullWeather
from jasil.profile import DeploymentProfile, JobWorkerMode
from jasil.providers import MAIL_SEND_DEADLINE_SECONDS

#: Taken before the autouse fixture replaces it, for the tests of client ownership.
REAL_GET_SHARED_CLIENT = redis_clients.get_shared_client


@pytest.fixture(autouse=True)
def fake_redis(monkeypatch):
    """Serve every shared-client request from fakeredis."""
    monkeypatch.setattr(
        redis_clients,
        "get_shared_client",
        lambda uri, *, purpose, decode_responses=True: fakeredis.FakeStrictRedis(decode_responses=decode_responses),
    )
    redis_clients.reset_shared_clients()
    yield
    redis_clients.reset_shared_clients()


#: Every cross-process capability on shared backends, so a test isolates one more.
SHARED_WIRING = {
    "state_uri": "redis://cache:6379/0",
    "events_uri": "redis://cache:6379/1",
    "lock_uri": "postgres-advisory://",
}


@pytest.fixture
def postgres_database(monkeypatch):
    """The host's engine is on PostgreSQL, which ``postgres-advisory://`` needs. Nothing connects."""
    engine = create_mock_engine("postgresql://", executor=None)
    monkeypatch.setattr(jasil_orm, "get_engine", lambda: engine)
    return engine


def _settings(**kwargs) -> settings.JasilSettings:
    return settings.JasilSettings(**kwargs)


def _geocoding(jasil_settings: settings.JasilSettings, state=None):
    return container._build_geocoding(jasil_settings, state or MemoryState(SystemClock()), SystemClock())


class TestStateResolution:
    def test_memory_uri_selects_the_in_process_backend(self):
        assert isinstance(container._build_state(_settings(state_uri="memory://"), SystemClock()), MemoryState)

    @pytest.mark.parametrize("uri", ["redis://c:6379/0", "rediss://c:6379/0", "unix:///run/redis.sock"])
    def test_every_redis_scheme_selects_the_redis_backend(self, uri):
        assert isinstance(container._build_state(_settings(state_uri=uri), SystemClock()), RedisState)

    def test_an_unknown_scheme_is_refused(self):
        """Failing to start beats silently running on the wrong backend."""
        with pytest.raises(ValueError, match="Unsupported state_uri scheme"):
            container._build_state(_settings(state_uri="mysql://db"), SystemClock())

    def test_none_is_not_accepted_because_state_is_not_optional(self):
        with pytest.raises(ValueError, match="Unsupported state_uri scheme"):
            container._build_state(_settings(state_uri="none://"), SystemClock())


class TestStorageResolution:
    def test_local_uri_selects_the_filesystem_backend(self):
        assert isinstance(container._build_storage(_settings(storage_uri="local://"), SystemClock()), LocalStorage)

    def test_the_data_dir_roots_the_local_backend(self, tmp_path):
        storage = container._build_storage(_settings(storage_uri="local://", data_dir=str(tmp_path)), SystemClock())

        assert str(tmp_path) in str(storage._base)

    def test_a_path_in_the_uri_overrides_the_data_dir(self, tmp_path):
        storage = container._build_storage(
            _settings(storage_uri=f"local://{tmp_path}", data_dir="/unused"), SystemClock()
        )

        assert "/unused" not in str(storage._base)

    def test_an_unknown_scheme_is_refused(self):
        with pytest.raises(ValueError, match="Unsupported storage_uri scheme"):
            container._build_storage(_settings(storage_uri="ftp://files"), SystemClock())

    @pytest.mark.parametrize("uri", ["local", "none"])
    def test_a_uri_without_a_scheme_separator_is_refused(self, uri):
        """The consistency check reads no scheme from it, so it must not build a backend the check never judged."""
        with pytest.raises(ValueError, match=r"storage_uri is not a scheme://\.\.\. URI"):
            container._build_storage(_settings(storage_uri=uri), SystemClock())

    def test_none_uri_disables_storage(self):
        assert isinstance(container._build_storage(_settings(storage_uri="none://"), SystemClock()), NullStorage)

    def test_s3_ignores_local_plain_area_settings(self):
        storage = container._build_storage(
            _settings(
                storage_uri="s3://bucket",
                storage=settings.StorageSettings(local_plain_areas=frozenset({"activity_files"})),
            ),
            SystemClock(),
        )

        assert isinstance(storage, S3Storage)


class TestLocalStorageSettings:
    def test_the_defaults_serve_from_the_root_with_no_plain_area(self, tmp_path):
        storage = container._build_storage(_settings(data_dir=str(tmp_path)), SystemClock())

        assert storage._url_prefix == ""
        assert storage._plain_areas == frozenset()

    def test_the_configured_prefix_and_plain_areas_reach_the_backend(self, tmp_path):
        storage = container._build_storage(
            _settings(
                data_dir=str(tmp_path),
                storage=settings.StorageSettings(
                    local_url_prefix="/media/",
                    local_plain_areas=frozenset({"activity_files"}),
                ),
            ),
            SystemClock(),
        )

        assert storage._url_prefix == "/media"
        assert storage._plain_areas == frozenset({"activity_files"})
        assert storage.url("avatars", "1.webp").startswith("/media/")


class TestEventsResolution:
    def test_memory_uri_selects_the_in_process_bus(self):
        assert isinstance(container._build_events(_settings(events_uri="memory://"), None), InProcessEventBus)

    def test_redis_uri_selects_the_stream_bus(self):
        bus = container._build_events(_settings(events_uri="redis://c:6379/1"), None)

        assert isinstance(bus, RedisStreamEventBus)

    def test_an_unknown_scheme_is_refused(self):
        with pytest.raises(ValueError, match="Unsupported events_uri scheme"):
            container._build_events(_settings(events_uri="kafka://broker"), None)

    def test_none_uri_disables_the_bus_without_needing_a_stream_or_group(self):
        bus = container._build_events(_settings(events_uri="none://", events_stream="", events_group=""), None)

        assert isinstance(bus, NullEventBus)

    def test_the_default_stream_and_group_reach_the_stream_bus(self):
        bus = container._build_events(_settings(events_uri="redis://c:6379/1"), None)

        assert (bus._stream, bus._group) == ("jasil:events", "jasil")

    def test_the_configured_stream_and_group_reach_the_stream_bus(self):
        """Two deployments on one Redis database must be able to keep their events apart."""
        bus = container._build_events(
            _settings(events_uri="redis://c:6379/1", events_stream="tenant-a:events", events_group="tenant-a"), None
        )

        assert (bus._stream, bus._group) == ("tenant-a:events", "tenant-a")

    @pytest.mark.parametrize("override", [{"events_stream": ""}, {"events_group": ""}])
    def test_an_empty_stream_or_group_is_refused(self, override):
        with pytest.raises(ValueError, match="events_stream and events_group must not be empty"):
            container._build_events(_settings(events_uri="redis://c:6379/1", **override), None)


class TestLockResolution:
    def test_noop_uri_selects_the_no_op_lock(self):
        assert isinstance(container._build_lock(_settings(lock_uri="noop://")), NoopLock)

    def test_postgres_advisory_uri_uses_the_hosts_engine(self, postgres_database):
        lock = container._build_lock(_settings(lock_uri="postgres-advisory://"))

        assert isinstance(lock, PgAdvisoryLock)
        assert lock._engine is postgres_database

    @pytest.mark.parametrize("url", ["mysql://", "mariadb://"])
    def test_mysql_named_uri_uses_the_hosts_engine(self, url, monkeypatch):
        engine = create_mock_engine(url, executor=None)
        monkeypatch.setattr(jasil_orm, "get_engine", lambda: engine)

        lock = container._build_lock(_settings(lock_uri="mysql-named://"))

        assert isinstance(lock, MySQLNamedLock)
        assert lock._engine is engine

    def test_an_unknown_scheme_is_refused(self):
        with pytest.raises(ValueError, match="Unsupported lock_uri scheme"):
            container._build_lock(_settings(lock_uri="zookeeper://"))

    @pytest.mark.parametrize("uri", ["noop", "postgres-advisory", "mysql-named"])
    def test_a_uri_without_a_scheme_separator_is_refused(self, uri, postgres_database):
        """The consistency check reads no scheme from it, so it must not build a backend the check never judged."""
        with pytest.raises(ValueError, match=r"lock_uri is not a scheme://\.\.\. URI"):
            container._build_lock(_settings(lock_uri=uri))

    @pytest.mark.parametrize("scheme", ["noop", "postgres-advisory", "mysql-named"])
    def test_a_uri_with_more_than_its_scheme_is_refused_without_quoting_it(self, scheme, postgres_database):
        """The lock always uses the host's engine, so an address here would be silently ignored."""
        with pytest.raises(ValueError, match="lock_uri takes no host or path") as failure:
            container._build_lock(_settings(lock_uri=f"{scheme}://user:hunter2@db/locks"))

        assert "hunter2" not in str(failure.value)

    def test_none_is_not_accepted_because_the_lock_is_not_optional(self):
        with pytest.raises(ValueError, match="Unsupported lock_uri scheme"):
            container._build_lock(_settings(lock_uri="none://"))


class TestGeocodingResolution:
    """Geocoding never fails startup — a misconfiguration disables the capability.

    That makes silent misconfiguration the risk, so every branch is covered.
    """

    def test_it_is_disabled_by_default(self):
        assert isinstance(_geocoding(_settings()), NullGeocoding)

    def test_leaving_it_unconfigured_is_quiet(self, caplog):
        """An optional capability nobody asked for must not warn at every startup."""
        with caplog.at_level("WARNING"):
            _geocoding(_settings())

        assert caplog.text == ""

    def test_an_unsupported_scheme_disables_it(self, caplog):
        """A non-empty typo *is* worth warning about \u2014 someone meant to enable it."""
        with caplog.at_level("WARNING"):
            provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri="mapquest://x")))

        assert isinstance(provider, NullGeocoding)
        assert "not supported" in caplog.text

    @pytest.mark.parametrize(
        "uri",
        [
            "nominatim.test",
            "nominatim://",
            "nominatim://user:pw@nominatim.test",
            "nominatim://nominatim.test/a/../b",
            "nominatim://nominatim.test/./b",
            "nominatim://nominatim.test/%2e%2e/b",
            "nominatim://nominatim.test//b",
            "nominatim://nominatim.test/a b",
            "nominatim://nominatim.test/v1#x",
            "nominatim://nominatim.test?x=1",
            "nominatim://nominatim.test:notaport",
            "geocode://",
        ],
    )
    def test_a_malformed_uri_disables_it(self, monkeypatch, uri):
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri=uri)))

        assert isinstance(provider, NullGeocoding)

    @pytest.mark.parametrize(
        ("uri", "path_prefix"),
        [
            ("photon://h.test", ""),
            ("photon://h.test/", ""),
            ("photon://h.test/v1/photon", "/v1/photon"),
            ("photon://h.test/v1/photon/", "/v1/photon"),
        ],
    )
    def test_the_path_becomes_the_endpoint_prefix(self, monkeypatch, uri, path_prefix):
        seen = {}

        def fake(host, *, use_https, path_prefix="", allowed_hosts=()):
            seen["host"], seen["prefix"] = host, path_prefix
            return "https://x/reverse", None

        monkeypatch.setattr(container, "resolve_reverse_endpoint", fake)

        assert isinstance(_geocoding(_settings(geocoding=settings.GeocodingSettings(uri=uri))), HttpGeocoding)
        assert seen == {"host": "h.test", "prefix": path_prefix}

    def test_the_startup_line_names_the_host_without_the_path(self, monkeypatch, caplog):
        """Some services carry an access token in the path."""
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        with caplog.at_level("DEBUG"):
            _geocoding(_settings(geocoding=settings.GeocodingSettings(uri="photon://h.test/S3CRETPATH")))

        assert "h.test" in caplog.text
        assert "S3CRETPATH" not in caplog.text

    def test_a_host_failing_ssrf_validation_disables_it(self, monkeypatch):
        """A private or malformed host must not be dialed, and must not stop startup."""
        provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri="nominatim://127.0.0.1")))

        assert isinstance(provider, NullGeocoding)

    def test_a_valid_host_is_enabled(self, monkeypatch):
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: (f"https://{host}/reverse", None))

        provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri="nominatim://nominatim.test:8080")))

        assert isinstance(provider, HttpGeocoding)
        assert provider._service == "nominatim"
        assert provider._base_url == "https://nominatim.test:8080/reverse"

    @pytest.mark.parametrize(
        ("uri", "service", "use_https"),
        [
            ("nominatim://h.test", "nominatim", True),
            ("nominatim+http://h.test", "nominatim", False),
            ("photon://h.test", "photon", True),
            ("photon+http://h.test", "photon", False),
            ("pelias://h.test", "pelias", True),
            ("pelias+http://h.test", "pelias", False),
        ],
    )
    def test_the_scheme_selects_the_service_and_transport(self, monkeypatch, uri, service, use_https):
        seen = {}

        def fake(host, *, use_https, path_prefix="", allowed_hosts=()):
            seen["host"], seen["https"] = host, use_https
            return "https://x/reverse", None

        monkeypatch.setattr(container, "resolve_reverse_endpoint", fake)

        provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri=uri)))

        assert provider._service == service
        assert seen == {"host": "h.test", "https": use_https}

    def test_the_configured_user_agent_is_used(self, monkeypatch):
        """Nominatim's usage policy requires an identifying value, and the
        library must not hard-code a host application's name."""
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        provider = _geocoding(
            _settings(geocoding=settings.GeocodingSettings(uri="photon://photon.test", user_agent="MyApp/1.0"))
        )

        assert provider._user_agent == "MyApp/1.0"

    def test_the_rate_limit_becomes_a_minimum_interval(self, monkeypatch):
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri="photon://p.test", rate_limit=2.0)))

        assert provider._min_interval == 0.5

    def test_a_rate_limit_slower_than_one_request_a_day_disables_it(self, monkeypatch, caplog):
        """The rate gate takes an interval of at most a day."""
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        with caplog.at_level("WARNING"):
            provider = _geocoding(
                _settings(geocoding=settings.GeocodingSettings(uri="photon://p.test", rate_limit=1e-6))
            )

        assert isinstance(provider, NullGeocoding)
        assert "rate_limit" in caplog.text

    def test_the_backend_keeps_its_gate_in_the_platform_state(self, monkeypatch, tmp_path):
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        platform = container.build_platform(
            _settings(data_dir=str(tmp_path), geocoding=settings.GeocodingSettings(uri="photon://p.test"))
        )

        assert platform.geocoding._state is platform.state
        assert platform.geocoding._clock is platform.clock

    def test_a_zero_rate_limit_disables_throttling(self, monkeypatch):
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

        provider = _geocoding(_settings(geocoding=settings.GeocodingSettings(uri="photon://p.test", rate_limit=0)))

        assert provider._min_interval == 0


class TestGeocodingCredential:
    """A credential that cannot be sent safely disables geocoding, and its value never reaches the log."""

    SECRET = "S3CRETKEY"

    @pytest.fixture(autouse=True)
    def accepted_host(self, monkeypatch):
        monkeypatch.setattr(container, "resolve_reverse_endpoint", lambda host, **kw: ("https://x/reverse", None))

    def _build(self, uri="photon://h.test", **changes):
        credential = settings.GeocodingCredential(
            **{"placement": "header", "name": "X-Api-Key", "value": self.SECRET, **changes}
        )
        return _geocoding(_settings(geocoding=settings.GeocodingSettings(uri=uri, credential=credential)))

    @pytest.mark.parametrize("uri", ["photon://h.test", "nominatim://h.test/v1", "pelias://h.test/v1"])
    @pytest.mark.parametrize(("placement", "name"), [("header", "Authorization"), ("query", "api_key")])
    def test_either_placement_works_with_either_format(self, uri, placement, name, caplog):
        with caplog.at_level("DEBUG"):
            provider = self._build(uri, placement=placement, name=name)

        assert isinstance(provider, HttpGeocoding)
        assert provider._credential == settings.GeocodingCredential(placement, name, self.SECRET)
        assert self.SECRET not in caplog.text

    @pytest.mark.parametrize(
        "changes",
        [
            {"placement": "cookie"},
            {"name": ""},
            {"name": "X Api Key"},
            {"name": "X-Api-Key:"},
            {"name": "X-Api-Key\r\nHost"},
            {"name": "host"},
            {"name": "User-Agent"},
            {"name": "Content-Length", "value": "12"},
            {"name": "transfer-encoding"},
            {"name": "Connection"},
            {"placement": "query", "name": "lat"},
            {"placement": "query", "name": "lon"},
            {"placement": "query", "name": "format"},
            {"placement": "query", "name": "point.lat"},
            {"placement": "query", "name": "point.lon"},
            {"placement": "query", "name": "size"},
            {"value": ""},
            {"value": None},
            {"value": SECRET + "\n"},
            {"value": SECRET + "\r\nX-Other: 1"},
            {"value": " " + SECRET},
            {"value": SECRET + "\u20ac"},
            {"placement": "query", "name": "api_key", "value": SECRET + "\n"},
        ],
    )
    def test_an_unusable_credential_disables_it(self, changes, caplog):
        with caplog.at_level("DEBUG"):
            provider = self._build(**changes)

        assert isinstance(provider, NullGeocoding)
        assert "geocoding.credential" in caplog.text
        assert self.SECRET not in caplog.text

    @pytest.mark.parametrize("placement", ["header", "query"])
    def test_a_credential_is_never_sent_in_cleartext(self, placement, caplog):
        with caplog.at_level("DEBUG"):
            provider = self._build("photon+http://h.test", placement=placement)

        assert isinstance(provider, NullGeocoding)
        assert "cleartext" in caplog.text
        assert self.SECRET not in caplog.text

    def test_the_settings_repr_hides_the_value(self):
        credential = settings.GeocodingCredential(placement="header", name="X-Api-Key", value=self.SECRET)

        assert self.SECRET not in repr(_settings(geocoding=settings.GeocodingSettings(credential=credential)))


def _weather(uri=None, *, allowed_hosts=(), **changes):
    jasil_settings = _settings(
        weather=settings.WeatherSettings(uri=uri, **changes),
        network=settings.NetworkSettings(ssrf_allowed_hosts=allowed_hosts),
    )
    return container._build_weather(jasil_settings, MemoryState(SystemClock()), SystemClock())


class TestWeatherResolution:
    """As for geocoding, a misconfiguration disables weather and says why; it never fails startup."""

    SECRET = "S3CRETKEY"

    def test_it_is_disabled_by_default_and_quietly(self, caplog):
        with caplog.at_level("WARNING"):
            assert isinstance(_weather(), NullWeather)

        assert caplog.text == ""

    @pytest.mark.parametrize(
        ("uri", "service", "recent"),
        [
            ("open-meteo://", "open-meteo", "https://api.open-meteo.com/v1/forecast"),
            ("open-meteo://93.184.216.34:8443/w/", "open-meteo", "https://93.184.216.34:8443/w/v1/forecast"),
            ("open-meteo+http://10.0.0.5:8080", "open-meteo", "http://10.0.0.5:8080/v1/forecast"),
            (
                "visual-crossing://",
                "visual-crossing",
                "https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline",
            ),
            (
                "visual-crossing://weather.visualcrossing.com",
                "visual-crossing",
                "https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline",
            ),
        ],
    )
    def test_the_uri_selects_the_service_and_where_it_answers(self, uri, service, recent):
        provider = _weather(uri, allowed_hosts=("10.0.0.0/8",))

        assert isinstance(provider, HttpWeather)
        assert (provider._service, provider._endpoints.recent) == (service, recent)

    @pytest.mark.parametrize(
        "uri",
        [
            "open-meteo",
            "open-meteo:",
            "accuweather://",
            "open-meteo+http://",
            "open-meteo:///v1",
            "open-meteo+http://api.open-meteo.com",
            "open-meteo://user:S3CRETKEY@93.184.216.34",
            "open-meteo://93.184.216.34?apikey=S3CRETKEY",
            "open-meteo://93.184.216.34/a/../b",
            "open-meteo://93.184.216.34:notaport",
            "open-meteo://127.0.0.1",
            "open-meteo+http://93.184.216.34",
            "visual-crossing://93.184.216.34",
            "visual-crossing:///x",
            "visual-crossing+http://",
            "openweather://",
            "openweather+http://",
        ],
    )
    def test_a_uri_that_cannot_be_used_disables_it_and_says_so(self, uri, caplog):
        with caplog.at_level("WARNING"):
            assert isinstance(_weather(uri), NullWeather)

        assert "weather is disabled" in caplog.text
        assert self.SECRET not in caplog.text

    @pytest.mark.parametrize("api_key", ["", SECRET + "\n", " " + SECRET, SECRET + "\u20ac"])
    def test_a_key_that_cannot_be_sent_disables_it(self, api_key, caplog):
        with caplog.at_level("DEBUG"):
            assert isinstance(_weather("open-meteo://", api_key=api_key), NullWeather)

        assert "weather.api_key" in caplog.text
        assert self.SECRET not in caplog.text

    def test_a_key_is_never_sent_in_cleartext(self, caplog):
        with caplog.at_level("DEBUG"):
            provider = _weather("open-meteo+http://10.0.0.5", api_key=self.SECRET, allowed_hosts=("10.0.0.0/8",))

        assert isinstance(provider, NullWeather)
        assert "cleartext" in caplog.text
        assert self.SECRET not in caplog.text

    @pytest.mark.parametrize(
        ("changes", "named"), [({"rate_limit": 1e-6}, "rate_limit"), ({"daily_limit": -1}, "daily")]
    )
    def test_a_limit_out_of_range_disables_it(self, changes, named, caplog):
        with caplog.at_level("WARNING"):
            assert isinstance(_weather("open-meteo://", **changes), NullWeather)

        assert named in caplog.text

    def test_the_settings_reach_the_backend(self):
        provider = _weather("open-meteo://", api_key=self.SECRET, rate_limit=2.0, daily_limit=7, user_agent="MyApp/1.0")

        assert provider._api_key == self.SECRET
        assert (provider._min_interval, provider._daily_limit, provider._user_agent) == (0.5, 7, "MyApp/1.0")

    def test_the_defaults_hold_back_the_requests_and_name_the_library(self):
        provider = _weather("open-meteo://")

        assert (provider._min_interval, provider._daily_limit, provider._user_agent) == (1.0, 1000, "jasil (Weather)")

    @pytest.mark.parametrize("rate_limit", [0, -1.0])
    def test_either_limit_can_be_turned_off(self, rate_limit):
        provider = _weather("open-meteo://", rate_limit=rate_limit, daily_limit=0)

        assert (provider._min_interval, provider._daily_limit) == (0.0, 0)

    def test_openweather_takes_a_key_and_no_other_host(self):
        provider = _weather("openweather://", api_key=self.SECRET)

        assert isinstance(provider, HttpWeather)
        assert provider._endpoints.recent == "https://api.openweathermap.org/data/4.0/onecall/timeline/1h"
        assert isinstance(_weather("openweather://93.184.216.34", api_key=self.SECRET), NullWeather)

    def test_a_key_selects_the_hosts_for_customers(self):
        endpoints = _weather("open-meteo://", api_key=self.SECRET)._endpoints

        assert endpoints.recent == "https://customer-api.open-meteo.com/v1/forecast"
        assert endpoints.archive == "https://customer-archive-api.open-meteo.com/v1/archive"

    def test_a_host_that_does_not_resolve_disables_it(self, monkeypatch, caplog):
        def refuse(*args, **kwargs):
            raise socket.gaierror("no such host")

        monkeypatch.setattr("jasil._core.network.socket.getaddrinfo", refuse)

        with caplog.at_level("WARNING"):
            assert isinstance(_weather("open-meteo://meteo.test"), NullWeather)

        assert "weather is disabled" in caplog.text

    def test_the_startup_line_names_the_host_without_the_path_or_key(self, caplog):
        with caplog.at_level("DEBUG"):
            _weather("open-meteo://93.184.216.34/S3CRETPATH", api_key=self.SECRET)

        assert "Weather enabled via open-meteo (93.184.216.34)" in caplog.text
        assert "S3CRETPATH" not in caplog.text
        assert self.SECRET not in caplog.text

    def test_the_settings_repr_hides_the_uri_and_the_key(self):
        rendered = repr(_settings(weather=settings.WeatherSettings(uri="open-meteo://S3CRETPW", api_key=self.SECRET)))

        assert self.SECRET not in rendered
        assert "S3CRETPW" not in rendered

    def test_the_platform_carries_it_on_its_own_state_and_clock(self, tmp_path):
        platform = container.build_platform(
            _settings(data_dir=str(tmp_path), weather=settings.WeatherSettings(uri="visual-crossing://"))
        )

        assert isinstance(platform.weather, HttpWeather)
        assert platform.weather._state is platform.state
        assert platform.weather._clock is platform.clock


SECRET_VALUE = "S3CRETVALUE"
CREDENTIAL = settings.GeocodingCredential(placement="header", name="X-Api-Key", value=SECRET_VALUE)
#: Each capability with its settings, a URI that needs no DNS and what it falls back to.
OPTIONAL_SERVICES = {
    "geocoding": (settings.GeocodingSettings, "photon://93.184.216.34", NullGeocoding),
    "weather": (settings.WeatherSettings, "open-meteo://", NullWeather),
}


class TestOptionalServicesNeverFailTheBuild:
    """Geocoding and weather are enrichment: a setting neither can use disables it and is named in the log."""

    def _build(self, capability, tmp_path, **changes):
        section, uri, _ = OPTIONAL_SERVICES[capability]
        platform = container.build_platform(
            _settings(data_dir=str(tmp_path), **{capability: section(**{"uri": uri, **changes})})
        )
        return getattr(platform, capability)

    @pytest.mark.parametrize(
        ("capability", "changes"),
        [
            *(
                (capability, changes)
                for capability in OPTIONAL_SERVICES
                for changes in (
                    {"uri": 123},
                    {"uri": SECRET_VALUE.encode()},
                    {"rate_limit": None},
                    {"rate_limit": SECRET_VALUE},
                    {"rate_limit": math.nan},
                    {"rate_limit": 10**400},
                    {"user_agent": None},
                    {"user_agent": 5},
                    {"user_agent": f"{SECRET_VALUE} \u2013 1.0"},
                    {"user_agent": f"{SECRET_VALUE}\n1.0"},
                    {"user_agent": f"{SECRET_VALUE}\r1.0"},
                    {"user_agent": f"{SECRET_VALUE}\r\n 1.0"},
                    {"user_agent": f" {SECRET_VALUE}"},
                )
            ),
            ("weather", {"api_key": 123}),
            ("weather", {"api_key": SECRET_VALUE.encode()}),
            ("weather", {"daily_limit": None}),
            ("weather", {"daily_limit": SECRET_VALUE}),
            ("weather", {"daily_limit": math.nan}),
            ("geocoding", {"credential": SECRET_VALUE}),
            ("geocoding", {"credential": dataclasses.replace(CREDENTIAL, placement=["header"])}),
            ("geocoding", {"credential": dataclasses.replace(CREDENTIAL, name=5)}),
            ("geocoding", {"credential": dataclasses.replace(CREDENTIAL, value=SECRET_VALUE.encode())}),
        ],
    )
    def test_a_setting_that_cannot_be_used_disables_it(self, capability, changes, tmp_path, caplog):
        with caplog.at_level("DEBUG"):
            provider = self._build(capability, tmp_path, **changes)

        assert isinstance(provider, OPTIONAL_SERVICES[capability][2])
        [name] = changes
        assert f"{capability}.{name}" in caplog.text
        assert SECRET_VALUE not in caplog.text

    @pytest.mark.parametrize("section", [None, {"uri": SECRET_VALUE}])
    @pytest.mark.parametrize("capability", OPTIONAL_SERVICES)
    def test_settings_that_are_no_settings_disable_it(self, capability, section, tmp_path, caplog):
        with caplog.at_level("DEBUG"):
            platform = container.build_platform(_settings(data_dir=str(tmp_path), **{capability: section}))

        assert isinstance(getattr(platform, capability), OPTIONAL_SERVICES[capability][2])
        assert f"{capability} cannot be a {type(section).__name__}" in caplog.text
        assert SECRET_VALUE not in caplog.text

    @pytest.mark.parametrize(
        "network",
        [
            None,
            settings.NetworkSettings(ssrf_allowed_hosts=None),
            settings.NetworkSettings(ssrf_allowed_hosts=(None,)),
            settings.NetworkSettings(ssrf_allowed_hosts=("10.0.0.0/8", 5)),
            settings.NetworkSettings(ssrf_allowed_hosts="10.0.0.0/8"),
            # Read once to check it, it would have nothing left to allow.
            settings.NetworkSettings(ssrf_allowed_hosts=(host for host in ["10.0.0.0/8"])),
        ],
    )
    @pytest.mark.parametrize(
        ("capability", "uri"), [("geocoding", "photon://10.0.0.5"), ("weather", "open-meteo://10.0.0.5")]
    )
    def test_an_allowlist_that_cannot_be_read_disables_it(self, capability, uri, network, tmp_path, caplog):
        section, _, null = OPTIONAL_SERVICES[capability]

        with caplog.at_level("WARNING"):
            platform = container.build_platform(
                _settings(data_dir=str(tmp_path), network=network, **{capability: section(uri=uri)})
            )

        assert isinstance(getattr(platform, capability), null)
        assert "network.ssrf_allowed_hosts" in caplog.text

    @pytest.mark.parametrize("capability", OPTIONAL_SERVICES)
    def test_a_missing_extra_disables_it_and_is_named(self, capability, tmp_path, monkeypatch, caplog):
        """Each lookup would otherwise be a final answer of nothing, after a startup line that says it is enabled."""
        monkeypatch.setitem(sys.modules, "requests", None)

        with caplog.at_level("INFO"):
            provider = self._build(capability, tmp_path)

        assert isinstance(provider, OPTIONAL_SERVICES[capability][2])
        assert f"jasil[{capability}]" in caplog.text
        assert "enabled via" not in caplog.text

    @pytest.mark.parametrize("user_agent", ["", "Caf\u00e9/1.0", "MyApp ", "MyApp\t1.0"])
    @pytest.mark.parametrize("capability", OPTIONAL_SERVICES)
    def test_a_user_agent_that_can_be_sent_is_kept(self, capability, user_agent, tmp_path):
        assert self._build(capability, tmp_path, user_agent=user_agent)._user_agent == user_agent

    @pytest.mark.parametrize("capability", OPTIONAL_SERVICES)
    def test_a_whole_number_is_a_rate(self, capability, tmp_path):
        assert self._build(capability, tmp_path, rate_limit=2)._min_interval == 0.5


class TestIsolationResolution:
    def test_an_unset_uri_selects_a_child_process(self):
        assert isinstance(container._build_isolation(_settings()), ProcessIsolation)

    def test_process_uri_selects_a_child_process(self):
        isolation = container._build_isolation(_settings(isolation=settings.IsolationSettings(uri="process://")))

        assert isinstance(isolation, ProcessIsolation)

    def test_inline_uri_selects_the_in_thread_backend(self, caplog):
        with caplog.at_level(logging.WARNING, logger=container.__name__):
            isolation = container._build_isolation(_settings(isolation=settings.IsolationSettings(uri="inline://")))

        assert isinstance(isolation, InlineIsolation)
        assert "inline://" in caplog.text

    def test_the_preload_reaches_the_fork_server(self, monkeypatch):
        handed: list[tuple[str, ...]] = []
        monkeypatch.setattr(container, "ProcessIsolation", lambda *, preload: handed.append(preload))

        container._build_isolation(_settings(isolation=settings.IsolationSettings(preload=("json",))))

        assert handed == [("json",)]

    def test_an_unknown_scheme_is_refused(self):
        with pytest.raises(ValueError, match=r"Unsupported isolation\.uri scheme: 'sandbox'"):
            container._build_isolation(_settings(isolation=settings.IsolationSettings(uri="sandbox://fleet")))

    @pytest.mark.parametrize("uri", ["process://host", "inline://x"])
    def test_a_uri_with_more_than_a_scheme_is_refused(self, uri):
        with pytest.raises(ValueError, match=r"isolation\.uri takes no host or path"):
            container._build_isolation(_settings(isolation=settings.IsolationSettings(uri=uri)))

    @pytest.mark.parametrize("uri", ["inline", "process"])
    def test_a_uri_without_a_scheme_separator_is_refused(self, uri):
        """The consistency check reads no scheme from such a value, so the build must not read one either."""
        with pytest.raises(ValueError, match=r"isolation\.uri is not a scheme://\.\.\. URI"):
            container._build_isolation(_settings(isolation=settings.IsolationSettings(uri=uri)))

    def test_a_local_platform_carries_a_child_process_backend(self, tmp_path):
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))

        assert isinstance(platform.isolation, ProcessIsolation)

    def test_a_hand_built_platform_runs_inline(self):
        platform = container.Platform(
            profile=DeploymentProfile.LOCAL,
            state=MemoryState(SystemClock()),
            storage=NullStorage(),
            events=NullEventBus(),
            lock=NoopLock(),
            clock=SystemClock(),
        )

        assert isinstance(platform.isolation, InlineIsolation)


class TestRealtimeResolution:
    def test_memory_uri_selects_the_in_process_backend(self):
        assert isinstance(container._build_realtime(_settings(realtime_uri="memory://")), InProcessRealtime)

    @pytest.mark.parametrize("uri", ["redis://c:6379/0", "rediss://c:6379/0", "unix:///run/redis.sock"])
    def test_every_redis_scheme_selects_the_pub_sub_backend(self, uri):
        assert isinstance(container._build_realtime(_settings(realtime_uri=uri)), RedisRealtime)

    def test_an_unset_uri_follows_the_event_bus(self):
        assert isinstance(container._build_realtime(_settings(events_uri="redis://c:6379/1")), RedisRealtime)

    def test_an_unknown_scheme_is_refused(self):
        with pytest.raises(ValueError, match="Unsupported realtime_uri scheme"):
            container._build_realtime(_settings(realtime_uri="nats://bus"))

    def test_none_uri_disables_realtime(self):
        assert isinstance(container._build_realtime(_settings(realtime_uri="none://")), NullRealtime)

    def test_an_unset_uri_follows_a_disabled_event_bus(self):
        assert isinstance(container._build_realtime(_settings(events_uri="none://")), NullRealtime)

    def test_an_explicit_uri_wins_over_a_disabled_event_bus(self):
        realtime = container._build_realtime(_settings(events_uri="none://", realtime_uri="memory://"))

        assert isinstance(realtime, InProcessRealtime)

    def test_a_local_platform_carries_the_in_process_backend(self, tmp_path):
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))

        assert isinstance(platform.realtime, InProcessRealtime)

    def test_the_configured_channel_reaches_the_redis_backend(self):
        realtime = container._build_realtime(
            _settings(realtime_uri="redis://c:6379/1", realtime_channel="tenant-a:realtime")
        )

        assert isinstance(realtime, RedisRealtime)
        assert realtime._channel == "tenant-a:realtime"

    def test_a_failed_build_releases_the_shared_clients_it_took(self, tmp_path, monkeypatch):
        released = []
        monkeypatch.setattr(container.redis_clients, "release_shared_clients", lambda keys: released.append(keys))

        with pytest.raises(ValueError, match="Unsupported realtime_uri scheme"):
            container.build_platform(_settings(data_dir=str(tmp_path), realtime_uri="nats://bus"))

        assert len(released) == 1

    def test_close_stops_the_provider(self, tmp_path, monkeypatch):
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))
        stopped = []
        monkeypatch.setattr(platform.realtime, "stop", lambda: stopped.append(True))

        platform.close()

        assert stopped == [True]

    def test_close_gives_the_clients_back_even_when_the_realtime_provider_raises(self, tmp_path, monkeypatch):
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))
        released = []
        monkeypatch.setattr(container.redis_clients, "release_shared_clients", lambda keys: released.append(keys))
        monkeypatch.setattr(platform.realtime, "stop", lambda: (_ for _ in ()).throw(RuntimeError("boom")))

        platform.close()  # does not raise

        assert len(released) == 1

    def test_close_joins_a_started_redis_subscriber(self, tmp_path, monkeypatch):
        import jasil.backends.realtime_redis as realtime_redis

        monkeypatch.setattr(realtime_redis, "_POLL_TIMEOUT_SECONDS", 0.02)  # how long stop waits for the poll
        server = fakeredis.FakeServer()
        realtime = RedisRealtime(fakeredis.FakeStrictRedis(server=server, decode_responses=True))
        base = container.build_platform(_settings(data_dir=str(tmp_path)))
        platform = container.Platform(
            profile=base.profile,
            state=base.state,
            storage=base.storage,
            events=base.events,
            lock=base.lock,
            clock=base.clock,
            realtime=realtime,
        )
        realtime.start()
        thread = realtime._thread

        platform.close()

        assert not thread.is_alive()


class TestAUriIsNeverEchoed:
    """A Redis URI carries its password; a malformed one must not end up in an error or a log line."""

    SECRET = "S3CRETPW"

    @pytest.mark.parametrize(
        ("build", "setting"),
        [
            (container._build_state, "state_uri"),
            (container._build_storage, "storage_uri"),
            (container._build_events, "events_uri"),
            (container._build_realtime, "realtime_uri"),
            (container._build_lock, "lock_uri"),
        ],
    )
    @pytest.mark.parametrize("uri", ["redis:/:S3CRETPW@cache:6379/0", "mysql://:S3CRETPW@db/x"])
    def test_an_unsupported_uri_is_refused_without_its_secret(self, build, setting, uri):
        extra = {
            container._build_events: (None,),
            container._build_state: (SystemClock(),),
            container._build_storage: (SystemClock(),),
        }
        arguments = (_settings(**{setting: uri}), *extra.get(build, ()))

        with pytest.raises(ValueError, match=setting) as excinfo:
            build(*arguments)

        assert self.SECRET not in str(excinfo.value)

    def test_the_audit_sink_uri_is_not_echoed_either(self):
        audit = settings.AuditSettings(external_sink_uri="ftp:/user:S3CRETPW@host")

        with pytest.raises(ValueError, match="external_sink_uri") as excinfo:
            container._build_audit_sink(_settings(audit=audit))

        assert self.SECRET not in str(excinfo.value)

    def test_the_settings_repr_hides_the_redis_uris(self):
        rendered = repr(
            _settings(
                state_uri="redis://:S3CRETPW@c/0",
                events_uri="redis://:S3CRETPW@c/1",
                realtime_uri="redis://:S3CRETPW@c/2",
            )
        )

        assert self.SECRET not in rendered

    def test_the_settings_repr_hides_the_storage_and_audit_sink_uris(self):
        rendered = repr(
            _settings(
                storage_uri="s3://bucket?endpoint_url=https://user:S3CRETPW@minio.internal",
                audit=settings.AuditSettings(external_sink_uri="s3://sink?endpoint_url=https://u:S3CRETPW@minio"),
            )
        )

        assert self.SECRET not in rendered

    def test_the_settings_repr_hides_the_mail_and_geocoding_uris(self):
        """A rejected URI carrying a mistyped credential is still a live settings object."""
        rendered = repr(
            _settings(
                mail=settings.MailSettings(uri="smtps://user:S3CRETPW@relay.example.com"),
                geocoding=settings.GeocodingSettings(uri="nominatim://user:S3CRETPW@geo.example.com"),
            )
        )

        assert self.SECRET not in rendered

    def test_the_startup_report_names_no_malformed_uri(self):
        from jasil.capabilities import build_capability_report

        report = build_capability_report(_settings(state_uri="redis:/:S3CRETPW@cache:6379/0")).render()

        assert self.SECRET not in report
        assert "state" in report


class TestBuildPlatform:
    def test_the_local_profile_assembles_single_process_backends(self, tmp_path):
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))

        assert isinstance(platform.state, MemoryState)
        assert isinstance(platform.storage, LocalStorage)
        assert isinstance(platform.events, InProcessEventBus)
        assert isinstance(platform.lock, NoopLock)
        assert isinstance(platform.clock, SystemClock)

    def test_the_event_log_recorder_is_absent_by_default(self, tmp_path):
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))

        assert platform.recorder is None

    def test_enabling_the_event_log_attaches_a_recorder(self, tmp_path, session_factory):
        platform = container.build_platform(
            _settings(data_dir=str(tmp_path), event_log=settings.EventLogSettings(enabled=True))
        )

        assert platform.recorder is not None

    def test_it_falls_back_to_the_installed_settings(self, tmp_path):
        """Callers that configured settings at startup should not have to pass them."""
        settings.configure(_settings(data_dir=str(tmp_path)))

        platform = container.build_platform()

        assert isinstance(platform.storage, LocalStorage)

    def test_the_platform_is_immutable(self, tmp_path):
        """It is shared process-wide; a mutation would be visible everywhere."""
        platform = container.build_platform(_settings(data_dir=str(tmp_path)))

        with pytest.raises(dataclasses.FrozenInstanceError):
            platform.state = MemoryState(SystemClock())  # type: ignore[misc]

    def test_a_distributed_profile_without_uris_fails_fast(self):
        with pytest.raises(ValueError, match="must be set explicitly"):
            container.build_platform(_settings(profile=DeploymentProfile.DISTRIBUTED))

    def test_a_distributed_profile_assembles_shared_backends(self, postgres_database):
        platform = container.build_platform(
            _settings(
                profile=DeploymentProfile.DISTRIBUTED,
                state_uri="redis://c:6379/0",
                storage_uri="s3://bucket",
                events_uri="redis://c:6379/1",
                lock_uri="postgres-advisory://",
            )
        )

        assert isinstance(platform.state, RedisState)
        assert isinstance(platform.events, RedisStreamEventBus)
        assert isinstance(platform.realtime, RedisRealtime)
        assert isinstance(platform.lock, PgAdvisoryLock)
        assert platform.profile is DeploymentProfile.DISTRIBUTED

    def test_closing_a_platform_with_disabled_capabilities_logs_no_warning(self, tmp_path, caplog):
        platform = container.build_platform(
            _settings(data_dir=str(tmp_path), storage_uri="none://", events_uri="none://", realtime_uri="none://")
        )
        # What building logged (such as the process:// warning that memory limits are not applied off Linux) is not
        # what closing logs.
        caplog.clear()

        with caplog.at_level("WARNING"):
            platform.close()

        assert isinstance(platform.events, NullEventBus)
        assert isinstance(platform.realtime, NullRealtime)
        assert caplog.records == []


class TestDeploymentConsistencyGate:
    """``build_platform`` refuses wiring that would diverge across processes.

    The individual rules live in :mod:`jasil.capabilities`; what matters here is
    that the composition root actually applies them, and applies them *before*
    constructing a backend, so the failure names the setting rather than surfacing
    as a connection error further down.
    """

    def test_an_inconsistent_wiring_stops_the_build(self, tmp_path):
        with pytest.raises(ValueError, match="deployment wiring is inconsistent"):
            container.build_platform(_settings(data_dir=str(tmp_path), web_workers=4))

    def test_the_message_names_every_offending_setting(self, tmp_path):
        with pytest.raises(ValueError) as failure:
            container.build_platform(_settings(data_dir=str(tmp_path), web_workers=4))

        assert "state_uri" in str(failure.value)
        assert "events_uri" in str(failure.value)
        assert "lock_uri" in str(failure.value)

    def test_it_can_be_downgraded_to_a_warning(self, tmp_path, caplog):
        """A development machine may knowingly run a multi-worker memory setup."""
        with caplog.at_level("WARNING"):
            platform = container.build_platform(
                _settings(data_dir=str(tmp_path), web_workers=4, enforce_deployment_consistency=False)
            )

        assert isinstance(platform.state, MemoryState)
        assert "Inconsistent deployment wiring" in caplog.text

    def test_in_process_realtime_across_workers_stops_the_build(self, tmp_path):
        with pytest.raises(ValueError, match="realtime_uri resolves to process-local memory"):
            container.build_platform(
                _settings(data_dir=str(tmp_path), web_workers=4, **SHARED_WIRING, realtime_uri="memory://")
            )

    def test_in_process_realtime_across_workers_can_be_downgraded_to_a_warning(
        self, tmp_path, caplog, postgres_database
    ):
        with caplog.at_level("WARNING"):
            platform = container.build_platform(
                _settings(
                    data_dir=str(tmp_path),
                    web_workers=4,
                    **SHARED_WIRING,
                    realtime_uri="memory://",
                    enforce_deployment_consistency=False,
                )
            )

        assert isinstance(platform.realtime, InProcessRealtime)
        assert "realtime_uri resolves to process-local memory" in caplog.text

    def test_redis_realtime_across_workers_builds(self, tmp_path, postgres_database):
        platform = container.build_platform(
            _settings(data_dir=str(tmp_path), web_workers=4, **SHARED_WIRING, realtime_uri="redis://cache:6379/2")
        )

        assert isinstance(platform.realtime, RedisRealtime)

    def test_a_distributed_profile_builds_with_storage_events_and_realtime_disabled(self, postgres_database):
        platform = container.build_platform(
            _settings(
                profile=DeploymentProfile.DISTRIBUTED,
                state_uri="redis://c:6379/0",
                storage_uri="none://",
                events_uri="none://",
                lock_uri="postgres-advisory://",
            )
        )

        assert isinstance(platform.storage, NullStorage)
        assert isinstance(platform.events, NullEventBus)
        assert isinstance(platform.realtime, NullRealtime)

    def test_a_disabled_event_bus_across_workers_builds(self, tmp_path, postgres_database):
        """With no bus there is no process-local bus to diverge, and realtime follows it."""
        platform = container.build_platform(
            _settings(
                data_dir=str(tmp_path),
                web_workers=4,
                state_uri="redis://cache:6379/0",
                events_uri="none://",
                lock_uri="postgres-advisory://",
            )
        )

        assert isinstance(platform.events, NullEventBus)
        assert isinstance(platform.realtime, NullRealtime)

    def test_standalone_job_workers_stop_the_build_on_in_memory_wiring(self, tmp_path):
        """One API process, one worker process, the default ``local`` profile: two processes."""
        with pytest.raises(ValueError, match="job_worker_mode=standalone") as failure:
            container.build_platform(
                _settings(
                    data_dir=str(tmp_path),
                    job_worker_mode=JobWorkerMode.STANDALONE,
                    jobs=settings.JobSettings(enabled=True),
                    mail=settings.MailSettings(uri="memory://"),
                )
            )

        for name in ("state_uri", "events_uri", "lock_uri", "mail.uri"):
            assert name in str(failure.value)

    def test_standalone_job_workers_build_on_shared_wiring(self, tmp_path, postgres_database):
        platform = container.build_platform(
            _settings(
                data_dir=str(tmp_path),
                job_worker_mode=JobWorkerMode.STANDALONE,
                jobs=settings.JobSettings(enabled=True),
                state_uri="redis://cache:6379/0",
                events_uri="redis://cache:6379/1",
                lock_uri="postgres-advisory://",
                mail=settings.MailSettings(uri="smtp://relay.test", from_address="a@b.c"),
            )
        )

        assert isinstance(platform.mail, SmtpMail)

    def test_standalone_job_workers_without_jobs_stop_the_build(self, tmp_path):
        with pytest.raises(ValueError, match=r"jobs\.enabled is false"):
            container.build_platform(
                _settings(
                    data_dir=str(tmp_path),
                    job_worker_mode=JobWorkerMode.STANDALONE,
                    state_uri="redis://cache:6379/0",
                    events_uri="redis://cache:6379/1",
                    lock_uri="postgres-advisory://",
                )
            )

    def test_a_consistent_deployment_logs_the_capability_report(self, tmp_path, caplog):
        with caplog.at_level("INFO"):
            container.build_platform(_settings(data_dir=str(tmp_path)))

        assert "JASIL platform capabilities" in caplog.text
        assert "Deployment profile: local" in caplog.text


class TestMailResolution:
    """A mail misconfiguration fails the build; an unset one never drops silently."""

    @pytest.mark.parametrize(
        "uri", ["memory:", " memory://", "memory://\n", "mem\nory://", "\x01memory://", "mem ory://"]
    )
    def test_a_non_literal_memory_uri_is_refused(self, uri):
        with pytest.raises(ValueError, match="not a valid URI"):
            container._build_mail(_settings(mail=settings.MailSettings(uri=uri)), SystemClock())

    def test_a_multi_process_memory_uri_variant_cannot_slip_past_the_gate(self):
        for uri in ("memory:", "Memory://", "mem\nory://", "\x01memory://"):
            s = _settings(web_workers=4, mail=settings.MailSettings(uri=uri))
            try:
                container.build_platform(s)
            except ValueError:
                continue
            raise AssertionError(f"{uri!r} built in a multi-process deployment")

    def test_a_platform_built_by_hand_defaults_geocoding_weather_and_mail(self):
        from jasil.backends.geocoding_http import NullGeocoding

        base = container.build_platform(_settings())
        bare = container.Platform(
            profile=base.profile,
            state=base.state,
            storage=base.storage,
            events=base.events,
            lock=base.lock,
            clock=base.clock,
        )

        assert isinstance(bare.mail, NullMail)
        assert isinstance(bare.geocoding, NullGeocoding)
        assert isinstance(bare.weather, NullWeather)
        assert isinstance(bare.realtime, InProcessRealtime)
        assert bare.recorder is None

    @staticmethod
    def _build(**mail):
        return container._build_mail(_settings(mail=settings.MailSettings(**mail)), SystemClock())

    def test_a_runtime_cap_not_above_the_smtp_deadline_warns(self, caplog):
        """A running job keeps its lease only up to ``max_runtime_seconds``."""
        jobs = settings.JobSettings(enabled=True, lease_seconds=60, max_runtime_seconds=MAIL_SEND_DEADLINE_SECONDS)
        cfg = _settings(
            mail=settings.MailSettings(uri="smtps://mail.example.com", from_address="a@example.com"), jobs=jobs
        )
        with caplog.at_level("WARNING"):
            container._build_mail(cfg, SystemClock())

        assert "max_runtime_seconds" in caplog.text

    def test_a_longer_runtime_cap_does_not_warn(self, caplog):
        jobs = settings.JobSettings(enabled=True, lease_seconds=60, max_runtime_seconds=MAIL_SEND_DEADLINE_SECONDS + 1)
        cfg = _settings(
            mail=settings.MailSettings(uri="smtps://mail.example.com", from_address="a@example.com"), jobs=jobs
        )
        with caplog.at_level("WARNING"):
            container._build_mail(cfg, SystemClock())

        assert "max_runtime_seconds" not in caplog.text

    def test_a_short_lease_alone_does_not_warn(self, caplog):
        """The lease is renewed while a handler runs, so it is no cap on one send."""
        jobs = settings.JobSettings(enabled=True, lease_seconds=60)
        cfg = _settings(
            mail=settings.MailSettings(uri="smtps://mail.example.com", from_address="a@example.com"), jobs=jobs
        )
        with caplog.at_level("WARNING"):
            container._build_mail(cfg, SystemClock())

        assert "jobs." not in caplog.text

    def test_unset_selects_the_disabled_backend(self):
        assert isinstance(self._build(), NullMail)

    def test_memory_selects_the_recording_backend(self):
        assert isinstance(self._build(uri="memory://"), MemoryMail)

    def test_smtp_defaults_to_starttls_on_587(self):
        mail = self._build(uri="smtp://relay.test", from_address="a@example.com")

        assert isinstance(mail, SmtpMail)
        assert (mail._host, mail._port, mail._implicit_tls) == ("relay.test", 587, False)

    def test_smtps_defaults_to_implicit_tls_on_465(self):
        mail = self._build(uri="smtps://relay.test", from_address="a@example.com")

        assert (mail._port, mail._implicit_tls) == (465, True)

    def test_an_explicit_port_wins(self):
        mail = self._build(uri="smtp://relay.test:2525", from_address="a@example.com")

        assert mail._port == 2525

    @pytest.mark.parametrize(
        ("mail", "match"),
        [
            pytest.param({"uri": "http://relay.test"}, "Unsupported mail.uri scheme", id="scheme"),
            pytest.param({"uri": "smtp://u:p@relay.test", "from_address": "a@b.c"}, "credentials", id="userinfo"),
            pytest.param({"uri": "smtp://relay.test/x", "from_address": "a@b.c"}, "no path", id="path"),
            pytest.param({"uri": "smtp://relay.test?x=1", "from_address": "a@b.c"}, "no path", id="query"),
            pytest.param({"uri": "smtp://bad_host!", "from_address": "a@b.c"}, "valid host", id="host"),
            pytest.param({"uri": "smtp://relay.test:abc", "from_address": "a@b.c"}, "not a valid URI", id="port"),
            pytest.param({"uri": "smtp://relay.test:0", "from_address": "a@b.c"}, "invalid port", id="port-zero"),
            pytest.param({"uri": "memory://host"}, "takes no host", id="memory-host"),
            pytest.param({"uri": "smtp://:25", "from_address": "a@b.c"}, "valid host", id="port-only"),
            pytest.param({"uri": "smtp://relay.test"}, "from_address is required", id="no-sender"),
            pytest.param(
                {"uri": "smtp://relay.test", "from_address": "not an address"}, "from_address", id="bad-sender"
            ),
            pytest.param({"uri": "memory://", "from_address": "nope"}, "from_address", id="bad-memory-sender"),
            pytest.param({"uri": "memory://", "secure": False}, "only to smtp://", id="memory-cleartext"),
            pytest.param(
                {"uri": "smtp://relay.test", "from_address": "a@b.c", "ehlo_hostname": "not a host"},
                "ehlo_hostname",
                id="bad-ehlo",
            ),
            pytest.param(
                {"uri": "smtp://relay.test", "from_address": "a@b.c", "username": "u"}, "together", id="user-only"
            ),
            pytest.param(
                {"uri": "smtp://relay.test", "from_address": "a@b.c", "password": "p"}, "together", id="password-only"
            ),
        ],
    )
    def test_a_bad_configuration_fails_the_build(self, mail, match):
        with pytest.raises(ValueError, match=match):
            self._build(**mail)

    @pytest.mark.parametrize("host", ["127.0.0.1", "10.0.0.5:25", "[::1]"])
    def test_an_ip_literal_host_is_accepted(self, host):
        assert isinstance(self._build(uri=f"smtp://{host}", from_address="a@b.c"), SmtpMail)

    def test_cleartext_to_a_loopback_relay_is_allowed_and_warns(self, caplog):
        with caplog.at_level(logging.WARNING):
            mail = self._build(uri="smtp://127.0.0.1:25", from_address="a@b.c", secure=False)

        assert mail._tls is False
        assert "CLEARTEXT" in caplog.text

    @pytest.mark.parametrize(
        ("mail", "match"),
        [
            pytest.param({"uri": "smtp://8.8.8.8"}, "private or loopback", id="public-ip"),
            pytest.param({"uri": "smtps://127.0.0.1"}, "smtps", id="smtps"),
            pytest.param({"uri": "smtp://127.0.0.1", "username": "u", "password": "p"}, "credentials", id="creds"),
        ],
    )
    def test_cleartext_is_refused_outside_its_narrow_case(self, mail, match):
        with pytest.raises(ValueError, match=match):
            self._build(from_address="a@b.c", secure=False, **mail)

    def test_non_ascii_credentials_fail_the_build(self):
        with pytest.raises(ValueError, match="ASCII"):
            self._build(uri="smtp://relay.test", from_address="a@b.c", username="u", password="pässword")

    def test_the_ehlo_name_reaches_the_backend(self):
        mail = self._build(uri="smtp://relay.test", from_address="a@b.c", ehlo_hostname="mta.example.com")

        assert mail._local_hostname == "mta.example.com"

    def test_memory_in_a_multi_process_deployment_fails_the_build(self, tmp_path):
        shared = _settings(data_dir=str(tmp_path), mail=settings.MailSettings(uri="memory://"), web_workers=2)

        with pytest.raises(ValueError, match=r"mail\.uri resolves to the in-memory mail recorder"):
            container.build_platform(shared)

    def test_the_failure_does_not_echo_the_password(self):
        with pytest.raises(ValueError) as caught:
            self._build(uri="smtp://u:hunter2@relay.test", from_address="a@b.c")

        assert "hunter2" not in str(caught.value)

    def test_the_platform_carries_the_provider(self, tmp_path):
        built = container.build_platform(_settings(data_dir=str(tmp_path), mail=settings.MailSettings(uri="memory://")))

        assert isinstance(built.mail, MemoryMail)

    def test_the_password_is_not_in_the_settings_repr(self):
        assert "hunter2" not in repr(settings.MailSettings(username="u", password="hunter2"))


class TestRedisClientOwnership:
    """Several platforms in one process share Redis clients; each releases only what it took."""

    @pytest.fixture
    def clients(self, monkeypatch):
        """Real shared-client bookkeeping over fakeredis connections that record being closed."""
        created: dict[str, fakeredis.FakeStrictRedis] = {}

        def create(uri, purpose, *, decode_responses=True):
            client = fakeredis.FakeStrictRedis(decode_responses=decode_responses)
            client.closed = False
            client.close = lambda: setattr(client, "closed", True)
            created[f"{uri}|{decode_responses}"] = client
            return client

        monkeypatch.setattr(redis_clients, "get_shared_client", REAL_GET_SHARED_CLIENT)
        monkeypatch.setattr(redis_clients, "create_redis_client", create)
        return created

    @staticmethod
    def _build(tmp_path, **extra):
        return container.build_platform(
            _settings(
                state_uri="redis://cache:6379/0", events_uri="redis://cache:6379/1", data_dir=str(tmp_path), **extra
            )
        )

    def test_closing_one_platform_leaves_the_clients_another_still_uses(self, tmp_path, clients):
        first, second = self._build(tmp_path), self._build(tmp_path)

        first.close()

        assert clients and not any(client.closed for client in clients.values())
        second.close()
        assert all(client.closed for client in clients.values())

    def test_closing_a_platform_twice_releases_its_clients_once(self, tmp_path, clients):
        first, second = self._build(tmp_path), self._build(tmp_path)

        first.close()
        first.close()

        assert not any(client.closed for client in clients.values())
        second.close()

    def test_a_failed_build_releases_only_what_it_took(self, tmp_path, clients):
        running = self._build(tmp_path)

        with pytest.raises(ValueError, match="external_sink_uri"):
            self._build(tmp_path, audit=settings.AuditSettings(external_sink_uri="ftp://example.test/x"))

        assert not any(client.closed for client in clients.values())
        running.close()
        assert all(client.closed for client in clients.values())
