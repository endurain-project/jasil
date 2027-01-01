"""Runtime sources: mail, geocoding and weather that follow settings the host edits while running.

The contract under test is the failure policy: a source that raises falls back to
the last backend that *worked*, a rejected configuration never reuses old
credentials, and a bad configuration is logged once per change, never once per call.
"""

import logging
import socket
import threading
import traceback
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

import jasil.container as container
import jasil.settings as settings
from jasil import _reloading as reloading
from jasil._reloading import ReloadingGeocoding, ReloadingMail, ReloadingWeather
from jasil.backends.geocoding_http import HttpGeocoding, NullGeocoding
from jasil.backends.mail_memory import MemoryMail, NullMail
from jasil.backends.mail_smtp import SmtpMail
from jasil.backends.state_memory import MemoryState
from jasil.backends.weather_http import HttpWeather, NullWeather
from jasil.providers import (
    GeocodedPlace,
    GeocodingOutcome,
    GeocodingProvider,
    MailError,
    MailFailure,
    MailMessage,
    MailNotConfiguredError,
    MailProvider,
    WeatherOutcome,
    WeatherProvider,
)
from jasil.settings import (
    GeocodingCredential,
    GeocodingSettings,
    JasilSettings,
    MailSettings,
    NetworkSettings,
    RuntimeSources,
    WeatherSettings,
)
from jasil.testing import FixedClock

MESSAGE = MailMessage(to=["to@example.com"], subject="s", text="t")
GOOD_MAIL = MailSettings(uri="memory://", from_address="a@example.com")
BAD_MAIL = MailSettings(uri="memory://", from_address="not an address")
KEY_ONE = GeocodingCredential(placement="header", name="X-Api-Key", value="key-one")
KEY_TWO = replace(KEY_ONE, value="key-two")
# A literal public address, so building it needs no DNS.
GOOD_GEO = GeocodingSettings(uri="photon://93.184.216.34", credential=KEY_ONE)


class Source:
    """A settings source a test can change, break and count."""

    def __init__(self, value):
        self.value = value
        self.calls = 0
        self.error: Exception | None = None

    def __call__(self):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return self.value


class TestAStaleRead:
    def test_a_slow_older_read_never_replaces_a_newer_backend(self):
        """The settings the operator replaced must not come back because their read finished last."""
        from jasil._reloading import ReloadingBackend

        first_read_started = threading.Event()
        release_first_read = threading.Event()
        reads = []
        builds = []

        def source():
            reads.append(1)
            if len(reads) == 1:
                first_read_started.set()
                release_first_read.wait(timeout=5)
                return "A"
            return "B"

        def build(value):
            builds.append(value)
            return f"backend-{value}"

        backend = ReloadingBackend("Test", source, build, FixedClock())
        outcomes = []
        slow = threading.Thread(target=lambda: outcomes.append(backend.resolve()))
        slow.start()
        assert first_read_started.wait(timeout=5)

        newer = backend.resolve()
        release_first_read.set()
        slow.join(timeout=5)

        assert builds == ["B"]
        assert backend.current_backend() == "backend-B"
        assert newer.backend == "backend-B"
        assert outcomes[0].backend == "backend-B"


def _mail(source, base: JasilSettings | None = None, clock=None):
    return container._build_runtime_mail(base or JasilSettings(), clock or container.SystemClock(), source)


def _geo(source, base: JasilSettings | None = None, state=None, clock=None):
    clock = clock or FixedClock()
    return container._build_runtime_geocoding(base or JasilSettings(), state or MemoryState(clock), clock, source)


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Geocoding backends built here must never reach the real upstream."""
    monkeypatch.setattr(HttpGeocoding, "reverse", lambda self, latitude, longitude: None)
    monkeypatch.setattr(
        HttpGeocoding, "lookup", lambda self, latitude, longitude, *, max_wait_seconds, reservation_key=None: None
    )


@pytest.fixture(autouse=True)
def no_smtp(monkeypatch):
    """SMTP backends built here must never dial out."""

    def refuse(self, message):
        raise MailError("test: no network")

    monkeypatch.setattr(SmtpMail, "send", refuse)


def _count(caplog, level: int) -> int:
    """Records the reloading layer itself logged at ``level``."""
    return sum(r.levelno == level and r.name == "jasil._reloading" for r in caplog.records)


@pytest.fixture
def builds(monkeypatch):
    """Count how often each real builder runs."""
    counts = {"mail": 0, "geocoding": 0}
    real_mail, real_geo = container._build_mail, container._build_geocoding

    def mail(*args, **kwargs):
        counts["mail"] += 1
        return real_mail(*args, **kwargs)

    def geo(*args, **kwargs):
        counts["geocoding"] += 1
        return real_geo(*args, **kwargs)

    monkeypatch.setattr(container, "_build_mail", mail)
    monkeypatch.setattr(container, "_build_geocoding", geo)
    return counts


class TestLaziness:
    def test_build_platform_never_calls_a_source(self, tmp_path):
        mail, geo = Source(GOOD_MAIL), Source(GOOD_GEO)

        platform = container.build_platform(
            JasilSettings(data_dir=str(tmp_path)), sources=RuntimeSources(mail=mail, geocoding=geo)
        )

        assert (mail.calls, geo.calls) == (0, 0)
        assert isinstance(platform.mail, MailProvider)
        assert isinstance(platform.geocoding, GeocodingProvider)

    def test_the_first_use_calls_the_source(self):
        source = Source(GOOD_MAIL)

        _mail(source).send(MESSAGE)

        assert source.calls == 1

    def test_a_source_is_called_on_every_use(self):
        source = Source(GOOD_MAIL)
        provider = _mail(source)

        for _ in range(3):
            provider.send(MESSAGE)

        assert source.calls == 3

    def test_only_the_sourced_capability_is_reloading(self, tmp_path):
        platform = container.build_platform(
            JasilSettings(data_dir=str(tmp_path)), sources=RuntimeSources(mail=Source(GOOD_MAIL))
        )

        assert not isinstance(platform.geocoding, type(platform.mail))
        assert isinstance(platform.geocoding, NullGeocoding)


class TestRebuild:
    def test_equal_settings_reuse_the_backend(self, builds):
        source = Source(GOOD_MAIL)
        provider = _mail(source)

        for _ in range(5):
            provider.send(MESSAGE)
        source.value = replace(GOOD_MAIL)  # equal, not identical
        provider.send(MESSAGE)

        assert builds["mail"] == 1

    def test_changed_settings_rebuild(self, builds):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        provider.send(MESSAGE)

        source.value = replace(GOOD_MAIL, from_address="other@example.com")
        provider.send(MESSAGE)

        assert builds["mail"] == 2

    def test_a_password_change_alone_rebuilds(self, builds):
        smtp = MailSettings(uri="smtps://relay.example.com", from_address="a@example.com", username="u", password="p1")
        source = Source(smtp)
        provider = _mail(source)
        with pytest.raises(MailError):  # nothing listens; we only need the build
            provider.send(MESSAGE)
        source.value = replace(smtp, password="p2")
        with pytest.raises(MailError):
            provider.send(MESSAGE)

        assert builds["mail"] == 2

    def test_a_credential_change_alone_rebuilds(self, builds):
        source = Source(GOOD_GEO)
        provider = _geo(source)
        provider.reverse(1.0, 2.0)

        source.value = replace(GOOD_GEO, credential=KEY_TWO)
        provider.reverse(1.0, 2.0)

        assert builds["geocoding"] == 2
        assert provider.current_backend()._credential == KEY_TWO

    def test_rebuilding_geocoding_keeps_the_rate_budget(self):
        """The gate lives in the platform state under the upstream's key, so a rebuilt backend finds its slots."""
        clock = FixedClock()
        state = MemoryState(clock)
        source = Source(GOOD_GEO)
        provider = _geo(source, state=state, clock=clock)
        provider.reverse(1.0, 2.0)
        first = provider.current_backend()
        assert state.reserve_slot(first._gate_key, 1.0, max_wait_seconds=0).reserved

        source.value = replace(GOOD_GEO, credential=KEY_TWO)
        provider.reverse(1.0, 2.0)
        rebuilt = provider.current_backend()

        assert rebuilt is not first
        assert not rebuilt._state.reserve_slot(rebuilt._gate_key, 1.0, max_wait_seconds=0).reserved

    def test_settings_are_followed_in_both_directions(self):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        provider.send(MESSAGE)
        assert isinstance(provider.current_backend(), MemoryMail)

        source.value = MailSettings()
        with pytest.raises(MailNotConfiguredError):
            provider.send(MESSAGE)
        assert isinstance(provider.current_backend(), NullMail)

        source.value = GOOD_MAIL
        provider.send(MESSAGE)
        assert isinstance(provider.current_backend(), MemoryMail)

    def test_the_captured_network_policy_applies_on_rebuild(self):
        private = GeocodingSettings(uri="nominatim+http://10.0.0.5:8080")
        denied = _geo(Source(private))
        allowed = _geo(
            Source(private), JasilSettings(network=settings.NetworkSettings(ssrf_allowed_hosts=("10.0.0.0/8",)))
        )

        denied.reverse(1.0, 2.0)
        allowed.reverse(1.0, 2.0)

        assert isinstance(denied.current_backend(), NullGeocoding)
        assert isinstance(allowed.current_backend(), HttpGeocoding)


class TestUnsetSettings:
    def test_unset_mail_behaves_like_null_mail(self):
        provider = _mail(Source(MailSettings()))

        with pytest.raises(MailNotConfiguredError):
            provider.send(MESSAGE)
        assert isinstance(provider.current_backend(), NullMail)

    def test_unset_geocoding_behaves_like_null_geocoding(self):
        provider = _geo(Source(GeocodingSettings()))

        assert provider.reverse(1.0, 2.0) is None
        assert isinstance(provider.current_backend(), NullGeocoding)


class TestInvalidSettings:
    def test_invalid_mail_raises_not_configured(self):
        provider = _mail(Source(BAD_MAIL))

        with pytest.raises(MailNotConfiguredError, match="invalid"):
            provider.send(MESSAGE)

    def test_invalid_mail_never_reuses_the_previous_backend(self):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        provider.send(MESSAGE)
        good = provider.current_backend()

        source.value = BAD_MAIL
        with pytest.raises(MailNotConfiguredError):
            provider.send(MESSAGE)

        assert good.outbox  # the old backend was used before, and not again
        assert len(good.outbox) == 1

    def test_a_rejection_is_logged_once_per_change(self, caplog):
        source = Source(BAD_MAIL)
        provider = _mail(source)

        with caplog.at_level(logging.ERROR):
            for _ in range(5):
                with pytest.raises(MailNotConfiguredError):
                    provider.send(MESSAGE)

        assert caplog.text.count("settings rejected") == 1
        assert "mail.from_address is not a valid email address" in caplog.text

    def test_a_new_bad_value_is_logged_again(self, caplog):
        source = Source(BAD_MAIL)
        provider = _mail(source)

        with caplog.at_level(logging.ERROR):
            with pytest.raises(MailNotConfiguredError):
                provider.send(MESSAGE)
            source.value = replace(BAD_MAIL, ehlo_hostname="bad host")
            with pytest.raises(MailNotConfiguredError):
                provider.send(MESSAGE)

        assert caplog.text.count("settings rejected") == 2

    def test_an_invalid_geocoding_value_is_logged_once_per_change(self, caplog, builds):
        provider = _geo(Source(GeocodingSettings(uri="mapquest://x")))

        with caplog.at_level(logging.WARNING):
            for _ in range(4):
                assert provider.reverse(1.0, 2.0) is None

        assert caplog.text.count("not supported") == 1
        assert builds["geocoding"] == 1


class TestSourceFailure:
    def test_mail_uses_the_last_good_backend(self):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        provider.send(MESSAGE)

        source.error = RuntimeError("db down")
        provider.send(MESSAGE)

        assert len(provider.current_backend().outbox) == 2

    def test_mail_without_a_good_backend_raises_a_transient_error(self):
        source = Source(GOOD_MAIL)
        source.error = RuntimeError("db down")

        with pytest.raises(MailError, match="could not be loaded") as caught:
            _mail(source).send(MESSAGE)

        assert not isinstance(caught.value, MailNotConfiguredError)
        assert caught.value.kind is MailFailure.SETTINGS_UNAVAILABLE
        assert caught.value.permanent is False
        # The source's exception is the host's and may carry a secret, so it is not chained.
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__ is True

    def test_mail_after_a_rejection_raises_instead_of_reusing_old_credentials(self):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        provider.send(MESSAGE)
        source.value = BAD_MAIL
        with pytest.raises(MailNotConfiguredError) as rejected:
            provider.send(MESSAGE)
        assert rejected.value.kind is MailFailure.NOT_CONFIGURED

        source.error = RuntimeError("db down")
        with pytest.raises(MailError, match="could not be loaded"):
            provider.send(MESSAGE)

    def test_geocoding_uses_the_last_good_backend(self, monkeypatch):
        place = GeocodedPlace(locality="Porto")
        monkeypatch.setattr(HttpGeocoding, "reverse", lambda self, lat, lon: place)
        source = Source(GOOD_GEO)
        provider = _geo(source)
        provider.reverse(1.0, 2.0)

        source.error = RuntimeError("db down")

        assert provider.reverse(1.0, 2.0) is place

    def test_geocoding_without_a_good_backend_returns_none(self):
        source = Source(GOOD_GEO)
        source.error = RuntimeError("db down")

        assert _geo(source).reverse(1.0, 2.0) is None

    def test_a_lookup_without_a_good_backend_says_when_to_retry(self):
        """The source may answer on a later call, so its outage is no final answer."""
        clock = FixedClock()
        source = Source(GOOD_GEO)
        source.error = RuntimeError("db down")

        outcome = _geo(source, clock=clock).lookup(1.0, 2.0, max_wait_seconds=0)

        assert outcome == GeocodingOutcome(None, clock.now() + timedelta(seconds=reloading.TRANSIENT_RETRY_SECONDS))

    def test_a_lookup_goes_through_the_last_good_backend(self, monkeypatch):
        answer = GeocodingOutcome(GeocodedPlace(locality="Porto"))
        keys = []

        def lookup(self, lat, lon, *, max_wait_seconds, reservation_key=None):
            keys.append(reservation_key)
            return answer

        monkeypatch.setattr(HttpGeocoding, "lookup", lookup)
        source = Source(GOOD_GEO)
        provider = _geo(source)
        provider.lookup(1.0, 2.0, max_wait_seconds=0)

        source.error = RuntimeError("db down")

        assert provider.lookup(1.0, 2.0, max_wait_seconds=0, reservation_key="job-1") is answer
        assert keys == [None, "job-1"]

    def test_a_lookup_refuses_an_empty_reservation_key(self):
        with pytest.raises(ValueError, match="reservation_key"):
            _geo(Source(GOOD_GEO)).lookup(1.0, 2.0, max_wait_seconds=0, reservation_key="")

    def test_a_lookup_after_a_rejection_is_a_final_answer_of_nothing(self):
        provider = _geo(Source(GeocodingSettings(uri="mapquest://x")))

        assert provider.lookup(1.0, 2.0, max_wait_seconds=0) == GeocodingOutcome(None, None)

    def test_a_lookup_refuses_a_max_wait_out_of_range(self):
        with pytest.raises(ValueError, match="max_wait_seconds"):
            _geo(Source(GOOD_GEO)).lookup(1.0, 2.0, max_wait_seconds=-1)

    def test_geocoding_after_a_rejection_returns_none(self, monkeypatch):
        monkeypatch.setattr(HttpGeocoding, "reverse", lambda self, lat, lon: GeocodedPlace(locality="Porto"))
        source = Source(GOOD_GEO)
        provider = _geo(source)
        provider.reverse(1.0, 2.0)
        source.value = GeocodingSettings(uri="mapquest://x")
        assert provider.reverse(1.0, 2.0) is None

        source.error = RuntimeError("db down")

        assert provider.reverse(1.0, 2.0) is None

    def test_a_failing_source_warns_once_then_goes_quiet_and_resets(self, caplog):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        provider.send(MESSAGE)

        with caplog.at_level(logging.DEBUG, logger="jasil._reloading"):
            source.error = RuntimeError("db down")
            for _ in range(3):
                provider.send(MESSAGE)
            assert _count(caplog, logging.WARNING) == 1
            assert _count(caplog, logging.DEBUG) == 2

            source.error = None
            provider.send(MESSAGE)
            source.error = RuntimeError("db down")
            provider.send(MESSAGE)

        assert _count(caplog, logging.WARNING) == 2

    def test_geocoding_without_a_backend_does_not_warn_on_every_call(self, caplog):
        source = Source(GOOD_GEO)
        source.error = RuntimeError("db down")
        provider = _geo(source)

        with caplog.at_level(logging.WARNING):
            for _ in range(5):
                provider.reverse(1.0, 2.0)

        assert _count(caplog, logging.WARNING) == 1


class TestMailConsistencyOnRebuild:
    MULTI = JasilSettings(web_workers=4)

    def test_enforced_a_multi_process_memory_edit_is_rejected(self):
        provider = _mail(Source(GOOD_MAIL), self.MULTI)

        with pytest.raises(MailNotConfiguredError):
            provider.send(MESSAGE)

    def test_not_enforced_it_warns_and_builds(self, caplog):
        provider = _mail(Source(GOOD_MAIL), replace(self.MULTI, enforce_deployment_consistency=False))

        with caplog.at_level(logging.WARNING):
            provider.send(MESSAGE)

        assert "in-memory mail recorder" in caplog.text
        assert isinstance(provider.current_backend(), MemoryMail)

    def test_unset_mail_is_not_a_consistency_problem(self):
        provider = _mail(Source(MailSettings()), self.MULTI)

        with pytest.raises(MailNotConfiguredError, match="not configured"):
            provider.send(MESSAGE)


class TestBuildPlatform:
    def test_without_sources_nothing_is_reloading(self, tmp_path):
        platform = container.build_platform(JasilSettings(data_dir=str(tmp_path)))

        assert isinstance(platform.mail, NullMail)
        assert isinstance(platform.geocoding, NullGeocoding)

    def test_a_sourced_capability_ignores_the_static_settings(self, tmp_path):
        static = JasilSettings(data_dir=str(tmp_path), mail=MailSettings(uri="mapquest://x"))

        platform = container.build_platform(static, sources=RuntimeSources(mail=Source(GOOD_MAIL)))

        platform.mail.send(MESSAGE)
        assert isinstance(platform.mail.current_backend(), MemoryMail)

    def test_the_startup_consistency_check_ignores_a_static_memory_uri_for_sourced_mail(self):
        static = JasilSettings(web_workers=4, mail=MailSettings(uri="memory://"))
        shared = replace(static, state_uri="redis://c/0", events_uri="redis://c/1", lock_uri="postgres-advisory://")

        with pytest.raises(ValueError, match=r"mail\.uri"):
            container._check_deployment_consistency(shared)
        container._check_deployment_consistency(shared, RuntimeSources(mail=Source(MailSettings())))

    def test_the_capability_log_never_calls_a_source(self, tmp_path, caplog):
        source = Source(GOOD_MAIL)
        with caplog.at_level(logging.INFO):
            container.build_platform(JasilSettings(data_dir=str(tmp_path)), sources=RuntimeSources(mail=source))

        assert "runtime source" in caplog.text
        assert source.calls == 0

    def test_a_source_that_is_false_is_still_followed(self, tmp_path, caplog):
        """A host may pass a cache that is callable and, while it is empty, false."""

        class EmptyCache(Source):
            def __len__(self):
                return 0

        sources = RuntimeSources(
            mail=EmptyCache(GOOD_MAIL), geocoding=EmptyCache(GOOD_GEO), weather=EmptyCache(WeatherSettings())
        )
        static = JasilSettings(data_dir=str(tmp_path), web_workers=4, mail=MailSettings(uri="memory://"))
        shared = replace(static, state_uri="redis://c/0", events_uri="redis://c/1", lock_uri="postgres-advisory://")

        container._check_deployment_consistency(shared, sources)
        with caplog.at_level(logging.INFO):
            platform = container.build_platform(JasilSettings(data_dir=str(tmp_path)), sources=sources)

        assert isinstance(platform.mail, ReloadingMail)
        assert isinstance(platform.geocoding, ReloadingGeocoding)
        assert isinstance(platform.weather, ReloadingWeather)
        assert caplog.text.count("runtime source") == 3

    def test_close_needs_nothing_from_the_reloading_providers(self, tmp_path):
        platform = container.build_platform(
            JasilSettings(data_dir=str(tmp_path)),
            sources=RuntimeSources(mail=Source(GOOD_MAIL), geocoding=Source(GOOD_GEO)),
        )

        platform.close()


class TestConcurrency:
    def test_many_threads_trigger_one_rebuild(self, builds):
        source = Source(GOOD_MAIL)
        provider = _mail(source)
        barrier = threading.Barrier(16)
        errors: list[BaseException] = []

        def work():
            try:
                barrier.wait(timeout=5)
                for _ in range(20):
                    provider.send(MESSAGE)
            except BaseException as error:
                errors.append(error)

        threads = [threading.Thread(target=work) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert errors == []
        assert builds["mail"] == 1
        assert len(provider.current_backend().outbox) == 16 * 20


class TestSecretsStayOutOfLogsAndErrors:
    PASSWORD = "hunter2-secret"
    API_KEY = "api-key-secret"
    USERNAME = "svc-user-secret"

    def test_nothing_secret_is_logged_or_raised(self, caplog):
        smtp = MailSettings(
            uri="smtps://relay.example.com",
            from_address="bad address",
            username=self.USERNAME,
            password=self.PASSWORD,
        )
        mail_source = Source(smtp)
        credential = replace(KEY_ONE, value=self.API_KEY)
        geo_source = Source(replace(GOOD_GEO, credential=credential, uri="mapquest://x"))
        mail, geo = _mail(mail_source), _geo(geo_source)
        texts: list[str] = []

        with caplog.at_level(logging.DEBUG):
            with pytest.raises(MailNotConfiguredError) as rejected:
                mail.send(MESSAGE)
            texts.append(str(rejected.value))
            geo.reverse(1.0, 2.0)
            mail_source.error = geo_source.error = RuntimeError(f"cannot reach store as {self.USERNAME}")
            with pytest.raises(MailError) as unavailable:
                mail.send(MESSAGE)
            texts.append("".join(traceback.format_exception(unavailable.value)))
            geo.reverse(1.0, 2.0)
            mail_source.error = geo_source.error = None
            mail_source.value = replace(smtp, from_address="a@example.com")
            geo_source.value = replace(GOOD_GEO, credential=credential)
            geo.reverse(1.0, 2.0)

        everything = caplog.text + " ".join(texts) + " ".join(repr(r.args) for r in caplog.records)
        for secret in (self.PASSWORD, self.API_KEY, self.USERNAME):
            assert secret not in everything


class TestTransientAndUnexpectedFailures:
    """A lookup that did not answer is retried; an unexpected build error never escapes."""

    @staticmethod
    def _resolver(monkeypatch, fail_first: int):
        import socket

        calls = {"n": 0}

        def getaddrinfo(host, *args, **kwargs):
            calls["n"] += 1
            if calls["n"] <= fail_first:
                raise socket.gaierror("temporary failure")
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.5", 0))]

        monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
        return calls

    def test_an_unresolved_mail_relay_is_retried_after_the_delay(self, monkeypatch):
        calls = self._resolver(monkeypatch, fail_first=1)
        clock = FixedClock()
        relay = MailSettings(uri="smtp://relay.internal", secure=False, from_address="a@example.org")
        provider = _mail(Source(relay), clock=clock)

        with pytest.raises(MailError) as first:
            provider.send(MESSAGE)
        assert not isinstance(first.value, MailNotConfiguredError)
        assert first.value.kind is MailFailure.SETTINGS_UNAVAILABLE
        with pytest.raises(MailError):
            provider.send(MESSAGE)
        assert calls["n"] == 1  # remembered until the delay passes

        clock.advance(reloading.TRANSIENT_RETRY_SECONDS)
        assert provider._backend.resolve().backend is not None
        assert calls["n"] == 2

    def test_an_unresolved_geocoding_host_is_retried(self, monkeypatch):
        self._resolver(monkeypatch, fail_first=1)
        clock = FixedClock()
        # 10.0.0.5 is private, so the SSRF guard needs the allowlist to accept it.
        base = JasilSettings(network=NetworkSettings(ssrf_allowed_hosts=("geo.internal",)))
        provider = _geo(Source(GeocodingSettings(uri="nominatim://geo.internal")), base, clock=clock)

        assert provider.reverse(1.0, 2.0) is None
        assert provider.current_backend() is None
        assert provider.lookup(1.0, 2.0, max_wait_seconds=0).retry_at is not None
        clock.advance(reloading.TRANSIENT_RETRY_SECONDS)
        provider.reverse(1.0, 2.0)
        assert isinstance(provider.current_backend(), HttpGeocoding)

    def test_an_unexpected_build_error_is_cached_not_raised(self, monkeypatch):
        def boom(settings, *_args, **_kwargs):
            raise AttributeError("secret-value")

        monkeypatch.setattr(container, "_build_geocoding", boom)
        provider = _geo(Source(GeocodingSettings(uri="nominatim://geo.example.com")))

        assert provider.reverse(1.0, 2.0) is None
        assert provider.reverse(1.0, 2.0) is None
        assert provider.lookup(1.0, 2.0, max_wait_seconds=0) == GeocodingOutcome(None, None)


class TestWeather:
    """The same mechanism and failure policy as geocoding, through ``lookup``."""

    GOOD = WeatherSettings(uri="open-meteo://", api_key="key-one")
    TEN = datetime(2025, 12, 31, 10, tzinfo=UTC)

    @pytest.fixture(autouse=True)
    def answer(self, monkeypatch):
        """What every ``HttpWeather`` built here answers, so none reaches the real upstream."""
        answer = WeatherOutcome((), "open-meteo")
        self.asked = []

        def lookup(backend, latitude, longitude, start, end, *, max_wait_seconds, reservation_key=None):
            self.asked.append((latitude, longitude, start, end, max_wait_seconds, reservation_key))
            return answer

        monkeypatch.setattr(HttpWeather, "lookup", lookup)
        return answer

    def _provider(self, source, clock=None, state=None, base=None):
        clock = clock or FixedClock()
        return container._build_runtime_weather(base or JasilSettings(), state or MemoryState(clock), clock, source)

    def _ask(self, provider, **changes):
        query = {"latitude": 1.0, "longitude": 2.0, "start": self.TEN, "end": self.TEN, "max_wait_seconds": 0}
        return provider.lookup(**{**query, **changes})

    def test_the_platform_follows_the_source(self, tmp_path, answer):
        source = Source(self.GOOD)

        platform = container.build_platform(
            JasilSettings(data_dir=str(tmp_path)), sources=RuntimeSources(weather=source)
        )

        assert isinstance(platform.weather, WeatherProvider)
        assert source.calls == 0
        assert self._ask(platform.weather, reservation_key="job-1") is answer
        assert self.asked == [(1.0, 2.0, self.TEN, self.TEN, 0, "job-1")]

    def test_a_changed_key_rebuilds_on_the_same_budget(self):
        source = Source(self.GOOD)
        provider = self._provider(source)
        self._ask(provider)
        first = provider.current_backend()
        self._ask(provider)
        assert provider.current_backend() is first

        source.value = replace(self.GOOD, api_key="key-two")
        self._ask(provider)
        rebuilt = provider.current_backend()

        assert rebuilt._api_key == "key-two"
        assert (rebuilt._state, rebuilt._gate_key) == (first._state, first._gate_key)

    def test_the_last_good_backend_answers_while_the_source_fails(self, answer):
        source = Source(self.GOOD)
        provider = self._provider(source)
        self._ask(provider)

        source.error = RuntimeError("db down")

        assert self._ask(provider) is answer

    def test_a_source_that_never_worked_says_when_to_retry(self):
        clock = FixedClock()
        source = Source(self.GOOD)
        source.error = RuntimeError("db down")

        outcome = self._ask(self._provider(source, clock))

        assert outcome == WeatherOutcome(retry_at=clock.now() + timedelta(seconds=reloading.TRANSIENT_RETRY_SECONDS))

    def test_a_host_that_does_not_resolve_is_tried_again(self, monkeypatch, answer):
        clock = FixedClock()
        reachable = []

        def resolve(host, *args, **kwargs):
            if not reachable:
                raise socket.gaierror("no such host")
            return [(2, 1, 6, "", ("93.184.216.34", 0))]

        monkeypatch.setattr("jasil._core.network.socket.getaddrinfo", resolve)
        provider = self._provider(Source(WeatherSettings(uri="open-meteo://meteo.test")), clock)

        assert self._ask(provider).retry_at == clock.now() + timedelta(seconds=reloading.TRANSIENT_RETRY_SECONDS)

        reachable.append(True)
        clock.advance(reloading.TRANSIENT_RETRY_SECONDS)
        assert self._ask(provider) is answer

    def test_the_platforms_allowlist_applies(self, answer):
        source = Source(WeatherSettings(uri="open-meteo+http://10.0.0.5"))
        allowed = JasilSettings(network=NetworkSettings(ssrf_allowed_hosts=("10.0.0.5",)))

        assert self._ask(self._provider(source, base=allowed)) is answer
        assert self._ask(self._provider(source)) == WeatherOutcome()

    @pytest.mark.parametrize("uri", [None, "accuweather://"], ids=["unset", "rejected"])
    def test_unset_or_rejected_settings_are_a_final_nothing(self, uri):
        provider = self._provider(Source(WeatherSettings(uri=uri)))

        assert self._ask(provider) == WeatherOutcome()
        assert isinstance(provider.current_backend(), NullWeather)

    def test_a_build_that_fails_is_a_final_nothing(self, monkeypatch):
        def boom(*args, **kwargs):
            raise RuntimeError("bug")

        monkeypatch.setattr(container, "_build_weather", boom)

        assert self._ask(self._provider(Source(self.GOOD))) == WeatherOutcome()

    @pytest.mark.parametrize("broken", [True, False])
    def test_a_bad_query_raises_whatever_the_source_does(self, broken):
        source = Source(self.GOOD)
        source.error = RuntimeError("db down") if broken else None

        with pytest.raises(ValueError, match="before"):
            self._ask(self._provider(source), end=self.TEN - timedelta(hours=1))
