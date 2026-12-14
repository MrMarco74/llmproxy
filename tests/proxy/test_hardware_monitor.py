"""Hardware-Poller und Wake-on-LAN.

Zwei Produktionsbefunde aus 14 Tagen:
* 33.620 `thermal_warning`-Notifications -- `_poll_hardware` pollt alle 2s und
  meldete bei >=80 Grad C *jeden* Durchlauf, ohne Cooldown oder Hysterese.
  Notification-Tabelle und Glocke im Dashboard waren damit wertlos.
* gpuhost soll nachts schlafen. WOL wurde aber zu jeder Stunde ausgeloest, sobald
  irgendein Client auf den schlafenden Host traf (nachts u.a. ein Cron-Container).
"""
import datetime

import pytest


@pytest.fixture
def thermal_env(llmproxy_module):
    llmproxy = llmproxy_module
    old_cfg = llmproxy._notify_cfg
    llmproxy._notify_cfg = {"events": {"thermal_warning": True}}
    llmproxy._thermal_state.clear()
    llmproxy._db().execute("DELETE FROM notifications WHERE event='thermal_warning'")
    llmproxy._db().commit()
    try:
        yield llmproxy
    finally:
        llmproxy._notify_cfg = old_cfg
        llmproxy._thermal_state.clear()


def _thermal_count(llmproxy):
    return llmproxy._db().execute(
        "SELECT COUNT(*) FROM notifications WHERE event='thermal_warning'").fetchone()[0]


async def test_warns_once_when_gpu_gets_hot(thermal_env):
    llmproxy = thermal_env
    await llmproxy._check_thermal([{"index": 0, "temp_c": 82.0}])
    assert _thermal_count(llmproxy) == 1


async def test_does_not_repeat_warning_while_still_hot(thermal_env):
    llmproxy = thermal_env
    for _ in range(10):
        await llmproxy._check_thermal([{"index": 0, "temp_c": 82.0}])
    assert _thermal_count(llmproxy) == 1, "Cooldown fehlt — das war der 33k-Spam"


async def test_warns_again_after_cooling_down_and_reheating(thermal_env):
    llmproxy = thermal_env
    await llmproxy._check_thermal([{"index": 0, "temp_c": 82.0}])
    await llmproxy._check_thermal([{"index": 0, "temp_c": 60.0}])   # abgekühlt -> Hysterese
    await llmproxy._check_thermal([{"index": 0, "temp_c": 83.0}])
    assert _thermal_count(llmproxy) == 2


async def test_small_dip_does_not_rearm_the_warning(thermal_env):
    """79 Grad C ist noch kein Entwarnungssignal — sonst flattert die Meldung
    bei einer Temperatur, die um die Schwelle pendelt."""
    llmproxy = thermal_env
    await llmproxy._check_thermal([{"index": 0, "temp_c": 82.0}])
    await llmproxy._check_thermal([{"index": 0, "temp_c": 79.0}])
    await llmproxy._check_thermal([{"index": 0, "temp_c": 82.0}])
    assert _thermal_count(llmproxy) == 1


async def test_tracks_gpus_independently(thermal_env):
    llmproxy = thermal_env
    await llmproxy._check_thermal([{"index": 0, "temp_c": 82.0}, {"index": 1, "temp_c": 85.0}])
    assert _thermal_count(llmproxy) == 2


async def test_ignores_missing_temperature(thermal_env):
    llmproxy = thermal_env
    await llmproxy._check_thermal([{"index": 0}])
    assert _thermal_count(llmproxy) == 0


# ── Wake-on-LAN Nachtruhe ────────────────────────────────────────────────────

@pytest.fixture
def wol_env(llmproxy_module):
    llmproxy = llmproxy_module
    old_cfg = llmproxy._wol_cfg
    llmproxy._wol_cfg = {"enabled": True, "mac": "18:31:BF:B6:18:F1",
                         "broadcast": "192.168.10.255", "port": 9, "cooldown_s": 300,
                         "quiet_hours": {"start": "01:00", "end": "07:00"}}
    llmproxy._last_wol_sent = 0.0
    try:
        yield llmproxy
    finally:
        llmproxy._wol_cfg = old_cfg
        llmproxy._last_wol_sent = 0.0


def _local(llmproxy, hour, minute=0):
    return datetime.datetime(2026, 9, 13, hour, minute, tzinfo=llmproxy.LOCAL_TZ)


def test_quiet_hours_cover_the_night(wol_env):
    llmproxy = wol_env
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 1, 0)) is True
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 3, 30)) is True
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 6, 59)) is True


def test_quiet_hours_end_is_exclusive(wol_env):
    llmproxy = wol_env
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 7, 0)) is False
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 12, 0)) is False
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 0, 59)) is False


def test_quiet_hours_can_be_disabled(wol_env):
    llmproxy = wol_env
    llmproxy._wol_cfg = {**llmproxy._wol_cfg, "quiet_hours": {}}
    assert llmproxy._in_wol_quiet_hours(_local(llmproxy, 3, 0)) is False


async def test_no_magic_packet_during_quiet_hours(wol_env, monkeypatch):
    llmproxy = wol_env
    sent = []
    monkeypatch.setattr(llmproxy, "_send_wol_packet", lambda: sent.append(1) or True)
    monkeypatch.setattr(llmproxy, "_in_wol_quiet_hours", lambda dt=None: True)

    await llmproxy._maybe_wake_gpuhost("test")

    assert sent == [], "gpuhost soll nachts schlafen"


async def test_magic_packet_outside_quiet_hours(wol_env, monkeypatch):
    llmproxy = wol_env
    sent = []
    monkeypatch.setattr(llmproxy, "_send_wol_packet", lambda: sent.append(1) or True)
    monkeypatch.setattr(llmproxy, "_in_wol_quiet_hours", lambda dt=None: False)

    await llmproxy._maybe_wake_gpuhost("test")

    assert sent == [1]
