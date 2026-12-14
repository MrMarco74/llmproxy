"""Lüfterkurve des gpu-agent (reine Logik, ohne NVML/GPU)."""

import importlib.util
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location(
    "gpu_agent", Path(__file__).resolve().parents[2] / "gpu-agent" / "gpu-agent.py"
)
ga = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ga)

CURVE = ga.parse_fan_curve("60:65,50:40,75:100,68:85")


def test_parse_sorts_points():
    assert CURVE == [(50, 40), (60, 65), (68, 85), (75, 100)]


def test_parse_rejects_garbage():
    with pytest.raises(ValueError):
        ga.parse_fan_curve("50-40")


def test_target_interpolates_between_points():
    assert ga.fan_target(CURVE, 55) == pytest.approx(52.5)
    assert ga.fan_target(CURVE, 64) == pytest.approx(75)


def test_target_clamps_to_last_point_and_nvidia_minimum():
    assert ga.fan_target(CURVE, 90) == 100
    assert ga.fan_target(ga.parse_fan_curve("40:10,60:50"), 40) == ga.FAN_MIN_PCT


def test_below_curve_hands_back_to_driver():
    assert ga.fan_decision(CURVE, 45, manual=False) == (False, None)


def test_throttle_profile_sets_power_limit_and_clock_cap(monkeypatch):
    monkeypatch.setattr(ga, "GPU_POWER_LIMIT_W", "300")
    monkeypatch.setattr(ga, "GPU_MAX_CLOCK_MHZ", "1800")
    assert ga.gpu_limit_commands(gaming=False, default_power_w=None) == [
        ["-pl", "300"], ["-lgc", "0,1800"],
    ]


def test_gaming_profile_restores_driver_defaults(monkeypatch):
    monkeypatch.setattr(ga, "GPU_POWER_LIMIT_W", "300")
    monkeypatch.setattr(ga, "GPU_MAX_CLOCK_MHZ", "1800")
    assert ga.gpu_limit_commands(gaming=True, default_power_w="390") == [
        ["-pl", "390"], ["-rgc"],
    ]


def test_no_limits_configured_means_no_commands(monkeypatch):
    monkeypatch.setattr(ga, "GPU_POWER_LIMIT_W", "")
    monkeypatch.setattr(ga, "GPU_MAX_CLOCK_MHZ", "")
    assert ga.gpu_limit_commands(gaming=False, default_power_w=None) == []
    assert ga.gpu_limit_commands(gaming=True, default_power_w="390") == []


def test_leaving_gaming_mode_restarts_ollama_via_scheduled_task(monkeypatch):
    import subprocess

    calls = []
    monkeypatch.setattr(subprocess, "run", lambda cmd, **kw: calls.append(cmd))
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: pytest.fail("Ollama direkt gestartet"))
    ga._toggle_windows_services(stop=False)
    assert calls == [["schtasks", "/Run", "/TN", "OllamaServe"]]


def test_hysteresis_keeps_manual_just_below_first_point():
    assert ga.fan_decision(CURVE, 48, manual=True) == (True, 40)
    assert ga.fan_decision(CURVE, 48, manual=False) == (False, None)
    assert ga.fan_decision(CURVE, 46, manual=True) == (False, None)
