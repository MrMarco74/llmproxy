"""Auswahl der CPU-/Mainboard-Sensoren aus LibreHardwareMonitor (reine Logik,
ohne LHM/pythonnet). Die Rohwerte entsprechen dem, was _LhmReader auf gpuhost
liefert (gemessen 2026-09-11, i7-8700K auf ASUS ROG STRIX Z370-F)."""

import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "gpu_agent", Path(__file__).resolve().parents[2] / "gpu-agent" / "gpu-agent.py"
)
ga = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ga)

GPUHOST = [
    ("SuperIO", "Control", "Fan #2", 36.5),
    ("SuperIO", "Temperature", "CPU Core", 40.0),
    ("SuperIO", "Fan", "Fan #1", 437.6),
    ("SuperIO", "Fan", "Fan #2", 703.9),
    ("SuperIO", "Fan", "Fan #3", 0.0),
    ("SuperIO", "Fan", "Fan #6", 2184.5),
    ("Cpu", "Temperature", "Core Max", 46.0),
    ("Cpu", "Temperature", "CPU Core #1", 33.0),
    ("Cpu", "Temperature", "CPU Package", 45.7),
]


def test_cpu_temperature_is_package():
    assert ga.select_sensors(GPUHOST)["cpu_temp_c"] == 45.7


def test_core_max_when_no_package_sensor():
    readings = [r for r in GPUHOST if r[2] != "CPU Package"]
    assert ga.select_sensors(readings)["cpu_temp_c"] == 46.0


def test_superio_cpu_core_is_not_taken_for_cpu():
    """Die SuperIO-"CPU Core"-Temperatur ist ein Board-Fühler neben dem
    Sockel, nicht der Sensor in der CPU."""
    readings = [r for r in GPUHOST if r[0] != "Cpu"]
    assert ga.select_sensors(readings)["cpu_temp_c"] is None


def test_only_running_fans_listed():
    assert ga.select_sensors(GPUHOST)["fans"] == [
        {"name": "Fan #1", "rpm": 438}, {"name": "Fan #2", "rpm": 704}, {"name": "Fan #6", "rpm": 2184}]


def test_cpu_fan_rpm_from_configured_header():
    assert ga.select_sensors(GPUHOST, "Fan #2")["cpu_fan_rpm"] == 704
    assert ga.select_sensors(GPUHOST)["cpu_fan_rpm"] is None


def test_stopped_cpu_fan_stays_visible():
    s = ga.select_sensors(GPUHOST, "Fan #3")
    assert s["cpu_fan_rpm"] == 0
    assert {"name": "Fan #3", "rpm": 0} in s["fans"]


def test_missing_values_are_skipped():
    s = ga.select_sensors([("Cpu", "Temperature", "CPU Package", None), ("SuperIO", "Fan", "Fan #1", None)])
    assert s == {"cpu_temp_c": None, "fans": [], "cpu_fan_rpm": None}


# --- Linux: Lüfter aus hwmon ------------------------------------------------

def _hwmon(tmp_path, chips):
    for i, (name, files) in enumerate(chips.items()):
        d = tmp_path / f"hwmon{i}"
        d.mkdir()
        (d / "name").write_text(name + "\n")
        for fname, content in files.items():
            (d / fname).write_text(content)
    return str(tmp_path)


def test_hwmon_fans_named_like_lhm(tmp_path):
    root = _hwmon(tmp_path, {"nct6793": {"fan1_input": "437\n", "fan2_input": "704\n", "fan3_input": "0\n"}})
    fans = ga.select_sensors(ga.read_hwmon_fans(root), "Fan #2")
    assert fans["fans"] == [{"name": "Fan #1", "rpm": 437}, {"name": "Fan #2", "rpm": 704}]
    assert fans["cpu_fan_rpm"] == 704


def test_hwmon_label_wins_and_unreadable_fan_is_skipped(tmp_path):
    root = _hwmon(tmp_path, {
        "asus": {"fan1_input": "900\n", "fan1_label": "cpu_fan\n"},
        "nct6793": {"fan2_input": "not-a-number\n", "temp1_input": "40000\n"},
    })
    assert ga.read_hwmon_fans(root) == [("SuperIO", "Fan", "cpu_fan", 900.0)]


def test_hwmon_without_fan_chip_is_empty(tmp_path):
    assert ga.read_hwmon_fans(_hwmon(tmp_path, {"coretemp": {"temp1_input": "50000\n"}})) == []
    assert ga.read_hwmon_fans(str(tmp_path / "missing")) == []
