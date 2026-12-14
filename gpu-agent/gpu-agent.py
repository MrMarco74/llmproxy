#!/usr/bin/env python3
"""
gpu-agent — schlanker Stats-Endpoint für den GPU-Host.

Kapselt die Host-Checks, die llmproxy früher lokal ausgeführt hat (GPU/CPU/RAM
via nvidia-smi/psutil, Gaming-Mode via `pgrep steam`), als JSON-HTTP-Endpoint.
Läuft auf dem GPU-Host selbst (Port 11436), damit der auf dem Proxy-Host
laufende llmproxy diese Werte per Netzwerk-Poll abrufen kann — Hardware-Monitor
und Gaming-Mode bleiben so funktionsfähig, obwohl der Proxy nicht auf dem
GPU-Host läuft.

GET /status → {"hw": {...gleiche Felder wie llmproxy._hw_stats...}, "gaming_mode": bool}

ComfyUI-Lebenszyklus (von llmproxy gesteuert, siehe _comfy_ensure_running dort):
GET  /comfyui/status → {"running": bool, "ready": bool, "pids": [...]}
POST /comfyui/start  → startet ComfyUI (nur loopback + GPU_AGENT_CONTROL_ALLOW)
POST /comfyui/stop   → beendet ComfyUI komplett, damit das ganze VRAM frei wird
"""

import asyncio
import glob
import os
import platform
import re
import time
import urllib.request

import psutil
import uvicorn
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel

LISTEN_PORT = 11436
POLL_INTERVAL_HW = 2
POLL_INTERVAL_GAMING = 10

# gpuhost was Windows for a while (host_meta.connection=winrm in labcontrol) and
# is Linux again; the Windows paths stay for that case. No
# systemctl/pgrep on Windows. Windows process names for the services this agent
# stops/starts during gaming mode; only Ollama is deployed on gpuhost so far
# (no ComfyUI/whisper yet, unlike the Linux GAMING_SERVICES below).
IS_WINDOWS = platform.system() == "Windows"
WIN_GAMING_PROCESSES = ["ollama app.exe", "ollama.exe"]

# Dienstname des LLM-Servers fuer den Gaming-Mode (Linux/systemctl). Standard
# ollama; mit llama-swap als Upstream (llmproxy config/upstream.yaml type: llama)
# per Env GPU_AGENT_LLM_SERVICE=llama-swap umstellen.
LLM_SERVICE = os.environ.get("GPU_AGENT_LLM_SERVICE", "ollama").strip() or "ollama"

# ComfyUI wird bei Bedarf von llmproxy gestartet und nach Leerlauf wieder
# beendet (nur ein Prozess-Ende gibt das VRAM komplett frei, ComfyUIs /free
# lässt den CUDA-Kontext stehen). Auf gpuhost startet der vorhandene Scheduled
# Task "StartComfyUI" (run_comfyui.bat) ComfyUI als Desktop-User statt als
# Kind dieses LocalSystem-Dienstes - Caches/Outputs bleiben so beim User.
# Setzt wie der OllamaServe-Task einen angemeldeten User voraus.
COMFYUI_DIR        = os.environ.get("COMFYUI_DIR", r"C:\Users\webma\ComfyUI" if IS_WINDOWS else "/opt/ComfyUI")
COMFYUI_URL        = os.environ.get("COMFYUI_URL", "http://127.0.0.1:8188")
COMFYUI_START_TASK = os.environ.get("COMFYUI_START_TASK", "StartComfyUI")
# Ollama nach dem Gaming-Mode ebenfalls per Scheduled Task (gpuhost-baseline.yml)
# statt als Kind dieses LocalSystem-Dienstes: nur der Task läuft in der
# Desktop-Session des Users und mit dem Wrapper, der OLLAMA_HOST=0.0.0.0 und
# die Tuning-Variablen setzt - ein direkt gestartetes "ollama app.exe" hörte
# nur auf 127.0.0.1 und wäre für llmproxy unerreichbar.
OLLAMA_START_TASK  = os.environ.get("OLLAMA_START_TASK", "OllamaServe")
# Start/Stop sind privilegiert: wer :11436 erreicht, könnte sonst laufende
# Renders abschießen oder die GPU belegen. Erlaubt sind nur loopback und die
# hier gelisteten IPs (der llmproxy-Host), per NSSM-Env gesetzt.
CONTROL_ALLOW = {"127.0.0.1", "::1"} | {
    ip.strip() for ip in os.environ.get("GPU_AGENT_CONTROL_ALLOW", "").split(",") if ip.strip()
}

# CPU-Temperatur und Mainboard-Lüfter. Windows: psutil kennt dort keine
# Sensoren, LibreHardwareMonitorLib (per pythonnet, Treiber PawnIO) liest den
# Temperatursensor der CPU und den SuperIO-Chip des Boards - beides legt
# gpu-agent-gpuhost.yml nach LHM_DIR. Fehlt es, bleiben die Felder leer.
# Linux: die Lüfter kommen aus hwmon (fan*_input, beim Z370-F vom Kernelmodul
# nct6775, das svc_gpu_agent lädt), die CPU-Temperatur aus psutil/coretemp.
LHM_DIR = os.environ.get("LHM_DIR", r"C:\ProgramData\gpu-agent\lhm")
HWMON_DIR = os.environ.get("HWMON_DIR", "/sys/class/hwmon")
# Welcher Lüfter ("Fan #2") am CPU_FAN-Header hängt - weder LHM noch hwmon
# kennen die Header-Beschriftung des Boards. Leer = CPU-Karte ohne Lüfterwert.
# LHM_CPU_FAN bleibt als alter Name gültig.
CPU_FAN = (os.environ.get("CPU_FAN") or os.environ.get("LHM_CPU_FAN") or "").strip()

app = FastAPI()

class GamingOverrideRequest(BaseModel):
    override: str  # "auto", "on", "off"

_hw_stats: dict = {}
_gaming_mode: bool = False
_gaming_override: str = "auto"


def _toggle_windows_services(stop: bool) -> None:
    """Windows has no systemctl -- terminate the processes directly, relaunch
    Ollama via its scheduled task (OLLAMA_START_TASK).
    Only Ollama runs on gpuhost so far (no ComfyUI/whisper there yet); killing
    "ollama.exe" also takes down any in-flight request, same tradeoff the
    Linux `systemctl stop` path already makes.
    """
    if stop:
        for proc in psutil.process_iter(["name"]):
            if proc.info["name"] and proc.info["name"].lower() in (n.lower() for n in WIN_GAMING_PROCESSES):
                try:
                    proc.terminate()
                except psutil.Error:
                    pass
        # ComfyUI wird nicht wieder mitgestartet - das macht llmproxy bei Bedarf.
        _kill_comfyui()
    else:
        import subprocess

        # Siehe OLLAMA_START_TASK: nicht direkt starten, sondern den Task.
        try:
            subprocess.run(["schtasks", "/Run", "/TN", OLLAMA_START_TASK], capture_output=True)
        except OSError:
            pass


async def _poll_gaming_mode():
    global _gaming_mode, _gaming_override
    prev_mode = False
    # Getrennt von prev_mode: das GPU-Profil muss beim allerersten Durchlauf
    # gesetzt werden, das Dienste-Umschalten darunter aber nicht (sonst würde
    # auf Windows ein zweites "ollama app.exe" gestartet).
    prev_profile = None
    while True:
        try:
            if _gaming_override == "on":
                current_mode = True
            elif _gaming_override == "off":
                current_mode = False
            elif IS_WINDOWS:
                # No pgrep on Windows -- psutil.process_iter is the portable
                # equivalent. Case-insensitive since Windows process names
                # aren't.
                current_mode = any(
                    p.info["name"] and p.info["name"].lower() == "steam.exe"
                    for p in psutil.process_iter(["name"])
                )
            else:
                proc = await asyncio.create_subprocess_exec(
                    "pgrep", "-x", "steam",
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                await proc.wait()
                current_mode = (proc.returncode == 0)

            if current_mode != prev_profile:
                # Gaming: volle Leistung; Ollama/ComfyUI: gedrosselt (GPU_* Env).
                await asyncio.to_thread(_set_gpu_profile, current_mode)
                prev_profile = current_mode

            if current_mode != prev_mode:
                if IS_WINDOWS:
                    _toggle_windows_services(stop=current_mode)
                elif current_mode:
                    # Gaming mode turned on, stop services
                    await asyncio.create_subprocess_exec(
                        "systemctl", "stop", LLM_SERVICE, "comfyui", "whisper",
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.DEVNULL,
                    )
                else:
                    # Gaming mode turned off, start services
                    await asyncio.create_subprocess_exec(
                        "systemctl", "start", LLM_SERVICE, "comfyui", "whisper",
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.DEVNULL,
                    )
                prev_mode = current_mode

            _gaming_mode = current_mode
        except Exception:
            pass
        await asyncio.sleep(POLL_INTERVAL_GAMING)


def select_sensors(readings, cpu_fan: str = "") -> dict:
    """Aus den Rohwerten (hardware_type, sensor_type, name, value), wie
    _LhmReader sie liefert: CPU-Temperatur ("CPU Package", sonst "Core Max"),
    die laufenden Lüfter in U/min und die Drehzahl des CPU-Lüfters."""
    package = core_max = None
    fans = []
    for hw_type, s_type, name, value in readings:
        if value is None:
            continue
        if hw_type == "Cpu" and s_type == "Temperature":
            if name == "CPU Package":
                package = value
            elif name == "Core Max":
                core_max = value
        elif s_type == "Fan" and (value > 0 or name == cpu_fan):
            # Stehende Header weglassen; der CPU-Lüfter bleibt auch bei 0
            # sichtbar - ein stehender CPU-Lüfter ist gerade die Nachricht.
            fans.append({"name": name, "rpm": round(value)})
    temp = package if package is not None else core_max
    return {
        "cpu_temp_c": round(temp, 1) if temp is not None else None,
        "fans": fans,
        "cpu_fan_rpm": next((f["rpm"] for f in fans if f["name"] == cpu_fan), None) if cpu_fan else None,
    }


class _LhmReader:
    """Hält einen offenen LHM-Computer (Öffnen lädt den Treiber und dauert).
    read() läuft per asyncio.to_thread, nie parallel. Scheitert das Laden,
    bleibt der Grund in `error` und /status meldet ihn."""

    def __init__(self, lhm_dir: str):
        self.lhm_dir = lhm_dir
        self.computer = None
        self.error: str | None = None

    def _open(self):
        import sys
        sys.path.append(self.lhm_dir)
        from pythonnet import load
        load("netfx")
        import clr
        clr.AddReference(os.path.join(self.lhm_dir, "LibreHardwareMonitorLib.dll"))
        from LibreHardwareMonitor.Hardware import Computer
        c = Computer()
        c.IsCpuEnabled = True
        c.IsMotherboardEnabled = True
        c.Open()
        self.computer = c

    def read(self) -> list[tuple]:
        if self.error:
            return []
        try:
            if self.computer is None:
                self._open()
            out = []

            def walk(hw):
                hw.Update()
                for s in hw.Sensors:
                    out.append((str(hw.HardwareType), str(s.SensorType), str(s.Name),
                                None if s.Value is None else float(s.Value)))
                for sub in hw.SubHardware:   # SuperIO-Chip mit den Lüftern
                    walk(sub)

            for hw in self.computer.Hardware:
                walk(hw)
            return out
        except Exception as e:
            self.error = f"{type(e).__name__}: {e}"
            return []


def read_hwmon_fans(root: str = HWMON_DIR) -> list[tuple]:
    """Lüfter aus /sys/class/hwmon als Rohwerte im selben Format wie _LhmReader.
    Benannt wie LHM ("Fan #N" nach fanN_input), damit CPU_FAN auf beiden
    Plattformen gleich lautet; ein fanN_label des Treibers (z. B. asus-wmi)
    hat Vorrang. Defekte/nicht lesbare Einträge werden übersprungen."""
    out = []
    for path in sorted(glob.glob(os.path.join(root, "*", "fan[0-9]*_input"))):
        m = re.search(r"fan(\d+)_input$", path)
        if not m:
            continue
        try:
            with open(path) as f:
                rpm = float(f.read().strip())
        except (OSError, ValueError):
            continue    # EIO, wenn der Chip den Lüfter nicht auslesen kann
        name = f"Fan #{m.group(1)}"
        try:
            with open(path.replace("_input", "_label")) as f:
                name = f.read().strip() or name
        except OSError:
            pass
        out.append(("SuperIO", "Fan", name, rpm))
    return out


_lhm = (_LhmReader(LHM_DIR)
        if IS_WINDOWS and os.path.exists(os.path.join(LHM_DIR, "LibreHardwareMonitorLib.dll"))
        else None)


async def _poll_hardware():
    global _hw_stats
    while True:
        try:
            cpu = psutil.cpu_percent(interval=None)
            vm = psutil.virtual_memory()
            gpus = []
            try:
                proc = await asyncio.create_subprocess_exec(
                    "nvidia-smi",
                    "--query-gpu=index,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw,power.limit,power.default_limit,fan.speed",
                    "--format=csv,noheader,nounits",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                stdout, _ = await proc.communicate()
                for line in stdout.decode().strip().splitlines():
                    parts = [p.strip() for p in line.split(",")]
                    if len(parts) >= 5:
                        gpus.append({
                            "index":     int(parts[0]),
                            "load_pct":  float(parts[1]),
                            "ram_used":  int(parts[2]),
                            "ram_total": int(parts[3]),
                            "temp_c":    float(parts[4]),
                            "power_w":       float(parts[5]) if len(parts) > 5 and parts[5].replace('.', '', 1).isdigit() else None,
                            "power_limit":   float(parts[6]) if len(parts) > 6 and parts[6].replace('.', '', 1).isdigit() else None,
                            "power_default": float(parts[7]) if len(parts) > 7 and parts[7].replace('.', '', 1).isdigit() else None,
                            # Lüfter in % der Maximaldrehzahl; "[N/A]" bei Karten ohne Lüftersensor
                            "fan_pct":       float(parts[8]) if len(parts) > 8 and parts[8].replace('.', '', 1).isdigit() else None,
                        })
            except Exception:
                pass

            cpu_temp_c = None
            sys_temps = []
            nvme_temps = []
            try:
                sensors = psutil.sensors_temperatures()
                for entry in sensors.get("coretemp", []):
                    if "package" in entry.label.lower():
                        cpu_temp_c = entry.current
                        break
                if cpu_temp_c is None:
                    for entry in sensors.get("k10temp", []):
                        if entry.label.lower() in ("tdie", "tccd1", "tctl"):
                            cpu_temp_c = entry.current
                            break
                for entry in sensors.get("acpitz", []):
                    sys_temps.append(round(entry.current, 1))
                seen_nvme = set()
                for entry in sensors.get("nvme", []):
                    if entry.label == "Composite":
                        t = round(entry.current, 1)
                        if t not in seen_nvme:
                            nvme_temps.append(t)
                            seen_nvme.add(t)
            except Exception:
                pass

            lhm = {}
            if _lhm is not None:
                lhm = select_sensors(await asyncio.to_thread(_lhm.read), CPU_FAN)
                if cpu_temp_c is None:
                    cpu_temp_c = lhm.get("cpu_temp_c")
            elif not IS_WINDOWS:
                lhm = select_sensors(await asyncio.to_thread(read_hwmon_fans), CPU_FAN)

            _hw_stats = {
                "cpu_pct":    cpu,
                "cpu_temp_c": round(cpu_temp_c, 1) if cpu_temp_c is not None else None,
                "cpu_fan_rpm": lhm.get("cpu_fan_rpm"),
                "fans":       lhm.get("fans", []),
                "ram_used":   vm.used // (1024 * 1024),
                "ram_total":  vm.total // (1024 * 1024),
                "ram_pct":    vm.percent,
                "gpus":       gpus,
                "sys_temps":  sys_temps,
                "nvme_temps": nvme_temps,
                "ts":         time.time(),
            }
        except Exception:
            pass
        await asyncio.sleep(POLL_INTERVAL_HW)


# --- Kühlung --------------------------------------------------------------
# Opt-in per Env (auf gpuhost per NSSM gesetzt, siehe gpu-agent-gpuhost.yml) -
# ohne die Variablen bleibt alles beim Treiber-Default, Linux-Hosts sind
# also unberührt. Der Agent läuft als LocalSystem-Dienst und hat damit die
# Adminrechte, die nvidia-smi -pl/-lgc und das Setzen der Lüfter brauchen.
GPU_POWER_LIMIT_W = os.environ.get("GPU_POWER_LIMIT_W", "").strip()
GPU_MAX_CLOCK_MHZ = os.environ.get("GPU_MAX_CLOCK_MHZ", "").strip()
# "temp:pct,temp:pct,..." - unterhalb des ersten Punkts übernimmt wieder die
# Treiberkurve (inkl. 0 RPM), dazwischen wird linear interpoliert.
GPU_FAN_CURVE = os.environ.get("GPU_FAN_CURVE", "").strip()
POLL_INTERVAL_FAN = 3
FAN_MIN_PCT = 30            # NVIDIA-Karten nehmen manuell nichts unter 30 %
FAN_AUTO_HYSTERESIS_C = 3   # erst so weit unter dem ersten Kurvenpunkt zurück auf Treiberautomatik
FAN_MIN_STEP_PCT = 2        # kleinere Änderungen nicht an den Treiber schicken

# profile: "drossel" (Ollama/ComfyUI, GPU_* Limits aktiv) oder "gaming"
# (Treiber-Defaults, volle Leistung) - folgt dem Gaming-Mode.
_cooling: dict = {"profile": None, "limits": [], "fan": {}}
_fan_task: asyncio.Task | None = None


def parse_fan_curve(spec: str) -> list[tuple[float, float]]:
    points = []
    for part in spec.split(","):
        temp, pct = part.split(":")
        points.append((float(temp), float(pct)))
    if not points:
        raise ValueError("leere Lüfterkurve")
    return sorted(points)


def fan_target(curve: list[tuple[float, float]], temp: float) -> float:
    if temp <= curve[0][0]:
        pct = curve[0][1]
    elif temp >= curve[-1][0]:
        pct = curve[-1][1]
    else:
        for (t0, p0), (t1, p1) in zip(curve, curve[1:]):
            if t0 <= temp <= t1:
                pct = p0 + (p1 - p0) * (temp - t0) / (t1 - t0)
                break
    return max(FAN_MIN_PCT, min(100.0, pct))


def fan_decision(curve: list[tuple[float, float]], temp: float, manual: bool) -> tuple[bool, float | None]:
    """(manuell?, Ziel-%) - None heißt Treiberautomatik. Hysterese verhindert
    Flattern zwischen 0 RPM und 30 % direkt am ersten Kurvenpunkt."""
    first = curve[0][0]
    threshold = first - FAN_AUTO_HYSTERESIS_C if manual else first
    if temp < threshold:
        return False, None
    return True, fan_target(curve, temp)


def _run_nvidia_smi(*args: str) -> str:
    import subprocess
    r = subprocess.run(["nvidia-smi", *args], capture_output=True, text=True)
    return f"rc={r.returncode} {(r.stdout + r.stderr).strip()}"


def gpu_limit_commands(gaming: bool, default_power_w: str | None) -> list[list[str]]:
    """nvidia-smi-Aufrufe fürs Profil: beim Gaming zurück auf die
    Treiber-Defaults (volle Leistung), sonst die GPU_* Limits."""
    cmds = []
    if GPU_POWER_LIMIT_W:
        target = default_power_w if gaming else GPU_POWER_LIMIT_W
        if target:
            cmds.append(["-pl", target])
    if GPU_MAX_CLOCK_MHZ:
        cmds.append(["-rgc"] if gaming else ["-lgc", f"0,{GPU_MAX_CLOCK_MHZ}"])
    return cmds


def _default_power_limit() -> str | None:
    import subprocess
    r = subprocess.run(
        ["nvidia-smi", "--query-gpu=power.default_limit", "--format=csv,noheader,nounits"],
        capture_output=True, text=True,
    )
    value = r.stdout.strip().splitlines()[0].strip() if r.returncode == 0 and r.stdout.strip() else ""
    return value if value.replace(".", "", 1).isdigit() else None


def _set_gpu_profile(gaming: bool) -> None:
    default = _default_power_limit() if gaming and GPU_POWER_LIMIT_W else None
    results = [_run_nvidia_smi(*cmd) for cmd in gpu_limit_commands(gaming, default)]
    _cooling.update(profile="gaming" if gaming else "drossel", limits=results)


async def _fan_control_loop(curve: list[tuple[float, float]]) -> None:
    import pynvml
    try:
        pynvml.nvmlInit()
        gpus = []
        for i in range(pynvml.nvmlDeviceGetCount()):
            h = pynvml.nvmlDeviceGetHandleByIndex(i)
            gpus.append((i, h, pynvml.nvmlDeviceGetNumFans(h)))
    except pynvml.NVMLError as e:
        _cooling["fan"] = {"error": f"NVML init: {e}"}
        return
    state = {i: {"manual": False, "target": None} for i, _, _ in gpus}
    try:
        while True:
            for i, h, n_fans in gpus:
                s = state[i]
                temp = None
                try:
                    temp = pynvml.nvmlDeviceGetTemperature(h, pynvml.NVML_TEMPERATURE_GPU)
                    manual, target = fan_decision(curve, temp, s["manual"])
                    if not manual and s["manual"]:
                        for f in range(n_fans):
                            pynvml.nvmlDeviceSetDefaultFanSpeed_v2(h, f)
                        s.update(manual=False, target=None)
                    elif manual and (not s["manual"] or abs(target - s["target"]) >= FAN_MIN_STEP_PCT):
                        for f in range(n_fans):
                            pynvml.nvmlDeviceSetFanSpeed_v2(h, f, int(round(target)))
                        s.update(manual=True, target=target)
                    s.pop("error", None)
                except pynvml.NVMLError as e:
                    s["error"] = str(e)
                s["temp_c"] = temp
            _cooling["fan"] = {str(i): dict(s) for i, s in state.items()}
            await asyncio.sleep(POLL_INTERVAL_FAN)
    finally:
        # Nie mit festgenagelter Drehzahl zurücklassen - bei Stop/Cancel
        # übernimmt wieder der Treiber.
        for _, h, n_fans in gpus:
            for f in range(n_fans):
                try:
                    pynvml.nvmlDeviceSetDefaultFanSpeed_v2(h, f)
                except pynvml.NVMLError:
                    pass
        pynvml.nvmlShutdown()


@app.on_event("startup")
async def _start_cooling():
    # Power-/Taktprofil setzt _poll_gaming_mode (erster Durchlauf immer),
    # sonst könnte ein hier gesetztes Drossel-Profil einen schon erkannten
    # Gaming-Mode überschreiben.
    global _fan_task
    if GPU_FAN_CURVE:
        _fan_task = asyncio.create_task(_fan_control_loop(parse_fan_curve(GPU_FAN_CURVE)))


@app.on_event("shutdown")
async def _stop_cooling():
    if _fan_task:
        _fan_task.cancel()
        try:
            await _fan_task
        except asyncio.CancelledError:
            pass


def _comfyui_processes() -> list[psutil.Process]:
    """ComfyUI-Prozesse = `main.py` mit Arbeitsverzeichnis COMFYUI_DIR. Das
    venv-python.exe auf Windows ist nur ein Launcher, der das Basis-Python als
    Kind startet - beide erfüllen das Kriterium und werden erfasst."""
    root = os.path.normcase(os.path.abspath(COMFYUI_DIR))
    procs = []
    for p in psutil.process_iter(["cmdline", "cwd"]):
        try:
            cmd = p.info["cmdline"] or []
            cwd = p.info["cwd"]
            if cwd and any(os.path.basename(a) == "main.py" for a in cmd) \
                    and os.path.normcase(os.path.abspath(cwd)) == root:
                procs.append(p)
        except (psutil.Error, OSError):
            pass
    return procs


def _kill_comfyui() -> list[int]:
    if not IS_WINDOWS:
        import subprocess
        subprocess.run(["systemctl", "stop", "comfyui"], capture_output=True)
        return []
    targets = []
    for p in _comfyui_processes():
        try:
            targets += [p, *p.children(recursive=True)]
        except psutil.Error:
            targets.append(p)
    for p in targets:
        try:
            p.terminate()
        except psutil.Error:
            pass
    psutil.wait_procs(targets, timeout=15)
    return [p.pid for p in targets]


def _comfyui_ready() -> bool:
    try:
        with urllib.request.urlopen(f"{COMFYUI_URL}/system_stats", timeout=3) as r:
            return r.status == 200
    except OSError:
        return False


def _require_control(request: Request):
    if request.client is None or request.client.host not in CONTROL_ALLOW:
        raise HTTPException(status_code=403, detail="not allowed to control ComfyUI")


@app.get("/comfyui/status")
async def comfyui_status():
    procs = await asyncio.to_thread(_comfyui_processes)
    ready = await asyncio.to_thread(_comfyui_ready)
    return {"running": bool(procs) or ready, "ready": ready, "pids": [p.pid for p in procs]}


@app.post("/comfyui/start")
async def comfyui_start(request: Request):
    _require_control(request)
    if _gaming_mode:
        raise HTTPException(status_code=409, detail="gaming mode active")
    if await asyncio.to_thread(_comfyui_ready) or await asyncio.to_thread(_comfyui_processes):
        return {"status": "already_running"}
    cmd = ["schtasks", "/Run", "/TN", COMFYUI_START_TASK] if IS_WINDOWS else ["systemctl", "start", "comfyui"]
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )
    out, _ = await proc.communicate()
    if proc.returncode != 0:
        raise HTTPException(status_code=500, detail=f"start failed: {out.decode(errors='replace').strip()}")
    return {"status": "starting"}


@app.post("/comfyui/stop")
async def comfyui_stop(request: Request):
    _require_control(request)
    killed = await asyncio.to_thread(_kill_comfyui)
    return {"status": "stopped", "killed": killed}


@app.on_event("startup")
async def _startup():
    asyncio.create_task(_poll_hardware())
    asyncio.create_task(_poll_gaming_mode())


@app.get("/status")
async def status():
    return {"hw": _hw_stats, "gaming_mode": _gaming_mode, "gaming_override": _gaming_override, "cooling": _cooling,
            "sensors": {"lhm": _lhm is not None, "error": _lhm.error if _lhm else None,
                        "hwmon_fans": None if IS_WINDOWS else len(read_hwmon_fans())}}

@app.post("/gaming_override")
async def set_gaming_override(req: GamingOverrideRequest):
    global _gaming_override
    if req.override in ("auto", "on", "off"):
        _gaming_override = req.override
    return {"status": "ok", "override": _gaming_override}

@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    print(f"gpu-agent listening on :{LISTEN_PORT}", flush=True)
    uvicorn.run(app, host="0.0.0.0", port=LISTEN_PORT)
