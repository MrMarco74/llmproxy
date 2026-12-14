#!/usr/bin/env python3
"""GPU auf gpuhost reservieren (llmproxy, Port 18189). Nur Standardbibliothek.

  gpu_reservierung.py list
  gpu_reservierung.py reserve --name godot-tests --zweck "GPU-Tests" --dauer 30 [--art frei|comfyui]
  gpu_reservierung.py release <id>
  gpu_reservierung.py check [--ausser godot-tests]   # Exit 1, wenn eine "frei"- oder "benchmark"-Reservierung läuft

art "frei":    die GPU bleibt frei (kein ComfyUI-Start, LLMs über den Proxy gesperrt, gpu-wachter stoppt
               llama-swap/comfyui wie bei einem Spiel).
art "benchmark": legt llmbenchy selbst an (Vorrang, alle anderen bekommen 503).
art "comfyui": ComfyUI behält die GPU (kein Idle-Entladen, gpu-wachter stoppt es auch bei einem Spiel nicht).

Umgebung: LLMPROXY_COMFY_URL (Standard https://llmproxy.internal.example.org:18189),
LLMPROXY_TOKEN (Client-Token, nur für reserve/release nötig).
"""
import argparse
import datetime
import json
import os
import sys
import urllib.error
import urllib.request

URL = os.environ.get("LLMPROXY_COMFY_URL", "https://llmproxy.internal.example.org:18189").rstrip("/")


def _call(method, path, body=None, auth=False):
    headers = {"Content-Type": "application/json", "User-Agent": "gpu-reservierung"}
    if auth:
        token = os.environ.get("LLMPROXY_TOKEN")
        if not token:
            raise SystemExit("LLMPROXY_TOKEN fehlt")
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(URL + path, method=method, headers=headers,
                                 data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{e.code}: {e.read().decode(errors='replace')[:300]}")


def _zeile(r):
    bis = datetime.datetime.fromtimestamp(r["end_ts"]).strftime("%d.%m. %H:%M")
    return f"{r['id']:>4}  {r['art']:<7}  bis {bis}  {r['name']} ({r.get('zweck') or '-'})"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    p = sub.add_parser("reserve")
    p.add_argument("--name", required=True)
    p.add_argument("--zweck", default="")
    p.add_argument("--dauer", type=float, required=True, help="Minuten (frei max. 240, comfyui max. 1440)")
    p.add_argument("--art", choices=("frei", "comfyui"), default="frei")
    p = sub.add_parser("release")
    p.add_argument("id", type=int)
    p = sub.add_parser("check")
    p.add_argument("--ausser", default=None, help="eigene Reservierung mit diesem Namen nicht als Konflikt werten")
    a = ap.parse_args(argv)

    if a.cmd == "list":
        res = _call("GET", "/llmproxy/gpu/reservations")["reservations"]
        print("\n".join(_zeile(r) for r in res) or "keine aktive Reservierung")
    elif a.cmd == "reserve":
        r = _call("POST", "/llmproxy/gpu/reservations",
                  {"name": a.name, "zweck": a.zweck, "dauer_min": a.dauer, "art": a.art}, auth=True)
        print(r["id"])
    elif a.cmd == "release":
        _call("DELETE", f"/llmproxy/gpu/reservations/{a.id}", auth=True)
        print(f"{a.id} freigegeben")
    elif a.cmd == "check":
        res = [r for r in _call("GET", "/llmproxy/gpu/reservations")["reservations"]
               if r["art"] in ("frei", "benchmark") and r["name"] != a.ausser]
        for r in res:
            print(_zeile(r), file=sys.stderr)
        return 1 if res else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
