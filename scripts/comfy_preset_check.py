#!/usr/bin/env python3
"""Prueft alle ComfyUI-Presets gegen das, was auf dem GPU-Host wirklich installiert ist.

Holt /object_info (Node-Typen samt erlaubter Auswahlwerte: Modelle, LoRAs,
Sampler ...) und meldet pro Preset:
  - Node-Typen, die es nicht gibt (Custom Node fehlt)
  - Auswahlwerte, die nicht in der Liste stehen (Modell/LoRA fehlt, falscher Pfad)

Rendert nichts, kostet also keine GPU-Zeit -- aber ein ueber den Proxy
geholtes /object_info startet ComfyUI bei Bedarf (Autostart).

  LLMPROXY_TOKEN=... scripts/comfy_preset_check.py            # ueber worker:18189
  scripts/comfy_preset_check.py --url http://127.0.0.1:8188   # direkt auf gpuhost

Exit-Code 1, wenn ein Preset einen Fehler hat. LoadImage.image wird
ausgelassen: das ist nur das Platzhalterbild, Clients laden ihr eigenes hoch.

Entstanden 2026-11-25, als der Abgleich zeigte, dass der Linux-Umzug von gpuhost
mehrere Presets still gebrochen hatte (Windows-Backslashes in LoRA-Pfaden,
fehlende VideoHelperSuite, fehlendes ACE-Step-Checkpoint).
"""
import argparse
import json
import os
import pathlib
import sys
import urllib.request

PRESETS = pathlib.Path(__file__).resolve().parent.parent / "config" / "comfy_presets"
SKIP = {("LoadImage", "image")}


def object_info(url, token):
    req = urllib.request.Request(url.rstrip("/") + "/object_info",
                                 headers={"Authorization": f"Bearer {token}"} if token else {})
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.load(r)


def check(preset, oi):
    probleme = []
    for nid, node in json.loads(preset.read_text()).items():
        ct = node["class_type"]
        if ct not in oi:
            probleme.append(f"Node #{nid} {ct}: nicht installiert")
            continue
        spec = {**oi[ct]["input"].get("required", {}), **oi[ct]["input"].get("optional", {})}
        for name, wert in node["inputs"].items():
            if (ct, name) in SKIP or isinstance(wert, list) or name not in spec:
                continue
            auswahl = spec[name][0]
            # leere Liste = dynamisch befuellt (z. B. Ollama-Modelle), nicht pruefbar
            if isinstance(auswahl, list) and auswahl and wert not in auswahl:
                probleme.append(f"Node #{nid} {ct}.{name}={wert!r}: nicht vorhanden")
    return probleme


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--url", default=os.environ.get(
        "COMFY_URL", "https://llmproxy.internal.example.org:18189"))
    ap.add_argument("--presets", type=pathlib.Path, default=PRESETS)
    args = ap.parse_args()

    oi = object_info(args.url, os.environ.get("LLMPROXY_TOKEN", "").strip())
    fehler = 0
    for p in sorted(args.presets.glob("*.json")):
        probleme = check(p, oi)
        print(f"{'FEHLER' if probleme else 'ok    '} {p.stem}")
        for msg in probleme:
            print(f"         {msg}")
        fehler += bool(probleme)
    print(f"\n{fehler} von {len(list(args.presets.glob('*.json')))} Presets fehlerhaft "
          f"({len(oi)} Node-Typen installiert)")
    return 1 if fehler else 0


if __name__ == "__main__":
    sys.exit(main())
