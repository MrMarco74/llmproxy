"""Preset-Endpunkt: gespeicherte Workflows per Namen ausloesen.

Bisher mussten Clients den kompletten Workflow als API-JSON mitschicken --
fuer die anderen Projekte im Homelab (stresserbse, Comic-Generatoren) hiess
das, eine mehrere hundert Zeilen lange Graphbeschreibung im Code zu halten
und bei jeder Workflow-Aenderung nachzuziehen.

`POST /preset` nimmt stattdessen `{"preset": "...", "prompt": "..."}` und
baut den Rest aus einer Datei unter CONFIG_DIR/comfy_presets/.

Positiv- und Negativ-Prompt werden nicht ueber Knotentitel gefunden (die
sind frei waehlbar), sondern ueber die `positive`/`negative`-Eingaenge der
Sampler -- das funktioniert mit jedem Workflow, nicht nur mit unseren.
"""
import json

import pytest


def _workflow():
    """Minimaler, aber realistischer Workflow im API-Format."""
    return {
        "1": {"class_type": "CheckpointLoaderSimple",
              "inputs": {"ckpt_name": "ponyDiffusionV6XL.safetensors"}},
        "2": {"class_type": "CLIPTextEncode",
              "inputs": {"text": "ALT POSITIV", "clip": ["1", 1]}},
        "3": {"class_type": "CLIPTextEncode",
              "inputs": {"text": "ALT NEGATIV", "clip": ["1", 1]}},
        "4": {"class_type": "EmptyLatentImage",
              "inputs": {"width": 832, "height": 1216, "batch_size": 1}},
        "5": {"class_type": "KSampler",
              "inputs": {"model": ["1", 0], "seed": 111, "steps": 30, "cfg": 7.0,
                         "sampler_name": "dpmpp_2m", "scheduler": "karras",
                         "positive": ["2", 0], "negative": ["3", 0],
                         "latent_image": ["4", 0], "denoise": 1.0}},
        "6": {"class_type": "SaveImage",
              "inputs": {"images": ["5", 0], "filename_prefix": "x"}},
    }


@pytest.fixture
def presets(llmproxy_module, tmp_path, monkeypatch):
    mod = llmproxy_module
    d = tmp_path / "comfy_presets"
    d.mkdir()
    (d / "basis.json").write_text(json.dumps(_workflow()), encoding="utf-8")
    monkeypatch.setattr(mod, "COMFY_PRESET_DIR", d)
    return mod


# --- Auffinden ----------------------------------------------------------

def test_liste_zeigt_vorhandene_presets(presets):
    assert presets._comfy_preset_names() == ["basis"]


def test_unbekanntes_preset_wirft_404(presets):
    with pytest.raises(Exception) as exc:
        presets._comfy_load_preset("gibtsnicht")
    assert getattr(exc.value, "status_code", None) == 404


@pytest.mark.parametrize("name", ["../clients", "a/b", "a\\b", "", "."])
def test_pfadausbruch_wird_abgelehnt(presets, name):
    """Der Name landet in einem Dateipfad -- Traversal muss scheitern."""
    with pytest.raises(Exception) as exc:
        presets._comfy_load_preset(name)
    assert getattr(exc.value, "status_code", None) in (400, 404)


# --- Ersetzen -----------------------------------------------------------

def test_prompt_ersetzt_nur_den_positiven_text(presets):
    wf = presets._comfy_apply_preset_overrides(
        _workflow(), {"prompt": "NEU POSITIV"})
    assert wf["2"]["inputs"]["text"] == "NEU POSITIV"
    assert wf["3"]["inputs"]["text"] == "ALT NEGATIV"


def test_negativ_ersetzt_nur_den_negativen_text(presets):
    wf = presets._comfy_apply_preset_overrides(
        _workflow(), {"negative": "NEU NEGATIV"})
    assert wf["2"]["inputs"]["text"] == "ALT POSITIV"
    assert wf["3"]["inputs"]["text"] == "NEU NEGATIV"


def test_seed_wird_auf_allen_samplern_gesetzt(presets):
    wf = _workflow()
    wf["7"] = {"class_type": "KSamplerAdvanced",
               "inputs": {"noise_seed": 999, "positive": ["2", 0],
                          "negative": ["3", 0]}}
    out = presets._comfy_apply_preset_overrides(wf, {"seed": 42})
    assert out["5"]["inputs"]["seed"] == 42
    assert out["7"]["inputs"]["noise_seed"] == 42


def test_ohne_seed_bleibt_der_gespeicherte_wert(presets):
    wf = presets._comfy_apply_preset_overrides(_workflow(), {"prompt": "x"})
    assert wf["5"]["inputs"]["seed"] == 111


def test_masse_werden_gesetzt(presets):
    wf = presets._comfy_apply_preset_overrides(
        _workflow(), {"width": 1024, "height": 1024, "batch": 3})
    assert wf["4"]["inputs"]["width"] == 1024
    assert wf["4"]["inputs"]["height"] == 1024
    assert wf["4"]["inputs"]["batch_size"] == 3


def test_original_bleibt_unveraendert(presets):
    """Der Preset im Speicher darf nicht mutieren -- sonst schleppt der
    naechste Aufruf die Werte des vorigen mit."""
    wf = _workflow()
    presets._comfy_apply_preset_overrides(wf, {"prompt": "NEU", "seed": 7})
    assert wf["2"]["inputs"]["text"] == "ALT POSITIV"
    assert wf["5"]["inputs"]["seed"] == 111


def test_geteilter_textknoten_wird_nicht_ueberschrieben(presets):
    """Zeigt ein Sampler mit positive UND negative auf denselben Knoten,
    ist nicht entscheidbar, was gemeint ist -- dann lieber nichts tun."""
    wf = _workflow()
    wf["5"]["inputs"]["negative"] = ["2", 0]
    out = presets._comfy_apply_preset_overrides(wf, {"prompt": "NEU"})
    assert out["2"]["inputs"]["text"] == "ALT POSITIV"


def test_unbekannte_felder_stoeren_nicht(presets):
    wf = presets._comfy_apply_preset_overrides(_workflow(), {"quatsch": 1})
    assert wf["2"]["inputs"]["text"] == "ALT POSITIV"
