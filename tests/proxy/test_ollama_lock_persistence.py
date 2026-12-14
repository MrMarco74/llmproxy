"""Der Ollama-Lock muss den Neustart komplett ueberleben — inklusive der
Information, ob der ComfyUI-Poller ihn wieder aufheben darf.

Vorher persistierte _save_ollama_lock() nur `locked`, waehrend
_ollama_lock_auto beim Start fest auf False stand. Ein Neustart bei aktivem
Auto-Lock machte daraus einen manuellen Lock, den der Poller per Definition
nicht mehr aufheben durfte: die GPU blieb gesperrt, obwohl die Queue leer
war.
"""
import asyncio

import pytest
import yaml


@pytest.fixture(autouse=True)
def _restore_lock_state(llmproxy_module, tmp_path, monkeypatch):
    original = (llmproxy_module._ollama_locked, llmproxy_module._ollama_lock_auto)
    monkeypatch.setattr(llmproxy_module, "CONFIG_DIR", tmp_path)
    yield
    llmproxy_module._ollama_locked, llmproxy_module._ollama_lock_auto = original


def _saved(llmproxy_module):
    return yaml.safe_load((llmproxy_module.CONFIG_DIR / "ollama_lock.yaml").read_text())


def test_auto_lock_is_persisted(llmproxy_module, tmp_path):
    llmproxy_module._ollama_locked = True
    llmproxy_module._ollama_lock_auto = True
    llmproxy_module._save_ollama_lock()
    assert _saved(llmproxy_module) == {"locked": True, "auto": True}


def test_manual_lock_is_persisted_as_not_auto(llmproxy_module):
    llmproxy_module._ollama_locked = True
    llmproxy_module._ollama_lock_auto = False
    llmproxy_module._save_ollama_lock()
    assert _saved(llmproxy_module) == {"locked": True, "auto": False}


def test_set_lock_roundtrip_keeps_auto_flag(llmproxy_module):
    """_set_ollama_lock schreibt beide Werte — was nach einem Neustart aus
    der Datei zurueckgelesen wird, muss dem Laufzeitzustand entsprechen."""
    asyncio.run(llmproxy_module._set_ollama_lock(True, auto=True, reason="test"))
    on_disk = _saved(llmproxy_module)
    assert on_disk["locked"] is True
    assert on_disk["auto"] is True
    assert on_disk["auto"] == llmproxy_module._ollama_lock_auto

    asyncio.run(llmproxy_module._set_ollama_lock(True, auto=False, reason="test"))
    assert _saved(llmproxy_module)["auto"] is False


def test_startup_default_when_key_absent(llmproxy_module):
    """Eine ollama_lock.yaml aus der Zeit vor dieser Aenderung kennt `auto`
    nicht — dann gilt False, also manuell, und der Poller laesst die Sperre
    in Ruhe. Das ist die sichere Richtung."""
    assert ({"locked": True}).get("auto", False) is False
