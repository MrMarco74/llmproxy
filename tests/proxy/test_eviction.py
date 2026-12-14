"""Model-Eviction.

Beobachtet in Produktion (14 Tage): 909 `model_evicted`-Events, davon 610 fuer
ein einziges 27B-Modell -- dasselbe Modell bis zu 7x im Minutenabstand, waehrend
das VRAM bei 89-90% blieb. Ursache: der Unload-Aufruf wurde nie verifiziert,
Fehler wurden mit `except Exception: pass` verschluckt, und jeder Versuch schrieb
trotzdem eine Erfolgsmeldung. Im Ollama-Log des GPU-Hosts erscheint mitten in so
einer Serie ein `starting llama-server` fuer genau dieses Modell -- ein
`keep_alive: 0`-Request ohne Prompt *laedt* ein nicht geladenes Modell.

Daher hier: nur wirklich geladene Modelle anfassen, Erfolg pruefen, und nach
einem Fehlversuch eine Sperrzeit einhalten statt jede Minute neu zu feuern.
"""
import pytest


class FakeOllama:
    """Minimaler httpx-Ersatz: kennt geladene Modelle und protokolliert Aufrufe."""

    def __init__(self, loaded, unload_works=True):
        self.loaded = list(loaded)
        self.unload_works = unload_works
        self.unload_calls = []
        self.ps_calls = 0

    async def get(self, url, **kwargs):
        self.ps_calls += 1
        return FakeResponse({"models": [{"name": n} for n in self.loaded]})

    async def post(self, url, json=None, **kwargs):
        self.unload_calls.append(json)
        if self.unload_works and json and json.get("keep_alive") == 0:
            model = json.get("model")
            if model in self.loaded:
                self.loaded.remove(model)
        return FakeResponse({})


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


@pytest.fixture
def eviction_env(llmproxy_module):
    """VRAM ueber der Schwelle, ein laengst nicht mehr benutztes Modell geladen."""
    llmproxy = llmproxy_module
    model = "evict-test:27b"
    old_hw = llmproxy._hw_stats
    old_loaded = llmproxy._loaded_models
    old_cfg = llmproxy._eviction_cfg
    llmproxy._hw_stats = {"gpus": [{"index": 0, "ram_used": 11000, "ram_total": 12288}]}
    llmproxy._loaded_models = [{"name": model, "upstream": 0}]
    llmproxy._eviction_cfg = {"eviction_timeout_min": 20, "vram_threshold_pct": 80, "never_evict": []}
    llmproxy._evict_attempts.clear()
    # Letzte Anfrage fuer dieses Modell liegt weit zurueck -> idle.
    llmproxy._db().execute("INSERT INTO requests (ts, date, model) VALUES (?,?,?)",
                           ["2020-01-01T00:00:00+00:00", "2020-01-01", model])
    llmproxy._db().execute("DELETE FROM failures WHERE model=?", [model])
    llmproxy._db().commit()
    try:
        yield llmproxy, model
    finally:
        db = llmproxy._db()
        db.execute("DELETE FROM requests WHERE model=?", [model])
        db.execute("DELETE FROM failures WHERE model=?", [model])
        db.execute("DELETE FROM notifications WHERE event='model_evicted'")
        db.commit()
        llmproxy._hw_stats = old_hw
        llmproxy._loaded_models = old_loaded
        llmproxy._eviction_cfg = old_cfg
        llmproxy._evict_attempts.clear()


async def test_unloads_idle_model_and_reports_it(eviction_env):
    llmproxy, model = eviction_env
    client = FakeOllama(loaded=[model])

    evicted = await llmproxy._evict_once(client)

    assert evicted == [model]
    assert client.unload_calls == [{"model": model, "keep_alive": 0}]


async def test_logs_eviction_only_after_verified_unload(eviction_env):
    llmproxy, model = eviction_env
    client = FakeOllama(loaded=[model], unload_works=False)

    evicted = await llmproxy._evict_once(client)

    assert evicted == []
    rows = llmproxy._db().execute(
        "SELECT COUNT(*) FROM failures WHERE model=? AND failure_reason='model_evicted'", [model]
    ).fetchone()[0]
    assert rows == 0, "fehlgeschlagener Unload darf nicht als Eviction gebucht werden"


async def test_failed_unload_is_not_retried_immediately(eviction_env):
    llmproxy, model = eviction_env
    client = FakeOllama(loaded=[model], unload_works=False)

    await llmproxy._evict_once(client)
    first_attempts = len(client.unload_calls)
    await llmproxy._evict_once(client)

    assert len(client.unload_calls) == first_attempts, "Sperrzeit nach Fehlversuch fehlt"


async def test_skips_model_that_is_not_actually_loaded(eviction_env):
    """`_loaded_models` ist bis zu 5s alt. Ein `keep_alive: 0`-Request auf ein
    nicht geladenes Modell laedt es -- genau der beobachtete Effekt."""
    llmproxy, model = eviction_env
    client = FakeOllama(loaded=[])

    evicted = await llmproxy._evict_once(client)

    assert evicted == []
    assert client.unload_calls == []


async def test_respects_never_evict_list(eviction_env):
    llmproxy, model = eviction_env
    llmproxy._eviction_cfg = {**llmproxy._eviction_cfg, "never_evict": [model]}
    client = FakeOllama(loaded=[model])

    evicted = await llmproxy._evict_once(client)

    assert evicted == []
    assert client.unload_calls == []


async def test_does_nothing_below_vram_threshold(eviction_env):
    llmproxy, model = eviction_env
    llmproxy._hw_stats = {"gpus": [{"index": 0, "ram_used": 2000, "ram_total": 12288}]}
    client = FakeOllama(loaded=[model])

    evicted = await llmproxy._evict_once(client)

    assert evicted == []
    assert client.unload_calls == []


async def test_keeps_recently_used_model(eviction_env):
    llmproxy, model = eviction_env
    llmproxy._db().execute("INSERT INTO requests (ts, date, model) VALUES (?,?,?)",
                           [llmproxy._ts(), llmproxy._local_date(), model])
    llmproxy._db().commit()
    client = FakeOllama(loaded=[model])

    evicted = await llmproxy._evict_once(client)

    assert evicted == []
    assert client.unload_calls == []


async def test_no_idle_eviction_with_llama_swap_upstream(eviction_env, monkeypatch):
    """llama-swap beendet beim Unload sofort den Server und kappt laufende Antworten (502);
    der Proxy darf dort nicht per Idle-Eviction entladen."""
    llmproxy, model = eviction_env
    monkeypatch.setattr(llmproxy, "UPSTREAM_TYPE", "llama")
    client = FakeOllama(loaded=[model])

    evicted = await llmproxy._evict_once(client)

    assert evicted == []
    assert client.unload_calls == []
