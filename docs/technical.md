<p align="center">
  <img src="../assets/logo.png" alt="llmproxy logo" width="96">
</p>

# llmproxy — Technische Referenz

## Inhaltsverzeichnis
1. [Architektur](#1-architektur)
2. [HTTP-Endpoints (Proxy)](#2-http-endpoints-proxy)
3. [Datenbank-Schema](#3-datenbank-schema)
4. [Konfigurations-Referenz](#4-konfigurations-referenz)
5. [Smart Features — Algorithmen](#5-smart-features--algorithmen)
6. [SSE Fan-out Broadcast](#6-sse-fan-out-broadcast)
7. [Deployment](#7-deployment)
8. [Dashboard-API](#8-dashboard-api)

---

## 1. Architektur

### Komponenten

| Komponente | Ort | Port | Technologie |
|---|---|---|---|
| `llmproxy.py` | <proxy-host> (systemd, root) | 11435, 18189 | FastAPI + asyncio |
| `llm_monitor.py` | Client-Maschinen | — | PyQt5 + httpx |
| `dashboard/app.py` | <proxy-host> (Docker) | 18080 | FastAPI + Jinja2 |
| `<gpu-host>-agent.py` | <gpu-host> (systemd, root) | 11436 | FastAPI — liefert GPU/CPU/RAM/Gaming-Mode an den Proxy |
| Ollama | <gpu-host> (lokal) | 11434 | — |
| ComfyUI | <gpu-host> (lokal) | 8188 | — |

> Der Proxy läuft auf der immer-laufenden Worker-VM, Ollama/ComfyUI bleiben auf
> <gpu-host> (GPU-Host) — Forwarding erfolgt über `<gpu-host>:11434`/`<gpu-host>:8188`. Hardware-
> und Gaming-Mode-Daten kommen remote vom `<gpu-host>-agent` (Port 11436), da GPU und
> Steam-Prozess auf <gpu-host> laufen, nicht auf dem Proxy-Host.

### Datenfluss

```
Client → :11435/v1/chat/completions
           ↓
        [_guard_gaming]     <gpu-host>-agent /status (gaming_mode) → 503 wenn aktiv
        [_guard_budget]     SQLite budgets → 429 wenn erschöpft
        [_compute_complexity]  Score 0–1
        [_apply_router]     routing.yaml → ggf. anderes Modell
           ↓
        <gpu-host>:11434/api/chat   (Netzwerk-Forward zum GPU-Host)
           ↓ (response)
        [_db_insert_request]  SQLite requests
        [_add_budget_usage]   SQLite budgets akkumulieren
        [_check_tps_anomaly]  vs. model_baselines
        [ntfy]               falls Anomalie
           ↓
        Client (streaming SSE / JSON)
```

### Background-Tasks (asyncio)

| Task | Intervall | Zweck |
|---|---|---|
| `_poll_gaming_mode` | 10s | pgrep steam, Statuswechsel-Notifications |
| `_poll_hardware` | 2s | psutil CPU/RAM + nvidia-smi GPU-Stats |
| `_poll_loaded_models` | 2s | Ollama `/api/ps` |
| `_sse_broadcast_loop` | 2s | Fan-out an alle SSE-Subscriber |
| `_update_baselines` | 1h | Rolling 7-day tps-Median per Modell |
| `_evict_idle_models` | 60s | VRAM-Check + Ollama DELETE wenn idle |
| `_update_client_profiles` | 6h | Per-IP Aggregate in DB |

---

## 2. HTTP-Endpoints (Proxy)

Alle Endpoints lauschen auf `:11435`.

### Authentifizierung & Rollen (RBAC)

Jeder `/admin/*`-, `/admin/chargeback/*`- und `/maintenance/*`-Endpunkt verlangt
`Authorization: Bearer <key_id>.<secret>` (API-Key aus der `api_keys`-Tabelle,
`_authenticate()` in `llmproxy.py`) oder — als Fallback für nicht migrierte
Alt-Clients — den geteilten `X-Admin-Token`/`X-Chargeback-Token`-Header.
Vier Rollen:

| Rolle | Zugriff |
|---|---|
| `admin` | Alles — inkl. `/maintenance/*` und Chargeback-Pricing. |
| `finance` | Chargeback lesen (`summary`/`drilldown`/`detail`/`export`) + Pricing pflegen. Kein Zugriff auf Guardrails, Clients, Maintenance. |
| `automation` | Guardrails (lesen/schreiben/simulieren), Client-Verwaltung, Fail2Ban-Bans, Request-Log, Chargeback-Lesedaten — für externe Prozesse via [MCP-Server](../mcp_server/README.md). **Kein** Zugriff auf `/maintenance/*` oder Pricing. |
| `viewer` | Nur dashboardseitig relevant (keine `api_keys`-Rolle) — Lesezugriff auf Live/Verlauf/Log/Failures. |

API-Keys werden über `POST /admin/api_keys` (admin-only) erzeugt; der
`bearer`-Wert (`key_id.secret`) wird nur bei der Erzeugung einmal im
Klartext zurückgegeben. Details und curl-Beispiele: [api.md](api.md).

### LLM-Proxy (mit Gaming-Guard + Budget-Guard)

| Methode | Pfad | Beschreibung |
|---|---|---|
| POST | `/api/chat` | Native Ollama Chat, streaming + non-streaming |
| POST | `/api/generate` | Native Ollama Generate |
| POST | `/v1/chat/completions` | OpenAI-kompatibel → übersetzt zu `/api/chat` |
| POST | `/v1/embeddings` | OpenAI-kompatible Embeddings |
| POST | `/api/embeddings` | Native Ollama Embeddings |
| POST | `/v1/messages` | Natives Anthropic-Wire-Format-Passthrough (z.B. Claude Code mit `ANTHROPIC_BASE_URL`/`ANTHROPIC_AUTH_TOKEN` + eigenem API-Key) — reines Frontier-Passthrough, kein lokales Routing. Siehe [README §Using Claude Code through llmproxy](../README.md#using-claude-code-through-llmproxy). |
| POST | `/v1/logs` | OTLP/HTTP-JSON-Log-Ingest für Claude Codes natives OpenTelemetry-Export (`CLAUDE_CODE_ENABLE_TELEMETRY=1`) — loggt `api_request`-Events (Tokens, Modell, Dauer, optional Prompt/Response-Volltext) genau wie jeden anderen proxied Request in `requests`/`budgets`. Einziger Weg, Pro/Max-Abo-Nutzung (OAuth, kein API-Key) zu erfassen, da kein Request-Routing durch llmproxy stattfindet und daher **keine** Guardrail-Durchsetzung möglich ist (Request ist zum Zeitpunkt des Log-Exports bereits gelaufen). |

### Status & Monitoring

| Methode | Pfad | Response |
|---|---|---|
| GET | `/health` | `{status, ollama_up, gaming_mode}` |
| GET | `/health/recent` | `{requests: [...]}` — letzte 20 Requests aus DB |
| GET | `/status` | `{hw, models, gaming_mode, recent, budgets}` |
| GET | `/status/stream` | SSE, alle 2s, Fan-out Broadcast |
| GET | `/budget` | `{ip: {used, limit, pct}, ...}` für heutigen Tag |
| GET | `/clients` | Client-Profile aus `client_profiles`-Tabelle |
| GET | `/notifications` | `{items: [...], unread_count: N}` — Parameter: `limit`, `unread_only` |
| POST | `/notifications/{id}/read` | Notification als gelesen markieren |
| POST | `/notifications/read-all` | Alle Notifications als gelesen markieren |

### Maintenance

Alle `/maintenance/*`-Endpunkte (außer `/maintenance/logging` GET, siehe unten — der ist
inzwischen auch geschützt) verlangen den `X-Admin-Token`-Header (gleicher Mechanismus wie
`/admin/*`, siehe `_check_admin`). Das Dashboard sendet ihn bei jedem Proxy-Call bereits mit.

| Methode | Pfad | Beschreibung |
|---|---|---|
| POST | `/maintenance/stop-all` | Blockiert **ausnahmslos alle** Inference-Requests (503) und killt laufende llama-server-Prozesse. Aufheben via `/maintenance/resume`. |
| POST | `/maintenance/resume` | Hebt `/maintenance/stop-all` wieder auf. |
| POST | `/maintenance/ollama-lock` | Sperrt gezielt nur den Zugriff auf **lokale** Ollama-Modelle und entlädt sie sofort aus dem VRAM (z.B. um beide GPUs für ComfyUI freizuräumen). Clients mit `frontier_allowed: true` werden weiterhin über `fallback.yaml` bedient — sowohl `/v1/chat/completions` als auch `/api/chat`/`/api/generate` leiten dabei automatisch auf ein Frontier-Modell um (siehe Abschnitt [`fallback.yaml`](#fallbackyaml)). Ausnahme bleibt der bewusste Ollama-Lock selbst: der blockiert `/api/chat`/`/api/generate` weiterhin hart mit `503`, unabhängig von `frontier_allowed` — das ist Absicht (siehe `ollama_lock.yaml`-Abschnitt), kein fehlender Fallback. Embeddings (`/api/embeddings`, `/v1/embeddings`) kennen so oder so keinen Fallback. Zustand persistiert in `config/ollama_lock.yaml`, übersteht also einen Neustart. Response: `{ok, ollama_locked, evicted}`. |
| POST | `/maintenance/ollama-unlock` | Hebt `/maintenance/ollama-lock` wieder auf. Response: `{ok, ollama_locked}`. |
| POST | `/maintenance/evict-models` | Entlädt alle aktuell geladenen Modelle aus dem VRAM (on-demand, ohne Lock zu setzen). |
| POST | `/maintenance/force-purge` | Zweistufiger Hard-Reset: soft evict, dann `killall llama-server`. |
| POST/GET | `/maintenance/logging` | `{"enabled": bool}` — aktiviert/deaktiviert DB-Logging zur Laufzeit. |
| POST | `/maintenance/gaming_override` | `{"override": "auto"\|"on"\|"off"}` — manueller Override für die Gaming-Mode-Erkennung. |

Der aktuelle Zustand von `stop_all`, `ollama_locked` und `ollama_lock_auto` wird zusätzlich
über `/health` und `/status` ausgegeben (`/status/gpu` nur `ollama_locked`, ohne Herkunft).

#### ComfyUI on demand: Autostart, Ollama-Lock, Idle-Unload

Die GPU gehört ComfyUI, solange dessen Prozess läuft. `_poll_comfyui_queue()` ruft alle 5s
`_comfy_tick()` auf, das `GET <gpu-host>:8188/queue` abfragt:

- **ComfyUI läuft** → `_set_ollama_lock(True, auto=True, ...)` (lokale Ollama-Modelle werden
  evicted, Frontier-Anfragen/-Fallback funktionieren weiter).
- **Autostart**: Die erste Anfrage an `:18189` (`POST /prompt`, Uploads, das Öffnen der UI unter
  `/`) startet ComfyUI über den gpu-agent (`POST /comfyui/start` → Scheduled Task
  `StartComfyUI` auf gpuhost) und wartet bis `GET /system_stats` antwortet (`start_timeout_s`).
  Andere GETs und WebSocket-Connects starten ComfyUI **nicht**, damit ein vergessener
  Browser-Tab es nach dem Unload nicht per Reconnect zurückholt. WebSockets werden bei
  gestopptem ComfyUI angenommen und erst mit dem Start upstream verbunden (Open WebUI verbindet
  `/ws` vor dem `/prompt`).
- **Idle-Unload**: Queue leer, keine offenen Abrechnungen und `idle_unload_s` ohne Aktivität →
  `POST /comfyui/stop` beendet den Prozess (nur so wird das ganze VRAM frei, ComfyUIs `/free`
  lässt den CUDA-Kontext stehen) und ein Auto-Lock wird aufgehoben.
- Ein manuell per `/maintenance/ollama-lock` gesetzter Lock (`auto=False`) wird **nie**
  automatisch aufgehoben.

`config/comfyui.yaml` (optional, Defaults: `autostart: true`, `idle_unload_s: 600` (0 = nie),
`start_timeout_s: 180`). Manuell: `POST /maintenance/comfyui-start` bzw.
`POST /maintenance/comfyui-stop` (`?force=true` bei laufenden Renders), Zustand unter
`comfyui` in `/health` und `/status`.

**Auth & Abrechnung auf `:18189`**: gleiche Client-Tokens wie für Ollama, Pflicht
(`Authorization: Bearer`, für Browser einmal `?token=...`, danach Cookie
`llmproxy_comfy_token`). Stop-All, Gaming-Mode, gesperrte Clients und das Tagesbudget greifen.
Jeder Render landet nach Abschluss (aus `GET /history/<prompt_id>`) als Zeile in `requests`:
`model = comfyui:<checkpoint/unet>`, `gpu_seconds` (reine Ausführung), `images`,
`duration_s` (Einreichen bis Ende), `comfy_prompt_id`. Tokens bleiben 0; der Chargeback-Summary
summiert `gpu_seconds`/`images` mit.

**Netz**: ComfyUI hat keine eigene Auth. Auf gpuhost blockt die Firewall-Regel
`ComfyUI 8188 only llmproxy` (gpu-agent-gpuhost.yml in LabControl) jeden Remote-Zugriff außer vom
Proxy-Host, loopback bleibt offen. `/comfyui/start|stop` im gpu-agent nehmen nur loopback und
`GPU_AGENT_CONTROL_ALLOW` an.

#### Dauerhafte Auftrags-Warteschlange (`comfy_jobs`)

ComfyUI vergisst bei jedem Stopp (gpu-wachter, Absturz) seine Warteschlange. `_comfy_submit` gibt
deshalb jedem Auftrag eine eigene `prompt_id` (UUID, ComfyUI übernimmt sie) und speichert den Body
in der Tabelle `comfy_jobs`. `_comfy_requeue()` läuft in jedem Tick (bevor ComfyUI als laufend gilt)
und nach jedem Start in `_comfy_ensure_running`:

- Ein Auftrag in `/queue` braucht nichts.
- Ein Auftrag in `/history` wird `done` bzw. `error`.
- Fehlt er in beiden, zweimal in Folge (oder ist ComfyUI frisch hochgekommen), wird er mit
  **derselben `prompt_id`** neu eingereicht. Clients, die `/history/<id>` abfragen, merken davon
  nichts. Das geht höchstens `requeue_max` (comfyui.yaml, Standard 3) Mal, danach wird er
  `failed` und es kommt eine Benachrichtigung.
- Aufträge jünger als 30 s und nicht abfragbare History zählen nicht als Verlust.
- Der Abgleich läuft unter einem Lock und holt `/queue` selbst; Aufträge, die erst nach dieser
  Momentaufnahme gespeichert wurden, bleiben außen vor. So reichen Tick und Kaltstart nichts doppelt ein.
- Neueinreichung: 4xx von ComfyUI → `failed`; 5xx/Netzfehler → nächste Runde erneut, ohne Versuch zu zählen.
- Bei Reservierung `frei` und vor jedem Entladen wird nur abgeglichen (fertige → `done`), nicht neu eingereicht.
- Eine `prompt_id`, die schon einem anderen Token gehört, lehnt `/prompt` mit 409 ab.

Solange offene Aufträge existieren, gibt es kein Idle-Unload. Einen Autostart nur für offene
Aufträge gibt es bewusst nicht (er würde gegen den gpu-wachter kämpfen): ComfyUI kommt per
Client-`/prompt`, UI oder gpu-wachter wieder. Erledigte Einträge werden nach 7 Tagen gelöscht.
Stand (Token, nur eigene Aufträge): `GET /llmproxy/jobs?status=queued`, `GET /llmproxy/jobs/<prompt_id>`.
Über die UI (`/api/prompt`, Passthrough) Eingereichtes ist nicht erfasst.
Admin-Gesamtsicht (alle Tokens): `GET /admin/comfy/queue` (nur Rolle `admin`, `?finished_limit=20`) liefert
ComfyUI-Zustand (`läuft`/`startet`/`gestoppt`/`nicht erreichbar`), ComfyUIs eigene `/queue` (laufend/wartend, je
`prompt_id`, Token, Einreichzeit, Workflow-Hinweis = Checkpoint/UNet, nie der Prompt-Text), offene und zuletzt
abgeschlossene `comfy_jobs` sowie aktive Reservierungen mit `created_by`. Nur lesend: startet ComfyUI nie; bei
gestopptem ComfyUI wird `/queue` gar nicht gefragt, sonst mit 3 s Timeout.

#### GPU-Reservierung (`gpu_reservations`)

`POST /llmproxy/gpu/reservations` mit `{"name", "zweck", "dauer_min", "art"}` (Token nötig; `dauer_min`
1 bis 240 bei `frei`, bis 1440 bei `comfyui`, überschreibbar per `reservation_max_min_<art>`),
`DELETE /llmproxy/gpu/reservations/<id>` (nur Ersteller-Token oder Admin, sonst 403),
`GET /llmproxy/gpu/reservations` (ohne Token, für den gpu-wachter; ohne `created_by`).
`frei` ist auf 4 h begrenzt: genug für einen Godot-Testlauf oder eine Spielsitzung, eine vergessene
Reservierung blockiert die GPU höchstens einen Nachmittag. CLI: `scripts/gpu_reservierung.py list|reserve|release|check`.

- `art=frei` (z. B. Godot-GPU-Tests):
  - ComfyUI-Start antwortet 503 mit Name und Ende.
  - Ein laufendes ComfyUI wird entladen, sobald seine Queue leer ist.
  - Offene Aufträge warten.
  - Der Ollama-Auto-Lock bleibt gesetzt, LLMs über den Proxy bekommen also 503.
  - Der gpu-wachter auf gpuhost stoppt llama-swap und comfyui wie bei einem Spiel.
- `art=comfyui`: kein Idle-Unload, und der gpu-wachter stoppt ComfyUI auch bei einem laufenden Spiel nicht.
- `art=benchmark` (Vorrang für Messläufe, legt llmbenchy selbst an):
  - Lokale LLM-Anfragen aller anderen bekommen 503 mit `Retry-After` (im Log `benchmark_priority`);
    `/v1/chat/completions` weicht für Frontier-berechtigte Clients auf ein konfiguriertes Fallback aus.
    Frontier-Modelle bleiben erreichbar.
  - Durch darf nur der Ersteller: gleicher Client-Name oder gleiche IP.
  - ComfyUI wie bei `frei`: kein Start, keine neuen Aufträge, Entladen bei leerer Queue. Laufende und
    schon wartende Aufträge werden nicht abgebrochen.
  - Höchstens 15 min, Verlängern per `PATCH .../reservations/<id>` `{"dauer_min"}`. Exklusiv gegenüber
    `frei` und fremden `benchmark` (409).
  - Dieselben Routen liegen auch auf dem LLM-Port 11435 unter `/gpu/reservations`; das GET dort
    meldet zusätzlich `fremde_anfragen`, `comfyui_aktiv`, `ollama_locked`.
  - Nicht erfasst: Clients, die auf gpuhost direkt mit llama-swap (`localhost:8080`) sprechen.

### Debug

| Methode | Pfad | Body | Beschreibung |
|---|---|---|---|
| POST | `/debug/notify` | `{"event": "test"}` | Sendet Test-ntfy-Notification |

### Passthrough

Alle anderen Pfade werden transparent an Ollama weitergeleitet (GET/POST/DELETE/HEAD).

### OpenAI → Native Übersetzung

Der `/v1/chat/completions`-Handler übersetzt folgende Felder:

| OpenAI-Feld | Ollama-Äquivalent |
|---|---|
| `messages[].content` (Array) | Text extrahiert, `images` für base64-Bilder |
| `max_tokens` | `options.num_predict` |
| `temperature` | `options.temperature` |
| `top_p` | `options.top_p` |
| `stop` | `options.stop` |
| `tools` | `tools` (direkt) |
| Default-Injection | `options.num_gpu=-1, num_ctx=65536` |

Konsekutive Nachrichten gleicher Rolle werden automatisch zusammengefasst (Squashing).

### Response-Header

Bei Auto-Routing: `X-LLM-Routed-From: <original_model>`

---

## 3. Datenbank-Schema

Datei: `/root/.llmproxy.db` (SQLite, WAL-Mode)

### Zeitstempel-Konvention

Der Proxy-Host läuft auf UTC, ausgewertet wird in lokaler Zeit. Deshalb:

* **`ts`-Spalten**: ISO-8601 in **UTC mit explizitem Offset**
  (`2026-09-13T11:00:00+00:00`, Sekundenauflösung, geschrieben von `_ts()`).
  Der Offset ist wichtig, nicht Kosmetik: ohne ihn liest JS `new Date(ts)` den
  Wert als *lokale* Zeit — daher waren die Dashboard-Charts um den Offset
  verschoben. Lexikografische Sortierung bleibt korrekt.
* **`date`-Spalten und Tagesgrenzen** (Budgets, Tagesreports, Retention von
  `requests`): **lokales** Kalenderdatum in `LLMPROXY_TZ` (Default
  `Europe/Berlin`, siehe `_local_date()`). Sonst würde eine Anfrage um 23:00 Uhr
  Ortszeit auf den Folgetag gebucht und das Tagesbudget um 02:00 Uhr zurückgesetzt.
* **Altbestand** ohne Offset stammt vom UTC-Host und wird von `_parse_ts()` als
  UTC gelesen. `scripts/migrate_timestamps.py --apply` zieht ihn nach
  (idempotent; ergänzt den Offset, rechnet `requests.date` neu). `budgets.date`
  bleibt unverändert — dort gibt es keinen Timestamp zum Umrechnen.

### Tabelle `requests`

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `ts` | TEXT | ISO-8601 Timestamp (Sekunden) |
| `date` | TEXT | `YYYY-MM-DD` (für Index) |
| `model` | TEXT | Modellname |
| `prompt_tokens` | INTEGER | Eingabe-Token |
| `completion_tokens` | INTEGER | Ausgabe-Token |
| `total_tokens` | INTEGER | Summe |
| `duration_s` | REAL | Gesamtdauer in Sekunden |
| `tokens_per_second` | REAL | completion_tokens / duration_s |
| `ttft_s` | REAL | Time to First Token (nur Streaming) |
| `client_ip` | TEXT | IP des Anfragenden (X-Forwarded-For berücksichtigt) |
| `user_agent` | TEXT | HTTP User-Agent Header |
| `endpoint` | TEXT | z.B. `/v1/chat/completions` |
| `stream` | INTEGER | 0/1 |
| `num_messages` | INTEGER | Anzahl Nachrichten im Context |
| `has_tools` | INTEGER | 0/1 — Tool-Calling aktiviert |
| `num_tool_calls` | INTEGER | Anzahl Tool-Calls im Response |
| `num_ctx` | INTEGER | Verwendetes Context-Window |
| `status_code` | INTEGER | HTTP-Status der Upstream-Response |
| `gaming_blocked` | INTEGER | 0/1 — durch Gaming-Mode geblockt |
| `complexity_score` | REAL | 0.0–1.0, geschätzte Request-Komplexität |
| `predicted_duration_s` | REAL | Vorhergesagte Dauer (vor Forwarding) |
| `routed_from` | TEXT | Originales Modell wenn Auto-Router aktiv |

**Indizes**: `idx_date`, `idx_model`, `idx_ip`, `idx_ts`

### Tabelle `failures`

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `ts` | TEXT | ISO-8601 Timestamp |
| `model` | TEXT | Modellname |
| `client_ip` | TEXT | IP |
| `endpoint` | TEXT | Endpoint |
| `status_code` | INTEGER | HTTP-Status |
| `failure_reason` | TEXT | Einer der folgenden Werte |
| `last_user_message` | TEXT | Letzte User-Message (max. 500 Zeichen) |

**`failure_reason`-Werte**:

| Wert | Bedeutung |
|---|---|
| `upstream_error` | Ollama hat 500 zurückgegeben oder Verbindungsfehler |
| `tool_ignored` | `has_tools=True` aber `num_tool_calls=0` |
| `tps_anomaly` | `tokens_per_second < 50%` der Baseline |
| `model_evicted` | Modell durch Idle-Eviction entladen |
| `gaming_blocked` | Request wegen Gaming-Mode abgewiesen |

### Tabelle `model_baselines`

| Spalte | Typ | Beschreibung |
|---|---|---|
| `model` | TEXT PK | Modellname |
| `median_tps` | REAL | Median tps (7 Tage) |
| `p10_tps` | REAL | 10. Perzentil |
| `p90_tps` | REAL | 90. Perzentil |
| `sample_count` | INTEGER | Stichprobengröße |
| `updated_at` | TEXT | Letztes Update |

### Tabelle `budgets`

| Spalte | Typ | Beschreibung |
|---|---|---|
| `client_ip` | TEXT | IP-Adresse |
| `date` | TEXT | `YYYY-MM-DD` |
| `tokens_used` | INTEGER | Verbrauchte Tokens heute |

PK: `(client_ip, date)`

### Tabelle `notifications`

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `ts` | TEXT | ISO-8601 Timestamp |
| `event` | TEXT | Event-Name (z.B. `gaming_mode_start`) |
| `title` | TEXT | Kurztitel |
| `message` | TEXT | Detailtext |
| `priority` | TEXT | `default`, `high`, `urgent` |
| `read_at` | TEXT | ISO-8601 Timestamp wenn gelesen, sonst NULL |

### Tabelle `admin_actions`

Audit-Trail für `/maintenance/*`-Aktionen (siehe `_log_admin_action()`). Unabhängig von
`logging.yaml` immer geschrieben und nicht Teil von `/maintenance/cleanup`'s Löschlogik.

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `ts` | TEXT | ISO-8601 Timestamp |
| `action` | TEXT | z.B. `stop-all`, `ollama-lock`, `evict-models`, `force-purge`, `cleanup`, `logging`, `gaming_override` |
| `source` | TEXT | `admin` (per `X-Admin-Token`) oder `auto` (ComfyUI-Queue-Poller) |
| `client_ip` | TEXT | IP des Aufrufers, leer bei `source=auto` |
| `detail` | TEXT | Freitext, z.B. evicted-Modelle, gekillte PIDs, gesetzter Override |

Abfragbar über `GET /admin/actions?limit=100` (Admin-Token nötig).

### Tabelle `client_profiles`

| Spalte | Typ | Beschreibung |
|---|---|---|
| `client_ip` | TEXT PK | IP-Adresse |
| `avg_complexity` | REAL | Durchschnittlicher Complexity-Score |
| `top_model` | TEXT | Meistgenutztes Modell |
| `peak_hour` | INTEGER | Aktivste Stunde (0–23) |
| `tool_use_rate` | REAL | Anteil Requests mit Tools (0–1) |
| `avg_messages` | REAL | Durchschnittliche Konversationslänge |
| `total_requests` | INTEGER | Gesamtanzahl Requests (30 Tage) |
| `updated_at` | TEXT | Letztes Update |

### Tabelle `users`

Dashboard-Login-Konten (nicht zu verwechseln mit `api_keys` für Maschinen-Zugriffe).

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `username` | TEXT UNIQUE | Login-Name |
| `password_hash` | TEXT | bcrypt-Hash |
| `role` | TEXT | `admin`, `finance`, oder `viewer` |
| `created_at` / `last_login_at` | TEXT | ISO-8601 |
| `disabled` | INTEGER | 0/1 |

### Tabelle `api_keys`

Maschinen-Credentials für `/admin/*`-Endpunkte (`key_id.secret`, bcrypt-gehasht).

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `key_id` | TEXT UNIQUE | Öffentlicher Teil des Bearer-Tokens |
| `secret_hash` | TEXT | bcrypt-Hash des geheimen Teils |
| `owner_type` | TEXT | `user` oder `service` |
| `owner_name` | TEXT | Freitext-Label (z.B. `weekly-billing-job`) |
| `role` | TEXT | `admin`, `finance`, oder `automation` |
| `created_at` / `last_used_at` | TEXT | ISO-8601 |
| `disabled` | INTEGER | 0/1 |

### Tabelle `secrets`

Fernet-verschlüsselter Key-Value-Store (Schlüssel liegt als `.secret_key`
mit `0600`-Rechten in `CONFIG_DIR`, atomar per `os.O_CREAT|O_EXCL` erzeugt).
Enthält Client-Bearer-Tokens (`client_token.<name>`, unverändert aus
`clients.yaml` migriert), Frontier-Provider-API-Keys
(`frontier.<provider>.api_key`) und den Splunk-HEC-Token
(`splunk.hec_token`) — nichts davon liegt mehr im Klartext in einer
git-getrackten YAML-Datei.

| Spalte | Typ | Beschreibung |
|---|---|---|
| `name` | TEXT PK | Secret-Name |
| `value_encrypted` | BLOB | Fernet-verschlüsselter Wert |
| `updated_at` | TEXT | ISO-8601 |

### Tabelle `guardrail_events`

Jeder Guardrail-Treffer (`deny`/`silent`/`warn`/`redirect*`/`reduce_effort_external`),
geschrieben von `_record_violation()`.

| Spalte | Typ | Beschreibung |
|---|---|---|
| `id` | INTEGER PK | Auto-increment |
| `ts` | TEXT | ISO-8601 |
| `token_name` / `client_ip` | TEXT | Auslösender Client |
| `action` | TEXT | Ausgeführte Action |
| `trigger` / `rule_pattern` | TEXT | Getriggerter Regeltyp + Pattern |
| `snippet` | TEXT | Erste 200 Zeichen des Prompts |

---

## 4. Konfigurations-Referenz

### `clients.yaml`

```yaml
clients:
  "<ip>":
    limit: 50000000        # Tokens/Tag
    models: "*"            # Oder Liste: ["modelA", "modelB"]
    blocked: false         # Client global blockieren
    frontier_allowed: true # Zugriff auf externe Frontier-LLMs erlaubt
```

### `frontier.yaml`

```yaml
enabled: true
providers:
  "<provider_name>":
    base_url: "https://api.openai.com/v1"
    api_key: "sk-..."
    models:
      - "gpt-4o"
      - "gpt-3.5-turbo"
```

### `fallback.yaml`

Automatischer Fallback auf ein Frontier-Modell, wenn der zuständige Ollama-Upstream
nicht erreichbar ist — für `/v1/chat/completions` **und** die nativen Endpunkte
`/api/chat`/`/api/generate` (`proxy_native()`; native Request/Response wird dafür
transparent zu/von OpenAI-Schema konvertiert, der Client merkt vom Fallback nichts),
nur für Clients mit `frontier_allowed: true`. Erkennung über zwei Signale: einen
periodischen Health-Check (`_poll_model_catalog()`, alle 30s) plus sofortiges
Umleiten bei einem echten Verbindungsfehler auf dem Live-Request. Ausnahme: der
bewusst gesetzte `ollama_locked`-Zustand (siehe `ollama_lock.yaml`) blockiert die
nativen Endpunkte weiterhin hart ohne Fallback — das ist ein separater,
gewollter Schalter, keine Ausfall-Erkennung. `/api/embeddings` und `/v1/embeddings`
kennen grundsätzlich keinen Fallback, unabhängig vom Lock-Zustand.

```yaml
enabled: true
mapping:
  "<lokales_modell>": "<frontier_modell_aus_frontier.yaml>"
  "*": "<frontier_modell_aus_frontier.yaml>"   # Catchall, greift wenn kein exakter Match existiert
```

### `routing.yaml`

```yaml
routes:
  - if_complexity_below: <float 0–1>  # Score-Schwellwert
    model_pattern: "<string>"         # "*", "model:tag", oder "prefix:"
    route_to: "<string>"              # Ziel-Modellname
```

Regeln werden in Reihenfolge geprüft; erste Übereinstimmung gewinnt.

### `ollama_lock.yaml`

Manueller Schalter, der gezielt nur den Zugriff auf lokale Ollama-Modelle sperrt (z.B.
um beide GPUs exklusiv für ComfyUI freizuräumen) — im Unterschied zu `/maintenance/stop-all`,
das ausnahmslos alles blockiert. Clients mit `frontier_allowed: true` werden bei aktivem
Lock über `/v1/chat/completions` weiterhin bedient (leitet automatisch auf Frontier um).
`/api/chat` und `/api/generate` haben zwar seit Kurzem einen eigenen Fallback für echte
Ollama-Ausfälle (siehe `fallback.yaml`-Abschnitt), werden bei einem *bewusst gesetzten*
Ollama-Lock aber trotzdem hart mit `503` blockiert — das ist Absicht: der Lock-Guard
(`_guard_ollama_lock`) greift vor dem eigentlichen Handler und kennt keine Ausnahme für
diesen Fall. `/api/embeddings` und `/v1/embeddings` kennen so oder so keinen Fallback und
liefern immer hart `503`, sobald der lokale Ollama-Upstream nicht erreichbar ist.

```yaml
locked: <bool>
```

Wird nicht direkt editiert, sondern über die Endpunkte umgeschaltet (siehe unten) — der
Datei-Inhalt ist nur der persistierte Startzustand, der einen Proxy-Neustart übersteht.

### `eviction.yaml`

```yaml
eviction_timeout_min: <int>      # Idle-Zeit in Minuten (Default: 15)
vram_threshold_pct: <int 0–100>  # VRAM-Auslastung für Aktivierung (Default: 80)
never_evict:
  - "<model_name>"               # Exakte Modellnamen
```

Ablauf pro Durchlauf (`_evict_once`, alle 60s):

1. Nur GPUs oberhalb `vram_threshold_pct` betrachten.
2. Kandidaten aus `_loaded_models`, deren letzte Anfrage älter als
   `eviction_timeout_min` ist und die nicht in `never_evict` stehen.
3. **Frisches `/api/ps`** abfragen und nur Modelle anfassen, die dort *jetzt*
   stehen. Grund: `_loaded_models` ist bis zu 5s alt, und ein
   `keep_alive: 0`-Request auf ein nicht geladenes Modell **lädt** es
   (llama-server-Start, ~9–19s für ein 27B) statt es zu entladen.
4. Entladen via `POST /api/generate {"keep_alive": 0}`, danach den Erfolg über
   ein zweites `/api/ps` **verifizieren**.
5. Nur ein verifizierter Unload erzeugt `model_evicted` (Notification +
   `failures`-Zeile). Bleibt das Modell geladen (belegter Runner), gibt es
   `evict_failed` und eine Sperrzeit von 30min für dieses Modell
   (`EVICT_RETRY_COOLDOWN_S`).

Vorher wurde der Unload nie geprüft, Fehler mit `except Exception: pass`
verschluckt und trotzdem Erfolg gemeldet — in 14 Tagen 909 `model_evicted`-Events,
dasselbe Modell bis zu 7x im Minutenabstand, während das VRAM bei 89–90% blieb.

### `notifications.yaml`

```yaml
events:
  <event_name>: <bool>     # true/false
```

Verfügbare Events: `gaming_mode_start`, `gaming_mode_end`, `budget_warning`, `budget_exceeded`, `tps_anomaly`, `thermal_warning`, `model_evicted`, `load_shedding`, `weekly_report`

Notifications werden intern in der SQLite-Tabelle `notifications` gespeichert und über den SSE-Stream als `unread_count` an alle Clients übermittelt.

`thermal_warning` feuert nur bei **Zustandswechsel**: ab `THERMAL_WARN_C` (80°C)
einmal, Entwarnung erst unterhalb `THERMAL_WARN_C - THERMAL_HYSTERESIS_C` (75°C).
Ohne diese Hysterese meldete `_poll_hardware` bei jedem Poll (alle 2s) — 33.620
Notifications in 14 Tagen für eine Handvoll heißer Phasen. Fällt der gpu-agent
aus, wird der Warn-Zustand verworfen, damit die nächste echte Überhitzung nicht
stumm bleibt.

### `retention.yaml`

```yaml
requests_days:        180   # hängt an der date-Spalte (lokales Datum)
failures_days:         14
notifications_days:    30
guardrail_events_days: 30
admin_actions_days:   365
interval_h:            24   # Abstand der automatischen Läufe
vacuum:              true
```

Der Lauf (`_retention_loop` → `_prune_old_rows`) räumt selbstständig auf;
derselbe Code steckt hinter `POST /maintenance/cleanup`. Vorher existierten die
Grenzen nur als Konstante für diesen manuellen Endpunkt — der in der Praxis nie
aufgerufen wurde (kein einziger Eintrag in `admin_actions`), die DB wuchs also
unbegrenzt. Das `audit.log` rotiert separat über
`config/logrotate/llmproxy` (täglich, 14 Generationen, `0640 root adm`).

### `model_aliases.yaml`

```yaml
aliases:
  "<angefragter Name>": "<echter Modellname>"
```

Bildet Modellnamen von Clients auf vorhandene Modelle ab — gedacht für Clients,
die man nicht selbst anfassen kann (z.B. ein Cron-Job, dessen Modell umbenannt
oder gelöscht wurde; ohne Alias läuft er in einen 404, den nur das Proxy-Log
sieht). Gilt für `/api/chat`, `/api/generate`, `/v1/chat/completions`,
`/v1/messages` und die Embeddings-Endpunkte. Der ursprüngliche Name landet in
`requests.routed_from`. Ketten werden nicht verfolgt.

Für **Frontier**-Modelle, bei denen nur der Name beim Provider abweicht, braucht
es hier keinen Eintrag: `_frontier_upstream_model()` nimmt das `model_map` des
Providers aus `frontier.yaml` oder entfernt ein führendes `models/`. Genau das
war der Fall bei `models/gemini-3.6-flash` — Googles OpenAI-kompatibler Endpunkt
kennt nur `gemini-3.6-flash`, das Präfix gehört zur nativen Gemini-API und
führte zu HTTP 404. Ein Präfix, das zum Namen gehört
(`anthropic/claude-3.5-sonnet` bei OpenRouter), bleibt unangetastet.

### `wol.yaml`

```yaml
enabled: true
mac: "<MAC des GPU-Hosts>"
broadcast: "<Broadcast-Adresse>"
port: 9
cooldown_s: 300
quiet_hours:            # lokale Zeit (LLMPROXY_TZ), `end` exklusiv
  start: "01:00"
  end:   "07:00"
```

In der Nachtruhe wird **kein** Magic Packet geschickt — der GPU-Host darf
schlafen. Über Mitternacht gehende Fenster (z.B. 23:00–07:00) funktionieren.
`quiet_hours: {}` schaltet die Nachtruhe ab. Die Defaults werden mit der Datei
*gemergt*, damit neue Schlüssel auch bei einer bestehenden, von Ansible nie
überschriebenen `wol.yaml` greifen.

### `guardrails.yaml`

```yaml
enabled: <bool>
global_rules:
  - trigger: keyword | regex | dlp | output_keyword | output_dlp
            | max_length | spend_threshold
    pattern: "<string>"          # bei keyword/regex/output_keyword
    action: deny | silent | warn | notify | rewrite | redirect
            | redirect_internal | redirect_external | reduce_effort_external
    mode: enforce | monitor | shadow   # shadow: nur loggen, nicht anwenden
    target_model: "<model>"      # bei redirect/redirect_internal/redirect_external
    effort_field: "<field>"      # bei reduce_effort_external, Default: reasoning_effort
    effort_value: <any>          # bei reduce_effort_external, Default: "low"
    max_chars: <int>             # bei trigger=max_length, Default: 4000
    max_usd_daily: <float>       # bei trigger=spend_threshold, Frontier-Spend/Tag
    strike_threshold: <int>      # bei action=deny/silent, Default: 10
    strike_window_s: <int>       # bei action=deny/silent, Default: 300
    ban_duration_s: <int>        # bei action=deny/silent, Default: 3600
client_rules:
  <token_name>:
    rules: [ ... ]                # gleiche Struktur wie global_rules
```

Regeln werden in Reihenfolge geprüft (`global_rules` vor `client_rules`),
mehrere Treffer in derselben Liste akkumulieren (z.B. kann eine
vorangehende `redirect_external`-Regel das Modell wechseln, bevor eine
nachfolgende `reduce_effort_external`-Regel es sieht — sie wertet immer
den *aktuellen* Modellnamen aus, siehe `_apply_rules()`).
`redirect_internal`/`redirect_external` unterscheiden sich zur Laufzeit
nicht von `redirect` (identische Mutation von `body["model"]`) — die
eigenen Namen existieren nur, damit das Admin-UI die passende Modellliste
(lokal vs. Frontier) im Regel-Editor anzeigt. `reduce_effort_external`
ist eine eigenständige Action und no-opt, wenn das aktuelle Zielmodell
nicht über `_get_frontier_target()` auflöst (d.h. für lokale Requests).

`max_length` prüft `len(prompt_text)` (Zeichen, nicht echte Tokens,
gleiche chars/4-Konvention wie an anderen Stellen in dieser Datei) gegen
`max_chars` — unabhängig von `pattern`, kombinierbar mit jeder Action.
`spend_threshold` prüft einmal pro Request den bereits heute
angefallenen Frontier-Spend des Clients (`_get_spend_usd_today()`,
gespeist von `_add_budget_usage()` über die bestehende
`_model_cost_usd_eur()`-Preisrechnung) gegen `max_usd_daily` — ebenfalls
unabhängig vom Prompt-Inhalt, kombinierbar mit `deny` (hart blocken),
`redirect_internal` (auf lokales Modell zurückfallen) oder
`reduce_effort_external` (nur Effort senken).

`notify` verhält sich wie `warn` (blockiert nicht, zählt aber weiterhin
als Violation für Fail2Ban-Strikes), löst zusätzlich aber eine echte
interne Benachrichtigung über `_notify()` aus (SQLite `notifications` →
SSE `unread_count` → Dashboard-Glocke + Desktop-Toast) — für Regeln, bei
denen ein Operator wirklich alarmiert werden soll, nicht nur ein
stiller Log-Eintrag.

`strike_threshold`/`strike_window_s`/`ban_duration_s` sind optionale
Overrides auf `deny`/`silent`-Regeln für das bestehende Fail2Ban
(`_record_violation()`) — der Strike-Zähler bleibt weiterhin ein
einzelner Zähler pro `token_name` (nicht pro Regel), aber welche
Schwelle/welches Fenster/welche Sperrdauer beim Auswerten benutzt wird,
kommt jetzt von der gerade ausgelösten Regel. Eine als schwerwiegend
markierte Regel (`strike_threshold: 1`) sperrt sofort, während eine
milde Regel weiterhin den Default von 10 Verstößen in 300s braucht.
Defaults entsprechen exakt dem alten, fest einprogrammierten Verhalten —
bestehende Regeln ohne diese Felder sind unverändert.

### `splunk.yaml`

```yaml
enabled: <bool>       # Default: false
url: "<string>"       # Splunk HEC Base-URL, z.B. https://splunk.example.com:8088
index: "<string>"     # optional
verify_tls: <bool>    # Default: true — nur für selbstsignierte interne Zertifikate deaktivieren
```

Der HEC-Token selbst steht **nicht** in dieser Datei — er liegt
verschlüsselt in der `secrets`-Tabelle (`splunk.hec_token`, siehe §3) und
wird über `GET`/`POST /admin/splunk/config` verwaltet (Token wird beim
Lesen maskiert zurückgegeben). Ist `enabled: true`, sendet jeder
`_log_to_splunk()`-Aufruf zusätzlich zum lokalen `audit.log`-File einen
nicht-blockierenden HTTPS-Push an `<url>/services/collector/event`
(`asyncio.create_task`, ein Splunk-Ausfall verlangsamt also nie die
Inference). Event-Schema und `POST /admin/splunk/test`: siehe
[api.md](api.md#splunk-hec-export).

---

## 5. Smart Features — Algorithmen

### Complexity Scorer

```python
score = min(
    (num_messages * 0.02)
  + (estimated_tokens / 50_000)   # estimated_tokens = chars / 4
  + (0.3 if has_tools else 0),
    1.0
)
```

### Model Fingerprinting / Anomalie-Erkennung

Baseline = `AVG(tokens_per_second)` der letzten 7 Tage für das jeweilige Modell (aus DB, stündlich aktualisiert).

Anomalie wenn: `tps < baseline * 0.5`

Typische Ursachen: VRAM-Offload auf RAM, thermisches Throttling, konkurrierender GPU-Load.

### Auto-Router

Pattern-Matching:
- `"*"` → passt auf alle Modelle
- `"qwen3:32b"` → exakter Match
- `"qwen3:"` → Prefix-Match (alle qwen3-Varianten)

Routing wird **nicht** angewendet wenn das Ziel-Modell bereits das Quell-Modell ist.

### Idle Eviction

```
Alle 60s:
  max_vram_pct = max(gpu.ram_used / gpu.ram_total) über alle GPUs
  if max_vram_pct < vram_threshold_pct: skip
  for model in loaded_models:
    last_request = MAX(ts) FROM requests WHERE model = ?
    if last_request < now - eviction_timeout_min:
      DELETE /api/delete → Ollama
```

---

## 6. SSE Fan-out Broadcast

Der Proxy hält eine globale Liste von `asyncio.Queue`-Objekten (`_sse_subscribers`). Für jeden SSE-Client (`GET /status/stream`) wird eine neue Queue angelegt und beim Disconnect wieder entfernt.

Der `_sse_broadcast_loop` Task schreibt alle 2 Sekunden einen Snapshot in alle Queues (`put_nowait`). Full Queues werden als Dead entfernt.

```
_poll_hardware()       → _hw_stats (global)
_poll_loaded_models()  → _loaded_models (global)
_poll_gaming_mode()    → _gaming_mode (global)
          ↓ alle 2s
_sse_broadcast_loop()  → put_nowait() in alle _sse_subscribers
          ↓
[Queue 1] → SSE Client 1 (llm_monitor.py auf PC-1)
[Queue 2] → SSE Client 2 (llm_monitor.py auf PC-2)
[Queue 3] → SSE Client 3 (Dashboard Docker)
```

**Wichtig**: Hardware wird exakt **einmal** abgefragt, unabhängig von der Anzahl der Clients.

---

## 7. Deployment

### Server-Deployment (<proxy-host>)

Proxy + Dashboard laufen auf der immer-laufenden Worker-VM
(`<proxy-host-ip>`), nicht mehr auf <gpu-host> — siehe [[project_<proxy-host>_vm]].
Ollama/ComfyUI bleiben auf <gpu-host>, <gpu-host> muss daher nur noch für Inferenz
selbst eingeschaltet sein.

```bash
# Von der Entwicklungsmaschine:
rsync -av /path/to/llmproxy/ root@<proxy-host>:/tmp/llmproxy-deploy/
ssh root@<proxy-host> 'bash /tmp/llmproxy-deploy/scripts/install.sh'
```

Der Installer kopiert nach `/opt/llmproxy/`, installiert Abhängigkeiten, richtet systemd ein.

### systemd Unit (`llmproxy.service`)

```ini
[Service]
Type=simple
ExecStart=/usr/bin/python3 /opt/llmproxy/proxy/llmproxy.py
WorkingDirectory=/opt/llmproxy/proxy
Restart=on-failure
RestartSec=5
```

### Update

```bash
rsync -av --exclude='*.yaml' /path/to/llmproxy/ root@<proxy-host>:/opt/llmproxy/
ssh root@<proxy-host> 'systemctl restart llmproxy'
# Konfig-YAMLs werden mit --exclude nicht überschrieben
```

### Dashboard-Container

```bash
ssh root@<proxy-host> 'cd /opt/llmproxy && docker compose up -d --build'
```

### Logs

```bash
# Proxy-Logs
ssh root@<proxy-host> 'journalctl -u llmproxy -f'

# Dashboard-Logs
ssh root@<proxy-host> 'docker compose -f /opt/llmproxy/docker-compose.yml logs -f'
```

### <gpu-host>-agent (Stats-Quelle auf <gpu-host>)

Der Proxy braucht für Hardware-Monitoring und Gaming-Mode-Erkennung den
`<gpu-host>-agent` (liefert GPU/CPU/RAM/Steam-Status, da diese auf <gpu-host> laufen):

```bash
rsync -av /path/to/llmproxy/ root@<gpu-host>:/tmp/llmproxy-deploy/
ssh root@<gpu-host> 'bash /tmp/llmproxy-deploy/install_<gpu-host>_agent.sh'

# Logs
ssh root@<gpu-host> 'journalctl -u <gpu-host>-agent -f'
# Health-Check
curl http://<gpu-host>:11436/status
```

---

## 8. Dashboard-API

Basis-URL: `http://<proxy-host>:18080`

| Methode | Pfad | Parameter | Response |
|---|---|---|---|
| GET | `/` | — | HTML Live-View |
| GET | `/admin` | — | HTML Admin-View |
| GET | `/history` | `?days=7` | HTML Verlauf |
| GET | `/failures` | `?limit=100` | HTML Failure-Log |
| GET | `/events` | — | SSE (proxied von llmproxy) |
| GET | `/api/stats/summary` | `?days=7` | `{requests, tokens, avg_tps, gaming_blocks, errors}` |
| GET | `/api/admin/clients` | — | Liest `clients.yaml` |
| POST | `/api/admin/clients` | JSON Body | Speichert `clients.yaml` und lädt Konfiguration neu |
| GET | `/api/admin/clients_usage` | — | Liest aktuelle Budget-Nutzung |
| GET | `/api/admin/frontier` | — | Liest `frontier.yaml` |
| POST | `/api/admin/frontier` | JSON Body | Speichert `frontier.yaml` und lädt Konfiguration neu |
| GET | `/api/admin/fallback` | — | Liest `fallback.yaml` (+ `ollama_healthy`) |
| POST | `/api/admin/fallback` | JSON Body | Speichert `fallback.yaml` und lädt Konfiguration neu |
| GET | `/api/admin/actions` | `?limit=100` | Proxied `/admin/actions` — Audit-Trail der `/maintenance/*`-Aktionen |
| POST | `/api/proxy/maintenance/stop-all` | — | Proxied `/maintenance/stop-all` |
| POST | `/api/proxy/maintenance/resume` | — | Proxied `/maintenance/resume` |
| POST | `/api/proxy/maintenance/ollama-lock` | — | Proxied `/maintenance/ollama-lock` — sperrt lokale Ollama-Modelle, entlädt VRAM |
| POST | `/api/proxy/maintenance/ollama-unlock` | — | Proxied `/maintenance/ollama-unlock` — hebt den Ollama-Lock auf |
| GET | `/api/proxy/health` | — | Proxied `/health` (u.a. `ollama_locked`, `stop_all`, `gaming_mode`) |
| GET | `/comfy-queue` | — | HTML „ComfyUI-Warteschlange“ (alle Rollen lesend), lädt alle 5 s `/api/comfy/queue` neu |
| GET | `/api/comfy/queue` | — | Proxied `/admin/comfy/queue` (Service-Key des Dashboards); `created_by` der Reservierungen nur für Rolle `admin`. ComfyUIs Queue holt der Proxy, der Container spricht gpuhost:8188 nie an. |
