<p align="center">
  <img src="assets/logo.png" alt="llmproxy logo" width="120">
</p>

# llmproxy

A logging and management proxy for Ollama + ComfyUI. It runs as a systemd service on a proxy host, forwards requests over the network to a dedicated GPU host, and enriches them with statistics, smart features, and observability.

See [SETUP.md](SETUP.md) for installation, or jump straight to the [Quickstart](#quickstart) below.

**Why separate from the GPU host?** This allows the Dashboard, Logging, and Stats to be available 24/7 without requiring the power-hungry GPU host to be running continuously. Hardware and "Gaming Mode" data (GPU load, Steam status) are delivered via a lightweight HTTP agent (`gpu-agent`) running on the GPU host.

The GPU host's address is configurable via the `LLMPROXY_GPU_HOST` environment variable (default: `gpu-host`) — set it to your GPU machine's hostname or IP, e.g. via a systemd unit override or `/etc/hosts` entry.

## Architecture

```text
Local Network (e.g. 192.168.1.0/24)
│
├── Your PC / Roo Cline / Open WebUI
│     └── → <proxy-host>:11435  (llmproxy)
│
├── <proxy-host> (Always-on VM/Server)
│     ├── llmproxy           :11435  (systemd)   ← this proxy
│     │     ├── → <gpu-host>:11434   (Ollama, network forward)
│     │     ├── → <gpu-host>:8188    (ComfyUI, :18189 network forward)
│     │     └── → <gpu-host>:11436   (gpu-agent: GPU/CPU/RAM/Gaming-Mode)
│     ├── llmproxy-dashboard  :18080  (Docker)
│     └── /root/.llmproxy.db           (SQLite, WAL)
│
└── <gpu-host> (Linux Server with GPU — on-demand)
      ├── Ollama       :11434  (local)
      ├── ComfyUI      :8188   (local, :18189)
      └── gpu-agent    :11436  (systemd) — Hardware/Gaming-Mode status for llmproxy

Client Machines (any number)
      └── llm-monitor  (PyQt5 Desktop App, SSE-Consumer)
```

## Features

| Feature | Description |
|---|---|
| **Logging** | All requests are logged in SQLite with 20+ fields (tokens, tps, ttft, client_ip, ...) |
| **Admin Dashboard** | Web-based dashboard to manage clients, tokens, frontier endpoints, and view logs/trends. |
| **Frontier LLMs** | Transparently proxy requests to external OpenAI-compatible APIs (e.g. Gemini, OpenRouter) |
| **Client Management** | Daily token budgets, model whitelisting, and blocklists per IP via `clients.yaml` |
| **Gaming-Mode** | Detects active gaming sessions (e.g., `pgrep steam`) — LLM endpoints return HTTP 503 while gaming |
| **Failure-Logging** | Stores user message context (500 chars) for errors and ignored tool calls in the `failures` table |
| **Hardware-Monitor** | Live CPU/RAM/GPU monitoring broadcasted via SSE |
| **SSE Broadcast** | Fan-out to N concurrent monitor clients (Desktop App + Dashboard) |
| **Notifications** | Internal system: SQLite → SSE unread_count → Dashboard Bell + Desktop Toast |
| **Complexity Scorer** | Estimates request complexity and predicted duration |
| **Model Fingerprinting** | Baseline-tps per model, anomaly detection if performance drops by > 50% |
| **Auto-Router** | Reroutes simple requests to smaller models (`routing.yaml`) |
| **Idle Eviction** | Unloads inactive models from VRAM after a configured threshold (`eviction.yaml`) |
| **Chargeback API** | Cost/usage reporting per client (USD + EUR) with IP-level drilldown and CSV/XLSX export (`pricing.yaml`) |
| **Guardrails** | DLP/abuse rule engine: deny/warn/rewrite, redirect to a local or frontier model, or reduce reasoning effort on external requests (`guardrails.yaml`) |
| **RBAC** | Per-identity API keys (`admin`/`finance`/`automation` roles) replace shared tokens; dashboard login adds a `viewer` role |
| **MCP Server** | Scoped external automation access (`mcp_server/`) — guardrails/clients/bans/chargeback reads, no maintenance or pricing control |
| **Splunk Export** | Optional real-time HTTP Event Collector push of every audit event, alongside the local `audit.log` file (`splunk.yaml`) |

## Quickstart

### Server (`<proxy-host>`)

```bash
# Transfer files and install
rsync -av . root@<proxy-host>:/tmp/llmproxy-deploy/
ssh root@<proxy-host> 'bash /tmp/llmproxy-deploy/scripts/install.sh'

# Check status
ssh root@<proxy-host> 'systemctl status llmproxy'
curl http://<proxy-host>:11435/health
```

### Hardware Agent (`<gpu-host>`)

Provides GPU/CPU/RAM and Gaming-Mode data to the proxy. Without it, hardware gauges and the gaming mode feature will be disabled.

```bash
rsync -av . root@<gpu-host>:/tmp/llmproxy-deploy/
ssh root@<gpu-host> 'bash /tmp/llmproxy-deploy/scripts/install_gpu_agent.sh'

# Check status
ssh root@<gpu-host> 'systemctl status gpu-agent'
curl http://<gpu-host>:11436/status
```

### Client App (Any Linux Machine)

```bash
git clone <repo-url>
cd llmproxy
bash scripts/install_monitor.sh --url http://<proxy-host>:11435
# → App appears in your application menu as "LLM Monitor"
```

### Live Dashboard (Docker, on `<proxy-host>`)

```bash
ssh root@<proxy-host>
cd /opt/llmproxy
docker compose up -d
# → http://<proxy-host>:18080
```

## Configuration Files

Default config files live in `config/` in this repo. `install.sh` copies them to `/opt/llmproxy/` on the proxy host on first install (existing files there are never overwritten):

- `clients.yaml` — Token budgets, model whitelists, and block rules per IP.
- `frontier.yaml` — Upstream frontier-LLM API credentials. Each provider has an optional `type:` (`openai`, the default, or `anthropic`); `openai`-type providers speak the OpenAI-compatible `/chat/completions` wire format (Gemini, Groq, OpenRouter), `anthropic`-type providers speak Anthropic's native `/v1/messages` format.
- `routing.yaml` — Auto-router rules based on request complexity.
- `eviction.yaml` — VRAM idle eviction configuration.
- `notifications.yaml` — Notification events configuration.
- `pricing.yaml` — €/1k-token pricing per model, used by the chargeback API (`/admin/chargeback/*`) to cost out frontier-LLM usage. Local Ollama models and any model without a price entry are counted as 0€ (surfaced as `unpriced_models` in API responses).
- `guardrails.yaml` — DLP/abuse rules (deny/redirect/reduce-effort/...) evaluated per request; see [docs/technical.md](docs/technical.md#guardrailsyaml).
- `splunk.yaml` — optional Splunk HTTP Event Collector export config (URL/index/TLS — the token itself lives encrypted in the DB, not here); see [docs/api.md](docs/api.md#splunk-hec-export).
- `retention.yaml` — how long log rows are kept. The proxy prunes on its own (`_retention_loop`, every `interval_h` hours); `POST /maintenance/cleanup` runs the same code on demand. `audit.log` rotates separately via `config/logrotate/llmproxy`.
- `model_aliases.yaml` — maps model names clients ask for onto models that actually exist, for clients you can't change (a cron job whose model was renamed, say). The original name is kept in `requests.routed_from`.
- `wol.yaml` — Wake-on-LAN for the GPU host, including `quiet_hours` (local time) during which it is left asleep.
- `comfyui.yaml` — on-demand ComfyUI lifecycle (`autostart`, `idle_unload_s`); see [docs/technical.md](docs/technical.md).

Timestamps: `ts` columns are UTC with an explicit offset, `date` columns and all
daily boundaries (budgets, reports) use the local calendar date from
`LLMPROXY_TZ` (default `Europe/Berlin`). Existing rows from before this change
are migrated by `scripts/migrate_timestamps.py --apply` (idempotent).

Client bearer tokens and frontier provider API keys are **not** stored in
these YAML files — they live Fernet-encrypted in the `secrets` DB table
(see [docs/technical.md §3](docs/technical.md#3-datenbank-schema)).

## Using Claude Code through llmproxy

Claude Code (the CLI) speaks Anthropic's native `/v1/messages` API directly and
respects `ANTHROPIC_BASE_URL`/`ANTHROPIC_AUTH_TOKEN`, so it can be pointed at
llmproxy instead of `api.anthropic.com` — traffic still gets logged, DLP-checked,
and counted against the client's budget/chargeback, just like any other client.

1. Configure an `anthropic`-type frontier provider in `frontier.yaml` (see
   above) with a real Anthropic API key, and give the calling client's
   `clients.yaml` entry `frontier_allowed: true`.
2. Point Claude Code at llmproxy:
   ```
   export ANTHROPIC_BASE_URL="https://<proxy-host>:<port>"
   export ANTHROPIC_AUTH_TOKEN="<the client's llmproxy bearer token>"
   ```
llmproxy forwards the request to `{base_url}/v1/messages` with the configured
provider's real API key — the client's llmproxy token is never sent to
Anthropic. Streaming responses are passed through as real Anthropic SSE
events (unmodified), so Claude Code sees exactly what it would talking to
Anthropic directly.

Note this uses a separate, pay-as-you-go Anthropic API key — its usage is
billed independently of a Claude Pro/Max subscription, not drawn from it.

### Logging Claude Code Pro/Max usage instead (no API key, no routing control)

If you use Claude Code with a Pro/Max subscription (`claude login`, OAuth) —
not an API key — its traffic can't be routed through llmproxy the way above
(there's no llmproxy-controlled API key to swap in, and the OAuth session is
tied to Anthropic's own endpoint). Claude Code does, however, support
sending its own OpenTelemetry usage telemetry to any endpoint, independent
of which auth method it used against Anthropic — llmproxy exposes an
OTLP/HTTP-JSON log receiver at `/v1/logs` for exactly this, and logs each
`api_request` event the same way as any other proxied request (same
`requests`/`budgets` tables, same dashboard, same chargeback report). This
gives you logging + token counting, but **not** request-time guardrail
enforcement — the request has already happened by the time the telemetry
arrives.

```
export CLAUDE_CODE_ENABLE_TELEMETRY=1
export OTEL_LOGS_EXPORTER=otlp
export OTEL_EXPORTER_OTLP_PROTOCOL=http/json
export OTEL_EXPORTER_OTLP_ENDPOINT="https://<proxy-host>:<port>"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <the client's llmproxy bearer token>"
# Optional: full-text logging of prompts/responses (off by default)
export OTEL_LOG_USER_PROMPTS=1
export OTEL_LOG_ASSISTANT_RESPONSES=1
```

`scripts/setup_claude_code_telemetry.sh <bearer-token> [endpoint] [rc-file]`
(re-)installs this block idempotently — run it whenever these exports go
missing from your shell rc (dotfiles reset, new machine/terminal profile)
and Claude Code drops out of the dashboard/budgets.

Note: Claude Code always redacts extended-thinking content in this OTel
export, regardless of env vars — Anthropic's telemetry spec has no opt-out
for it. Thinking traces are only captured on llmproxy's native `/v1/messages`
passthrough (an `ANTHROPIC_API_KEY` pointed at llmproxy instead of `claude
login`), not this OAuth/telemetry path.

## Access control (RBAC)

`/admin/*` endpoints require a per-identity API key (`admin`/`finance`/`automation`
roles) or the legacy shared admin/chargeback token. See
[docs/api.md](docs/api.md) for the auth model and curl examples, and
[docs/mcp.md](docs/mcp.md) / [mcp_server/](mcp_server/) for giving an
external automated process (DLP pipeline, cost-control script, AI agent)
scoped access without a full admin credential.

## Project Structure

```text
llmproxy/
├── proxy/          llmproxy.py + systemd unit (the logging proxy itself)
├── gpu-agent/       Stats sidecar for the GPU host (hardware + gaming-mode)
├── monitor/         Desktop app (PyQt5) + icon assets
├── config/          Default YAML configs, copied to /opt/llmproxy/ on install
├── scripts/         Install/deploy/maintenance shell scripts
├── dashboard/       FastAPI + Docker live dashboard
├── mcp_server/      MCP server for external automation (scoped `automation` role)
├── tests/           pytest suite for proxy/ and dashboard/
└── docs/            User guide, technical reference (German), API & MCP docs (English)
```

## Documentation

- [Setup](SETUP.md) — where to start
- [User Guide](docs/user-guide.md) — Installation, Configuration, FAQ (German)
- [Technical Reference](docs/technical.md) — Endpoints, DB Schema, Architecture, RBAC, Config Reference (German)
- [API Reference](docs/api.md) — Auth model, curl examples, Splunk HEC event schema
- [MCP Server](docs/mcp.md) — external automation access (`automation` role)
- [Contributing](CONTRIBUTING.md) — running tests, project philosophy
