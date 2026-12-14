# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A logging/management proxy for Ollama + ComfyUI, running as a systemd
service on `worker` and forwarding to a GPU host (`gpu-agent` sidecar).
See `README.md` for the full architecture.

## Deployment is owned by LabControl

Production deployment is split across two LabControl Ansible roles in the
`labcontrol` repo:
- `app_llmproxy` (`app/seed_playbooks/roles/app_llmproxy/`) — the
  `llmproxy.service` systemd unit + `llmproxy-dashboard` Docker container
  on `worker`. Both are built from a single checkout of this repo
  (`dashboard/Dockerfile` needs the full repo root as build context, not
  an isolated `dashboard/` subtree).
- `svc_gpu_agent` (`app/seed_playbooks/roles/svc_gpu_agent/`) — the
  `gpu-agent.service` sidecar on the GPU host (`gpuhost`).

`scripts/install.sh` in this repo is the reference the roles were built
against, but it isn't what actually runs production — the Ansible roles
are. The GPU host address is `LLMPROXY_GPU_HOST`, currently
`gpuhost.internal.example.org` (the plain hostname `gpuhost` does
not resolve on `worker` — a real DNS gap, not a typo, worked around via
the FQDN).

**Workflow: commit → push → run the `llmproxy.yml` / `gpu-agent.yml`
playbook via LabControl** (`lifecycle_action=update`), through its MCP
server (`mcp__labcontrol__run_playbook`) or the LabControl web UI. Never
hand-run `rsync`/`ssh` against `worker`/`gpuhost` and never edit the code
directly on a production host. `scripts/deploy_to_raspi.sh`, which did
exactly that (despite the now-outdated name, it targeted `worker`), has
been removed.

`gpuhost` is Linux again (it was Windows/NSSM for a while). Its gpu-agent is a
systemd service deployed by LabControl's **`gpu-agent.yml`** (role
`svc_gpu_agent`; `gpu-agent-gpuhost.yml` is the old Windows/NSSM path), from a
*vendored copy* at `labcontrol/app/seed_playbooks/files/gpu-agent-gpuhost/gpu-agent.py`.
Any change to `gpu-agent/gpu-agent.py` must be copied there too,
committed/pushed in labcontrol, and the user must run `redeploy_labcontrol.sh`
by hand before the playbook sees it. Sensors on Linux: CPU/NVMe temps via
psutil, board fans via hwmon (`read_hwmon_fans`, needs the `nct6775` module the
role loads; `CPU_FAN` = `gpu_agent_cpu_fan` picks the CPU header). Host-level
config on gpuhost may be done directly via `ssh mrmarco@gpuhost`, but mirror it into
the playbooks so it's reproducible. The Windows code paths in gpu-agent.py
(LHM, `schtasks`, `StartComfyUI`) are kept for a possible return to Windows.

## ComfyUI: only through llmproxy, on demand

- ComfyUI (gpuhost `C:\Users\webma\ComfyUI`, :8188) is reachable **only** from
  localhost and worker: firewall rule `ComfyUI 8188 only llmproxy` on gpuhost
  blocks every other remote IP. Never open 8188 to the LAN or point clients
  at gpuhost:8188 directly — clients use worker **:18189** with an llmproxy
  client token (Bearer, `?token=` once for browsers → cookie
  `llmproxy_comfy_token`). No token → 401.
- A client with `gpu_wait_s` (clients.yaml) waits for the GPU instead of
  getting 503, makes ComfyUI unload early, and gets `/history`, `/queue` and
  `/view` for its own jobs from the proxy after the unload (`comfy_cache/` next
  to the DB; limits in `config/comfyui.yaml`).
- The proxy owns the GPU lifecycle (`_comfy_tick` / `_comfy_ensure_running`
  in `proxy/llmproxy.py`): a request starts ComfyUI via gpu-agent
  `POST /comfyui/start` (scheduled task `StartComfyUI`, needs mrmarco logged
  in on gpuhost) and auto-locks Ollama; after `idle_unload_s` (default 600,
  `config/comfyui.yaml`) it kills ComfyUI via `POST /comfyui/stop` — full
  VRAM free — and releases the auto-lock. Don't start/stop ComfyUI or unlock
  Ollama by other means while this runs; use `/maintenance/comfyui-start|stop`.
- Same for Ollama: firewall rule `Ollama 11434 only llmproxy` on gpuhost blocks
  every remote IP except worker (all IPv6 blocked). Clients go through
  worker :11435, never gpuhost:11434 directly.
- gpu-agent's `/comfyui/start|stop` only accept loopback +
  `GPU_AGENT_CONTROL_ALLOW` (set to worker's IP by the playbook).
- Usage: renders are logged to `requests` with `model=comfyui:<checkpoint>`,
  `gpu_seconds`, `images`, `comfy_prompt_id` (tokens stay 0). Keep that
  accounting intact when touching the ComfyUI proxy.
- Details: `docs/technical.md` → "ComfyUI on demand".
