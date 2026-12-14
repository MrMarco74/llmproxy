#!/bin/bash
# setup_claude_code_telemetry.sh - (Re-)installs the OTEL_* env block that lets
# llmproxy log Claude Code Pro/Max (OAuth) usage via its /v1/logs OTLP receiver
# (see README.md "Logging Claude Code Pro/Max usage instead").
#
# Run this any time Claude Code stops showing up in llmproxy's requests/budgets
# tables (dashboard rows go quiet for your token, /admin/log has a gap) -- the
# usual cause is these exports getting dropped from your shell rc: a dotfiles
# reset, a new machine/terminal profile, or an rc file that got regenerated.
# The block is wrapped in markers so re-running this is always safe (it
# replaces the old block instead of duplicating it).
#
# NOTE ON EXTENDED THINKING: Claude Code always redacts extended-thinking
# content in its OTel export (api_request_body / api_response_body events) --
# no env var unredacts it, confirmed against Anthropic's own docs. If you need
# thinking traces logged, that only works via llmproxy's native /v1/messages
# passthrough with an llmproxy-issued API key (ANTHROPIC_API_KEY pointed at
# llmproxy instead of `claude login`), not this OAuth/telemetry path. Token
# counts and prompt/response text, which THIS script restores, are unaffected.
#
# Usage:
#   scripts/setup_claude_code_telemetry.sh <llmproxy-bearer-token> [endpoint] [rc-file]
#
# endpoint defaults to https://llmproxy.internal.example.org:11435
# rc-file defaults to ~/.bashrc (pass ~/.zshrc etc. for other shells)

set -euo pipefail

TOKEN="${1:?Usage: $0 <llmproxy-bearer-token> [endpoint] [rc-file]}"
ENDPOINT="${2:-https://llmproxy.internal.example.org:11435}"
RC_FILE="${3:-$HOME/.bashrc}"

START_MARKER="# --- llmproxy: OTEL Log and Token Counter (managed by setup_claude_code_telemetry.sh) ---"
END_MARKER="# --- end llmproxy OTEL block ---"

BLOCK=$(cat <<EOF
${START_MARKER}
export CLAUDE_CODE_ENABLE_TELEMETRY=1
export OTEL_LOGS_EXPORTER=otlp
export OTEL_EXPORTER_OTLP_PROTOCOL=http/json
export OTEL_EXPORTER_OTLP_ENDPOINT="${ENDPOINT}"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer ${TOKEN}"
export OTEL_LOG_USER_PROMPTS=1
export OTEL_LOG_ASSISTANT_RESPONSES=1
${END_MARKER}
EOF
)

if [ ! -f "$RC_FILE" ]; then
    echo "error: $RC_FILE does not exist" >&2
    exit 1
fi

if grep -qF "$START_MARKER" "$RC_FILE"; then
    echo "Existing llmproxy OTEL block found in $RC_FILE -- replacing it."
    TMP=$(mktemp)
    awk -v start="$START_MARKER" -v end="$END_MARKER" '
        $0 == start { skip=1 }
        !skip { print }
        $0 == end { skip=0 }
    ' "$RC_FILE" > "$TMP"
    mv "$TMP" "$RC_FILE"
fi

printf '\n%s\n' "$BLOCK" >> "$RC_FILE"
chmod 600 "$RC_FILE"
echo "Wrote llmproxy OTEL telemetry block to $RC_FILE (chmod 600 -- it now holds a bearer token)."

echo "Verifying $ENDPOINT/v1/logs accepts the token..."
CURL_OUT=$(curl -s -o /dev/null -w '%{http_code}' -X POST "${ENDPOINT}/v1/logs" \
    -H "Authorization: Bearer ${TOKEN}" -H "Content-Type: application/json" \
    -d '{"resourceLogs":[]}' --max-time 8 2>&1) || CURL_OUT="000"
CODE="$CURL_OUT"

if [ "$CODE" = "200" ]; then
    echo "OK: endpoint accepted the token (HTTP 200)."
elif [ "$CODE" = "000" ]; then
    echo "WARNING: could not verify -- if this fails with a TLS/cert error, the internal CA likely isn't in your trust store. Fix that (import the CA) rather than disabling verification; re-run \`curl -v ${ENDPOINT}/v1/logs\` to see the exact error." >&2
else
    echo "WARNING: endpoint returned HTTP $CODE -- check the token is a valid, unrevoked llmproxy client token." >&2
fi

echo "Run 'source ${RC_FILE}' (or open a new terminal) for this to take effect in your current shell."
echo "Any Claude Code session already running was started before this change and needs to be restarted to pick it up."
