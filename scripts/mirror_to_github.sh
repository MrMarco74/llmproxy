#!/bin/bash
# Voller Snapshot-Resync des internen Repos (Standard: lokales main, oder der
# als $1 übergebene Commit) auf den privaten
# GitHub-Mirror (github.com/MrMarco74/llmproxy). Mirrort den committeten
# Stand, nicht das Arbeitsverzeichnis -- unstaged/uncommittete lokale
# Änderungen landen nie im Mirror. Wird normalerweise automatisch über den
# pre-push-Hook angestoßen (s. scripts/install-git-hooks.sh), kann aber auch
# manuell aufgerufen werden. Nie HEAD: ein Push eines Feature-Branches darf
# nicht als GitHub-main erscheinen.
set -euo pipefail

SOURCE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MIRROR_DIR="${MIRROR_DIR:-$HOME/Documents/github/llmproxy}"
LOG_PREFIX="[mirror_to_github]"

# Pfade, die NIE in den Mirror dürfen -- zusätzlich zu allem, was .gitignore
# ohnehin von HEAD fernhält.
EXCLUDE_PATTERNS=(
    ".env"
    "config/clients.yaml"
    "config/tokens.yaml"
    "config/.admin_token"
    "*.db"
    "*.db-journal"
)

if [ ! -d "$MIRROR_DIR/.git" ]; then
    echo "$LOG_PREFIX FEHLER: $MIRROR_DIR ist kein Git-Repo. Abbruch." >&2
    exit 1
fi

cd "$SOURCE_ROOT"
REF="${1:-refs/heads/main}"
git rev-parse --verify -q "$REF^{commit}" >/dev/null || { echo "$LOG_PREFIX unbekannter Ref $REF" >&2; exit 1; }
COMMIT_SHA="$(git rev-parse --short "$REF")"
COMMIT_DATE="$(git log -1 --format=%cd --date=short "$REF")"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

git archive "$REF" | tar -x -C "$TMP_DIR"

for pattern in "${EXCLUDE_PATTERNS[@]}"; do
    find "$TMP_DIR" -path "$TMP_DIR/$pattern" -delete 2>/dev/null || true
done

SECRET_PATTERN="BEGIN (RSA |OPENSSH |PGP )?PRIVATE KEY"
if grep -rIlE "$SECRET_PATTERN" "$TMP_DIR" >/dev/null 2>&1; then
    echo "$LOG_PREFIX WARNUNG: privater Schlüssel gefunden, Sync abgebrochen:" >&2
    grep -rIlE "$SECRET_PATTERN" "$TMP_DIR" >&2
    exit 1
fi

# Interne Hostnamen/Domains beim Spiegeln durch Platzhalter ersetzen. Die
# Liste liegt bewusst NICHT im Repo (sie wäre selbst das Leck), sondern in
# $MIRROR_REWRITE_FILE, je Zeile "alt|neu". Fehlt sie: Abbruch (fail closed).
REWRITE_FILE="${MIRROR_REWRITE_FILE:-$HOME/.config/mirror-rewrite}"
if [ ! -r "$REWRITE_FILE" ]; then
    echo "$LOG_PREFIX FEHLER: $REWRITE_FILE fehlt, Sync abgebrochen." >&2
    exit 1
fi
while IFS='|' read -r alt neu; do
    [ -n "$alt" ] || continue
    { grep -rIlF -- "$alt" "$TMP_DIR" 2>/dev/null || true; } | while read -r f; do
        ALT="$alt" NEU="$neu" perl -pi -e 's/\Q$ENV{ALT}\E/$ENV{NEU}/gi' "$f"
    done
    if grep -rIliF -- "$alt" "$TMP_DIR" >/dev/null 2>&1; then
        echo "$LOG_PREFIX FEHLER: Ersetzung unvollständig, Sync abgebrochen." >&2
        exit 1
    fi
done < "$REWRITE_FILE"

# Kunden-/Sperrbegriffe (gleiche Liste wie bei den yads-Spiegeln).
DENYLIST_FILE="${YADS_MIRROR_DENYLIST_FILE:-$HOME/.yads/mirror-denylist}"
if [ ! -r "$DENYLIST_FILE" ]; then
    echo "$LOG_PREFIX FEHLER: $DENYLIST_FILE fehlt, Sync abgebrochen." >&2
    exit 1
fi
if grep -rIliE -- "$(head -n1 "$DENYLIST_FILE")" "$TMP_DIR" >/dev/null 2>&1; then
    echo "$LOG_PREFIX FEHLER: Sperrbegriff gefunden, Sync abgebrochen." >&2
    exit 1
fi

# Mirror-Arbeitsverzeichnis auf den gefilterten Stand bringen (voller Resync).
rsync -a --delete --exclude='.git' "$TMP_DIR"/ "$MIRROR_DIR"/

cd "$MIRROR_DIR"
git add -A
if git diff --cached --quiet; then
    echo "$LOG_PREFIX keine Änderungen, nichts zu committen."
    exit 0
fi

git commit -q -m "Sync von internem Repo @ ${COMMIT_SHA} (${COMMIT_DATE})"
git push origin main
echo "$LOG_PREFIX Mirror aktualisiert (Quelle: ${COMMIT_SHA})."
