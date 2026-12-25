#!/bin/bash
# Snapshot-Spiegel des internen Repos auf den öffentlichen GitHub-Mirror
# github.com/MrMarco74/llmproxy. Jeder Lauf erzeugt GENAU EINEN Commit auf
# GitHub-main mit dem gefilterten Baum des übergebenen Commits (Standard:
# lokales main). Die interne Historie (Autoren, Nachrichten, alte Stände)
# verlässt das Haus nie.
#
#   scripts/mirror_to_github.sh [<commit>]        -> main spiegeln
#   scripts/mirror_to_github.sh --tag vX.Y.Z      -> Tag-Stand spiegeln und
#                                                    den Snapshot-Commit taggen
#
# Filter (alle fail closed):
#   - EXCLUDE_PATTERNS unten (nie im Mirror)
#   - ~/.config/mirror-rewrite        "alt|neu"        (feste Strings, ohne Groß/klein)
#   - ~/.config/mirror-rewrite-regex  "perl-regex|neu" (Hostnamen, Pfade)
#   - ~/.yads/mirror-denylist         Sperrbegriffe (Zeile 1 = Regex) -> Abbruch
#   - private Schlüssel / Tokens                                  -> Abbruch
# Die Listen liegen bewusst NICHT im Repo, sie wären selbst das Leck.
unset -f grep 2>/dev/null || true

# Aus einem Hook gestartet erbt das Skript GIT_DIR & Co. In einem Worktree ist
# GIT_DIR absolut: alle git-Befehle im Spiegel-Klon träfen dann das interne Repo.
unset $(git rev-parse --local-env-vars)
set -euo pipefail

REPO_NAME="llmproxy"
SOURCE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MIRROR_DIR="${MIRROR_DIR:-$HOME/Documents/github/$REPO_NAME}"
LOG_PREFIX="[mirror_to_github]"
EXCLUDE_PATTERNS=(
    ".env"
    ".gitlab-ci.yml"
    ".claude"
    ".history"
    ".remember"
    "config/clients.yaml"
    "config/tokens.yaml"
    "config/.admin_token"
    "*.db"
    "*.db-journal"
)

TAG=""
if [ "${1:-}" = "--tag" ]; then
    TAG="${2:?Tag fehlt}"
    [[ "$TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "$LOG_PREFIX Tag muss vX.Y.Z sein" >&2; exit 1; }
    REF="refs/tags/$TAG"
else
    REF="${1:-refs/heads/main}"
fi

if [ ! -d "$MIRROR_DIR/.git" ]; then
    echo "$LOG_PREFIX FEHLER: $MIRROR_DIR ist kein Git-Repo (git clone https://github.com/MrMarco74/$REPO_NAME.git \"$MIRROR_DIR\")." >&2
    exit 1
fi

cd "$SOURCE_ROOT"
git rev-parse --verify -q "$REF^{commit}" >/dev/null || { echo "$LOG_PREFIX unbekannter Ref $REF" >&2; exit 1; }
COMMIT_SHA="$(git rev-parse --short "$REF^{commit}")"
COMMIT_DATE="$(git log -1 --format=%cd --date=short "$REF")"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
git archive "$REF" | tar -x -C "$TMP_DIR"
# find -path: "*" passt auch über "/" hinweg, "*.db" trifft also jede Tiefe.
for pattern in "${EXCLUDE_PATTERNS[@]}"; do
    find "$TMP_DIR" -mindepth 1 -path "$TMP_DIR/$pattern" -prune -exec rm -rf {} +
done

abbruch() { echo "$LOG_PREFIX FEHLER: $*, Sync abgebrochen." >&2; exit 1; }

if grep -rIlE -- "-----BEGIN [A-Z ]*PRIVATE KEY-----[[:space:]]*$|glpat-[A-Za-z0-9_-]{20,}|gh[pousr]_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{40,}" "$TMP_DIR" >&2; then
    abbruch "privater Schlüssel oder Token gefunden (Dateien oben)"
fi

REWRITE_FILE="${MIRROR_REWRITE_FILE:-$HOME/.config/mirror-rewrite}"
[ -r "$REWRITE_FILE" ] || abbruch "$REWRITE_FILE fehlt"
while IFS='|' read -r alt neu; do
    [ -n "$alt" ] || continue
    { grep -rIliF -- "$alt" "$TMP_DIR" 2>/dev/null || true; } | while read -r f; do
        ALT="$alt" NEU="$neu" perl -pi -e 's/\Q$ENV{ALT}\E/$ENV{NEU}/gi' "$f"
    done
    if grep -rIliF -- "$alt" "$TMP_DIR" >/dev/null 2>&1; then abbruch "Ersetzung unvollständig"; fi
done < "$REWRITE_FILE"

REGEX_FILE="${MIRROR_REWRITE_REGEX_FILE:-$HOME/.config/mirror-rewrite-regex}"
[ -r "$REGEX_FILE" ] || abbruch "$REGEX_FILE fehlt"
grep -vE '^[[:space:]]*(#|$)' "$REGEX_FILE" | while IFS= read -r zeile; do
    re="${zeile%|*}"; neu="${zeile##*|}"
    { grep -rIlP -- "$re" "$TMP_DIR" 2>/dev/null || true; } | while read -r f; do
        RE="$re" NEU="$neu" perl -pi -e 'BEGIN { $re = qr/$ENV{RE}/; $neu = $ENV{NEU} }
            s/$re/my @c = ($1, $2, $3); (my $r = $neu) =~ s{\$(\d)}{$c[$1-1] \/\/ ""}ge; $r/ge' "$f"
    done
    if grep -rIlP -- "$re" "$TMP_DIR" >/dev/null 2>&1; then abbruch "Regex-Ersetzung unvollständig"; fi
done

DENYLIST_FILE="${YADS_MIRROR_DENYLIST_FILE:-$HOME/.yads/mirror-denylist}"
[ -r "$DENYLIST_FILE" ] || abbruch "$DENYLIST_FILE fehlt"
if grep -rIliE -- "$(head -n1 "$DENYLIST_FILE")" "$TMP_DIR" >/dev/null 2>&1; then
    abbruch "Sperrbegriff gefunden"
fi

cd "$MIRROR_DIR"
git fetch -q origin main
git checkout -q -B main origin/main
rsync -a --delete --exclude='.git' "$TMP_DIR"/ "$MIRROR_DIR"/
git add -A
if git diff --cached --quiet; then
    echo "$LOG_PREFIX keine Änderungen am Baum."
else
    git -c user.name=MrMarco -c user.email=10140170+MrMarco74@users.noreply.github.com \
        commit -q -m "Sync von internem Repo @ ${COMMIT_SHA} (${COMMIT_DATE})"
    YADS_MIRROR_RUNNING=1 git push -q origin main
    echo "$LOG_PREFIX Mirror aktualisiert (Quelle: ${COMMIT_SHA})."
fi
if [ -n "$TAG" ]; then
    git -c user.name=MrMarco -c user.email=10140170+MrMarco74@users.noreply.github.com \
        tag -f -a "$TAG" -m "$TAG" HEAD
    YADS_MIRROR_RUNNING=1 git push -q -f origin "refs/tags/$TAG"
    echo "$LOG_PREFIX Tag $TAG gespiegelt."
fi
