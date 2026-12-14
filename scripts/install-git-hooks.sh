#!/bin/bash
set -euo pipefail
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOOKS_DIR="$REPO_ROOT/.git/hooks"
[ -d "$HOOKS_DIR" ] || { echo "Fehler: .git/hooks nicht gefunden." >&2; exit 1; }
cat << 'HOOK_EOF' > "$HOOKS_DIR/pre-push"
#!/bin/bash
# Auto-installiert von scripts/install-git-hooks.sh
# Spiegelt nur Pushes nach main und vX.Y.Z-Tags (Snapshot, siehe scripts/mirror_to_github.sh).
[ -n "${YADS_MIRROR_RUNNING:-}" ] && exit 0
REPO_ROOT="$(git rev-parse --show-toplevel)"
while read -r _lref lsha rref _rsha; do
    case "$lsha" in *[!0]*) ;; *) continue ;; esac   # Löschen: nichts zu spiegeln
    case "$rref" in
        refs/heads/main) ARGS=("$lsha") ;;
        refs/tags/v[0-9]*) ARGS=(--tag "${rref#refs/tags/}") ;;
        *) continue ;;
    esac
    # Hook läuft VOR dem Push: kurz warten, damit der interne Push zuerst durch ist.
    nohup bash -c 'sleep 5; exec "$0" "$@"' "$REPO_ROOT/scripts/mirror_to_github.sh" "${ARGS[@]}" >> "$REPO_ROOT/.git/mirror.log" 2>&1 &
    disown
done
exit 0
HOOK_EOF
chmod +x "$HOOKS_DIR/pre-push"
echo "Git-Hooks erfolgreich installiert."
