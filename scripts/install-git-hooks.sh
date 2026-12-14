#!/bin/bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOOKS_DIR="$REPO_ROOT/.git/hooks"

if [ ! -d "$HOOKS_DIR" ]; then
    echo "Fehler: .git/hooks Verzeichnis nicht gefunden." >&2
    exit 1
fi

cat << 'HOOK_EOF' > "$HOOKS_DIR/pre-push"
#!/bin/bash
# Auto-installiert von scripts/install-git-hooks.sh
# Nur spiegeln, wenn main selbst gepusht wird (stdin: <local ref> <local sha> <remote ref> <remote sha>).
# Feature-Branches bleiben intern; der Mirror bekommt genau den Commit, der nach main geht.
REPO_ROOT="$(git rev-parse --show-toplevel)"
while read -r _lref lsha rref _rsha; do
    [ "$rref" = "refs/heads/main" ] || continue
    case "$lsha" in *[!0]*) ;; *) continue ;; esac   # main wird gelöscht: nichts zu spiegeln
    nohup "$REPO_ROOT/scripts/mirror_to_github.sh" "$lsha" >> "$REPO_ROOT/.git/mirror.log" 2>&1 &
    disown
done
exit 0
HOOK_EOF

chmod +x "$HOOKS_DIR/pre-push"
echo "Git-Hooks erfolgreich installiert."
