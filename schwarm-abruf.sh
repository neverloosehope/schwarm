#!/usr/bin/env bash
# schwarm-abruf.sh — auf dem MAC. Holt den Stand vom VPS und zeigt ihn an.
#
# VPS unten eintragen. Setzt voraus, dass "ssh $VPS" ohne Passwort geht
# (ssh-copy-id), sonst haengt der Aufruf beim Anmelden.

VPS="dein-vps"                       # z.B. lutz@203.0.113.7
ZIEL="/opt/schwarm"
LOG="$HOME/Projects/schwarm/stand.txt"

mkdir -p "$(dirname "$LOG")"

if ! AUSGABE=$(ssh -o ConnectTimeout=10 -o BatchMode=yes "$VPS" \
      "$ZIEL/.venv/bin/python $ZIEL/schwarm.py status" 2>&1); then
  AUSGABE="VPS nicht erreichbar:
$AUSGABE"
fi

printf '%s\n\n--- abgerufen %s ---\n' "$AUSGABE" "$(date '+%d.%m. %H:%M')" > "$LOG"

# Kurzmeldung oben rechts
KOPF=$(echo "$AUSGABE" | grep -E "Letzte Auswertung|nicht erreichbar|Noch keine" | head -1)
osascript -e "display notification \"${KOPF:-Stand abgerufen}\" with title \"Schwarm\"" 2>/dev/null || true

echo "$AUSGABE"
