#!/usr/bin/env bash
# install_vps.sh — auf dem VPS ausfuehren (Debian/Ubuntu).
#
#   scp schwarm.py config.json wallets.txt schwarm.service install_vps.sh dein-vps:/tmp/
#   ssh dein-vps "sudo bash /tmp/install_vps.sh"
#
# Das Skript bricht ab, wenn eine der drei Datenquellen nicht antwortet.
# Lieber hier scheitern als dreissig Tage lang "no data" protokollieren.

set -euo pipefail

ZIEL=/opt/schwarm
BENUTZER=schwarm
# Ein beliebiger existierender Mint nur zum Antworttest:
TESTMINT=${TESTMINT:-So11111111111111111111111111111111111111112}

echo "== 1. Pakete =="
apt-get update -qq
apt-get install -y -qq python3 python3-venv curl jq

echo "== 2. Benutzer und Verzeichnis =="
id -u "$BENUTZER" >/dev/null 2>&1 || useradd --system --home "$ZIEL" --shell /usr/sbin/nologin "$BENUTZER"
mkdir -p "$ZIEL"
for f in schwarm.py config.json wallets.txt; do
  [ -f "/tmp/$f" ] && cp "/tmp/$f" "$ZIEL/"
done
[ -f "$ZIEL/schwarm.py" ] || { echo "FEHLER: schwarm.py fehlt in $ZIEL"; exit 1; }

echo "== 3. Python-Umgebung =="
python3 -m venv "$ZIEL/.venv"
"$ZIEL/.venv/bin/pip" install --quiet --upgrade pip
"$ZIEL/.venv/bin/pip" install --quiet httpx websockets

echo "== 4. Selbsttest (ohne Netz) =="
"$ZIEL/.venv/bin/python" "$ZIEL/schwarm.py" selftest | tail -2

echo "== 5. Die drei Datenquellen =="
pruefe() {
  local name="$1" url="$2" erwartet="$3"
  printf "   %-14s " "$name"
  if out=$(curl -sS --max-time 15 "$url" 2>&1) && echo "$out" | grep -Eq "$erwartet"; then
    echo "antwortet"
  else
    echo "KEINE BRAUCHBARE ANTWORT"
    echo "      -> $(echo "$out" | head -c 200)"
    return 1
  fi
}

FEHLT=0
pruefe "DexScreener" \
  "https://api.dexscreener.com/token-pairs/v1/solana/$TESTMINT" \
  "priceUsd" || FEHLT=1
pruefe "Rugcheck" \
  "https://api.rugcheck.xyz/v1/tokens/$TESTMINT/report" \
  "mintAuthority|markets|risks|tokenMeta" || FEHLT=1 && true
if [ "$FEHLT" -ne 0 ]; then
  echo "      Hinweis: der Testmint ist Wrapped SOL. Schlaegt NUR Rugcheck fehl,"
  echo "      kann es am Mint liegen. Mit TESTMINT=<echter pump.fun-Mint> erneut"
  echo "      laufen lassen, bevor du die Adresse fuer falsch haeltst."
fi

if [ "$FEHLT" -ne 0 ]; then
  echo
  echo "ABBRUCH: mindestens eine Adresse antwortet nicht wie erwartet."
  echo "Der Dienst wird NICHT eingeschaltet. Adresse in config.json pruefen,"
  echo "dann dieses Skript erneut laufen lassen."
  exit 1
fi

echo "== 6. Dienst einrichten =="
chown -R "$BENUTZER:$BENUTZER" "$ZIEL"
cp /tmp/schwarm.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now schwarm

sleep 5
echo
systemctl --no-pager --lines=5 status schwarm || true
echo
echo "Fertig. Stand abrufen:"
echo "  $ZIEL/.venv/bin/python $ZIEL/schwarm.py status"
