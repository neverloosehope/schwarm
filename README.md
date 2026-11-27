# Schwarm — Messlauf für pump.fun-Starts

Ein einzelner Python-Prozess. Phase 1 ist **ausschließlich Papier**: kein Wallet,
keine Signatur, keine Überweisung. Das Programm kann nicht kaufen, auch nicht
versehentlich — es gibt keinen Code, der eine Transaktion signiert.

## Was es tut

1. Nimmt neue Solana-Mints entgegen und merkt sich die Geburtszeit.
2. Wertet jeden Mint **exakt bei Alter 10 Minuten** aus — nicht „irgendwann
   danach". Alle Coins werden damit im selben Lebensalter gemessen.
3. **GUARD** sperrt (Betrugsabwehr). **BUNDLE, WHALE und HEAT** werden nur
   protokolliert, weil sie unbewiesene Vorteilsbehauptungen sind.
4. Jeder GUARD-Durchläufer kommt in die Messmenge und wird nach 24 Stunden
   nachgemessen. Ein toter Pool zählt als −100 %, nicht als „fehlt".
5. Nebenher läuft ein kleines Papierdepot mit höchstens 4 Positionen.
6. `bericht` zählt je Gate, ob die Verworfenen schlechter liefen als die
   Durchgelassenen.

Die Frage, die der Lauf beantworten soll: **trennt eines der beobachteten Gates
Gewinner von Verlierern, oder sortiert es nur aus?**

## Erst ohne Netz prüfen

```
python3 schwarm.py selftest
```

Braucht keine Internetverbindung und keine Pakete. Prüft die HEAT-Formel, die
GUARD-Logik, die Poolauswahl, die Ausstiegsleiter und die Tagesauswertung.
Alle Zeilen müssen „OK" melden.

## Auf einem VPS einrichten

```
git clone https://github.com/neverloosehope/schwarm /opt/schwarm
cd /opt/schwarm
cp config.example.json config.json
cp wallets.example.txt wallets.txt
sudo bash install_vps.sh
```

`install_vps.sh` legt Benutzer und Umgebung an, lässt den Selbsttest laufen,
**prüft die Datenquellen** und schaltet den Dienst nur ein, wenn sie antworten.
Tun sie es nicht, bricht es ab und zeigt die Antwort — lieber dort scheitern als
dreißig Tage lang „no data" protokollieren.

## Betrieb

```
python3 schwarm.py status     # läuft es, kommen Daten an, wie weit sind die 30 Tage
python3 schwarm.py bericht    # Tagesauswertung je Gate
python3 schwarm.py lauf       # Dauerbetrieb (macht der systemd-Dienst)
```

Bei `status` ist die wichtigste Zeile **„Ausstehend"** — die Zahl der angelegten
24-Stunden-Messungen. Eine wird nur angelegt, wenn ein Coin einen Preis bekommen
hat. Klettert sie, funktioniert der Kreislauf.

Nach **30 gültigen Tagen** entscheidet die Abzählung je Gate:

| positive Tage | Befund | Folge |
|---|---|---|
| 21 oder mehr | das Gate trennt | darf ab Phase 2 sperren |
| 15 bis 20 | nichts gezeigt | bleibt beobachtend |
| 14 oder weniger | es sortiert die besseren aus | ersatzlos streichen |

## Die wichtigste Regel

**Während der 30 Tage wird `config.json` nicht geändert.** Keine Schwelle, kein
Mindestalter, keine Haltedauer.

Das Programm merkt sich einen Fingerabdruck der Konfiguration. Ändert sich etwas,
schreibt es eine Warnung ins Protokoll und setzt den Beginn auf heute zurück.
Unbequem und genau deshalb so gebaut: sonst justiert man nach, bis das Ergebnis
gefällt, und misst am Ende den eigenen Geschmack.

Deshalb stehen `config.json` und `wallets.txt` in `.gitignore`. Im Repository
liegen nur `config.example.json` und `wallets.example.txt`. **Ein `git pull`
rührt die laufenden Einstellungen nicht an.**

## Dateien

| Datei | Inhalt |
|---|---|
| `schwarm.py` | das Programm |
| `config.example.json` | Vorlage für alle Zahlen |
| `wallets.example.txt` | Vorlage für WHALE, mit Pflicht-Herkunftszeile |
| `install_vps.sh` | Einrichtung auf einem Debian/Ubuntu-Server |
| `schwarm.service` | Dienst-Einheit für systemd |
| `schwarm-abruf.sh` | holt den Stand vom VPS auf den Mac |
| `de.lutz.schwarm*.plist` | launchd-Einheiten für macOS |

Nicht im Repository: `schwarm.sqlite` (alle Messdaten) und `schwarm.log`. Die
gehören dem Server.

## wallets.txt

Die erste Zeile muss ein Kommentar sein, der sagt, **nach welcher Regel** die
Liste gefüllt wurde, mit Datum. Fehlt sie, wertet das Programm WHALE nicht aus
und sagt das beim Start.

Grund: Wallets aus vergangenen Gewinnern zu ernten ist eine Auswahl nach dem
Ergebnis — derselbe Rückschaufehler, den die ganze Messung vermeiden soll. Und
Wallets, die strukturell bei frischen Starts früh dabei sind, sind Bündler und
Sniper, also die Gegenseite.

## Was das Programm nicht kann

- kaufen, verkaufen, signieren, Geld bewegen
- einen Rug rechtzeitig erkennen: der ist eine einzige Transaktion, die
  15-Sekunden-Schleife sieht ihn, wenn der Pool schon leer ist
- sagen, ob sich das lohnt — das soll die Messung beantworten, nicht das Programm
