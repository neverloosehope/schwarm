#!/usr/bin/env python3
"""
schwarm.py — Messlauf fuer pump.fun-Starts. Phase 1: ausschliesslich Papier.

Ein einzelner Prozess. Kein Agentengeruest, kein Sprachmodell, kein Wallet.

Was er tut:
  1. nimmt neue Mints entgegen und merkt sich ihre Geburtszeit
  2. wertet jeden Mint EXAKT bei Alter 10 Minuten aus (nicht "irgendwann danach")
  3. GUARD sperrt. BUNDLE, WHALE und HEAT werden nur protokolliert
  4. jeder GUARD-Durchlaeufer kommt in die Messmenge und wird nach 24 h nachgemessen
  5. ein kleines Papierdepot (hoechstens 4 Positionen) laeuft nebenher mit
  6. taeglich wird je Gate gezaehlt, ob die Verworfenen schlechter liefen

Grundsaetze, die im Code durchgehalten werden:
  - KEIN nacktes except. Jeder gefangene Fehler wird benannt und protokolliert.
  - Fehlt ein Wert, heisst er None und wird als "fehlt" gespeichert. Nie geraten.
  - Jeder Zustand, der einen Neustart ueberleben muss, steht in SQLite.
  - Papierausstiege werden zum Preis des tatsaechlichen Abrufs gebucht,
    nie zum Ausloesepreis.

Start:
    python3 schwarm.py selftest     # prueft die Rechnungen, braucht kein Netz
    python3 schwarm.py lauf         # Dauerbetrieb
    python3 schwarm.py status       # ein Blick: laeuft es, kommen Daten an
    python3 schwarm.py seite        # schreibt web/index.html fuer den Webserver
    python3 schwarm.py bericht      # Tagesauswertung auf die Konsole

Vor dem ersten Dauerlauf: die Endpunkte in config.json pruefen. Siehe LIESMICH.md.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import statistics
import sys
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

LOG = logging.getLogger("schwarm")

# Alle Pfade haengen am Ort des Skripts, nicht am Arbeitsverzeichnis.
BASIS = Path(__file__).resolve().parent


def bei_skript(p: str | os.PathLike[str]) -> Path:
    q = Path(p)
    return q if q.is_absolute() else BASIS / q

# --------------------------------------------------------------------------
# 1. Konfiguration
# --------------------------------------------------------------------------
# Alle Zahlen stehen hier und nicht im Code verstreut. Waehrend eines laufenden
# 30-Tage-Abschnitts wird hier NICHTS geaendert; jede Aenderung setzt die
# Zaehlung zurueck (siehe lauf_pruefen()).


@dataclass
class Config:
    # --- Zulauf -----------------------------------------------------------
    auswertung_bei_alter_min: float = 10.0   # exakt dieses Alter, nicht "ab"
    min_liq_usd: float = 20_000.0
    feed_art: str = "pumpportal"             # "pumpportal" | "dexscreener"
    feed_ws_url: str = "wss://pumpportal.fun/api/data"
    feed_poll_url: str = "https://api.dexscreener.com/token-profiles/latest/v1"
    feed_poll_sek: float = 30.0

    # --- Datenquellen -----------------------------------------------------
    dex_paare_url: str = "https://api.dexscreener.com/token-pairs/v1/solana/{mint}"
    rugcheck_url: str = "https://api.rugcheck.xyz/v1/tokens/{mint}/report"

    # --- Abrufgrenzen (Anfragen pro Minute, geteilt ueber den ganzen Prozess)
    limit_dexscreener_pm: int = 240          # dokumentiert 300, Sicherheitsabstand
    limit_rugcheck_pm: int = 60              # unbestaetigt, vorsichtig gewaehlt
    http_timeout_sek: float = 12.0

    # --- GUARD (sperrt) ---------------------------------------------------
    lp_gesperrt_min_pct: float = 90.0
    honeypot_min_kaeufe_1h: int = 20

    # --- Beobachtete Schwellen (sperren in Phase 1 NICHT) -----------------
    s_insider_max_pct: float = 20.0
    s_dev_max_pct: float = 5.0
    s_top10_max_pct: float = 30.0
    s_heat_min: float = 3.0
    s_aend_1h_max_pct: float = 300.0
    s_whale_min_n: int = 3

    # --- Messung ----------------------------------------------------------
    horizont_stunden: float = 24.0
    verspaetung_tolerant_min: float = 60.0   # schlief der Rechner, ist eine
                                             # 30-Stunden-Messung keine 24-Stunden-Messung
    tag_min_je_gruppe: int = 5               # sonst ist der Tag ungueltig
    tage_bis_entscheidung: int = 30
    positive_tage_fuer_ja: int = 21
    positive_tage_fuer_nein: int = 14

    # --- Papierdepot ------------------------------------------------------
    ticket_usd: float = 25.0
    max_offen: int = 4
    tagesverlust_halt_usd: float = -50.0
    stop_pct: float = -50.0                  # gibt den Platz frei, schuetzt kein Kapital
    stufe1_pct: float = 50.0
    stufe1_anteil: float = 0.40
    stufe2_pct: float = 150.0
    stufe2_anteil: float = 0.40
    trail_pct: float = -30.0                 # vom Hoechststand
    zeitstop_stunden: float = 6.0
    zeitstop_mindest_pct: float = 20.0
    ausstiegspruefung_sek: float = 15.0
    tote_position_nach_versuchen: int = 40  # 40 x 15 s = 10 Minuten ohne Preis
                                           # -> Pool gilt als tot, Platz wird frei

    # --- Kosten (auch im Papier) -----------------------------------------
    gebuehr_pct: float = 1.25                # Bonding Curve, je Seite.
                                             # Nach der Graduierung waeren es 0,25 %
                                             # (PumpSwap) — aber ein 10 Minuten alter
                                             # Coin ist so gut wie nie graduiert.
    prioritaetsgebuehr_usd: float = 0.02     # Schaetzung je Transaktion

    # --- Ablage -----------------------------------------------------------
    db_pfad: str = "schwarm.sqlite"
    faellig_pruefung_sek: float = 60.0

    @staticmethod
    def laden(pfad: str | os.PathLike[str]) -> "Config":
        p = bei_skript(pfad)
        if not p.exists():
            c = Config()
            p.write_text(json.dumps(asdict(c), indent=2, ensure_ascii=False), "utf-8")
            LOG.info("config.json neu angelegt mit Standardwerten: %s", p)
            return c
        try:
            roh = json.loads(p.read_text("utf-8"))
        except (OSError, json.JSONDecodeError) as fehler:
            raise SystemExit(f"config.json ist nicht lesbar: {fehler}") from fehler
        bekannt = {f.name for f in Config.__dataclass_fields__.values()}
        unbekannt = set(roh) - bekannt
        if unbekannt:
            raise SystemExit(f"config.json kennt unbekannte Schluessel: {sorted(unbekannt)}")
        return Config(**roh)

    def fingerabdruck(self) -> str:
        """Erkennt, ob waehrend eines Laufs an den Zahlen gedreht wurde."""
        import hashlib

        roh = json.dumps(asdict(self), sort_keys=True).encode("utf-8")
        return hashlib.sha256(roh).hexdigest()[:16]


# --------------------------------------------------------------------------
# 2. Reine Rechnungen — ohne Netz, ohne Datenbank, vollstaendig testbar
# --------------------------------------------------------------------------


def heat_berechnen(v5: Optional[float], v1h: Optional[float],
                   alter_min: float) -> Optional[float]:
    """
    HEAT, korrigiert.

    Die Vorlage rechnete:  v5 / (v1h / 12)
    Das setzt voraus, dass der Coin mindestens eine Stunde alt ist. Bei zehn
    Minuten teilt es durch zwoelf, obwohl nur zwei Fuenfminutenabschnitte
    existieren — ein voellig gleichmaessiger Coin ergibt dann 6,0 statt 1,0.

    Hier wird das letzte Fuenfminutenfenster gegen die Zeit DAVOR gemessen:

        t_vor = min(alter, 60) - 5
        v_vor = v1h - v5            (bei alter < 60 ist v1h das Gesamtvolumen)
        heat  = (v5 / 5) / (v_vor / t_vor)

    Ein gleichmaessiger Coin ergibt 1,0 in jedem Alter.
    Fehlt etwas oder ist das Vorlauffenster leer: None, keine Ersatzannahme.
    """
    if v5 is None or v1h is None:
        return None
    t_vor = min(alter_min, 60.0) - 5.0
    if t_vor < 5.0:
        return None
    v_vor = v1h - v5
    if v_vor <= 0.0:
        return None
    return (v5 / 5.0) / (v_vor / t_vor)


def heat_alt_berechnen(v5: Optional[float], v1h: Optional[float]) -> Optional[float]:
    """Die Formel der Vorlage. Nur fuer den Vergleich im Selbsttest."""
    if v5 is None or v1h is None or v1h <= 0:
        return None
    return v5 / (v1h / 12.0)


@dataclass
class GuardErgebnis:
    durch: bool
    grund: str = ""


def guard_pruefen(rc: dict[str, Any], dx: dict[str, Any], cfg: Config,
                  ticker_konflikt: bool) -> GuardErgebnis:
    """
    Die einzige sperrende Stufe. Sie behauptet nicht, Gewinner zu erkennen —
    sie prueft, ob ein Kauf ueberhaupt rueckgaengig gemacht werden kann.
    Reihenfolge wie in der Vorlage, plus Copycat-Erkennung.
    """
    if rc.get("rugged") is True:
        return GuardErgebnis(False, "already rugged")

    mint_auth = rc.get("mintAuthority")
    if mint_auth:
        return GuardErgebnis(False, "mint open")

    freeze_auth = rc.get("freezeAuthority")
    if freeze_auth:
        return GuardErgebnis(False, "freeze open")

    for risiko in rc.get("risks") or []:
        if str(risiko.get("level", "")).lower() == "danger":
            return GuardErgebnis(False, f"danger: {risiko.get('name', 'unbenannt')}")

    lp = lp_gesperrt_pct(rc)
    if lp is None:
        return GuardErgebnis(False, "no data: lp")
    if lp < cfg.lp_gesperrt_min_pct:
        return GuardErgebnis(False, f"LP unlocked {lp:.0f}%")

    kaeufe = (dx.get("txns", {}).get("h1", {}) or {}).get("buys")
    verkaeufe = (dx.get("txns", {}).get("h1", {}) or {}).get("sells")
    if kaeufe is None or verkaeufe is None:
        return GuardErgebnis(False, "no data: txns")
    if kaeufe >= cfg.honeypot_min_kaeufe_1h and verkaeufe == 0:
        return GuardErgebnis(False, "honeypot")

    if ticker_konflikt:
        return GuardErgebnis(False, "copycat CA")

    return GuardErgebnis(True, "")


def lp_gesperrt_pct(rc: dict[str, Any]) -> Optional[float]:
    """Anteil gesperrter oder verbrannter Liquiditaet im groessten Pool."""
    maerkte = rc.get("markets") or []
    bester: Optional[float] = None
    groesste_liq = -1.0
    for markt in maerkte:
        lp = markt.get("lp") or {}
        liq = lp.get("lpLockedUSD")
        anteil = lp.get("lpLockedPct")
        if anteil is None:
            continue
        liq_wert = float(liq) if isinstance(liq, (int, float)) else 0.0
        if liq_wert > groesste_liq:
            groesste_liq = liq_wert
            bester = float(anteil)
    return bester


def halter_anteile(rc: dict[str, Any]) -> dict[str, Optional[float]]:
    """
    BUNDLE-Zahlen. Pools und Locker gehoeren nicht zu den Haltern — sie sind
    kein Wal, sondern die Liquiditaet selbst.
    """
    roh = rc.get("topHolders") or []
    echte = [h for h in roh
             if not (h.get("isLiquidityPool") or h.get("isLocker") or h.get("isPool"))]

    def pct(h: dict[str, Any]) -> float:
        wert = h.get("pct")
        return float(wert) if isinstance(wert, (int, float)) else 0.0

    top10 = sum(pct(h) for h in sorted(echte, key=pct, reverse=True)[:10]) if echte else None
    insider = sum(pct(h) for h in echte if h.get("insider")) if echte else None

    creator = rc.get("creator")
    dev = None
    if creator:
        for h in echte:
            if h.get("address") == creator or h.get("owner") == creator:
                dev = pct(h)
                break
        if dev is None:
            dev = 0.0

    return {"insider_pct": insider, "dev_pct": dev, "top10_pct": top10,
            "n_halter": float(len(echte)) if echte else None}


def dex_kennzahlen(paar: dict[str, Any]) -> dict[str, Optional[float]]:
    """Die Felder, die aus dem tiefsten DexScreener-Pool gebraucht werden."""

    def f(x: Any) -> Optional[float]:
        return float(x) if isinstance(x, (int, float)) else (
            float(x) if isinstance(x, str) and _zahl(x) else None)

    liq = (paar.get("liquidity") or {}).get("usd")
    vol = paar.get("volume") or {}
    txn = paar.get("txns") or {}
    m5 = txn.get("m5") or {}
    aend = paar.get("priceChange") or {}
    return {
        "preis_usd": f(paar.get("priceUsd")),
        "mcap_usd": f(paar.get("marketCap") or paar.get("fdv")),
        "liq_usd": f(liq),
        "v5": f(vol.get("m5")),
        "v1h": f(vol.get("h1")),
        "kauf_5m": f(m5.get("buys")),
        "verkauf_5m": f(m5.get("sells")),
        "aend_1h_pct": f(aend.get("h1")),
        "erstellt_ms": f(paar.get("pairCreatedAt")),
    }


def _zahl(s: str) -> bool:
    try:
        float(s)
    except ValueError:
        return False
    return True


def tiefster_pool(paare: Iterable[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """
    Das Paar mit der groessten Liquiditaet. Fehlt die Angabe bei allen
    Paaren, wird trotzdem das erste genommen und nicht None zurueckgegeben:
    ein frisch indexiertes Bonding-Curve-Paar hat oft noch keine
    Liquiditaetszahl, aber sehr wohl einen Preis.
    """
    bester = None
    beste_liq = float("-inf")
    for p in paare:
        liq = (p.get("liquidity") or {}).get("usd")
        wert = float(liq) if isinstance(liq, (int, float)) else float("-inf")
        if bester is None or wert > beste_liq:
            beste_liq = wert
            bester = p
    return bester


# --- Papierdepot: die Ausstiegsleiter --------------------------------------


@dataclass
class Ausstieg:
    anteil: float          # Bruchteil der URSPRUENGLICHEN Position
    grund: str


def ausstiege_pruefen(einstieg: float, kurs: float, hoechst: float,
                      rest_anteil: float, stufe1_weg: bool, stufe2_weg: bool,
                      stunden_offen: float, cfg: Config) -> list[Ausstieg]:
    """
    Gibt zurueck, was bei DIESEM Abruf verkauft wird. Der Preis, zu dem
    gebucht wird, ist immer der uebergebene 'kurs' — also der Preis des
    tatsaechlichen Abrufs, nie der Ausloesepreis. Sonst wird das
    Papierergebnis systematisch zu gut.
    """
    if rest_anteil <= 0.0:
        return []
    gewinn_pct = (kurs / einstieg - 1.0) * 100.0
    raus: list[Ausstieg] = []

    if gewinn_pct <= cfg.stop_pct:
        return [Ausstieg(rest_anteil, "stop")]

    if stufe1_weg and stufe2_weg:
        vom_hoch = (kurs / hoechst - 1.0) * 100.0
        if vom_hoch <= cfg.trail_pct:
            return [Ausstieg(rest_anteil, "trail")]

    if stunden_offen >= cfg.zeitstop_stunden and gewinn_pct < cfg.zeitstop_mindest_pct:
        return [Ausstieg(rest_anteil, "dead money")]

    if not stufe1_weg and gewinn_pct >= cfg.stufe1_pct:
        raus.append(Ausstieg(min(cfg.stufe1_anteil, rest_anteil), "stufe1"))
    if not stufe2_weg and gewinn_pct >= cfg.stufe2_pct:
        offen = rest_anteil - sum(a.anteil for a in raus)
        raus.append(Ausstieg(min(cfg.stufe2_anteil, max(offen, 0.0)), "stufe2"))
    return [a for a in raus if a.anteil > 0.0]


def nettoerloes(ticket: float, anteil: float, einstieg: float, kurs: float,
                cfg: Config) -> float:
    """Erloes eines Teilverkaufs nach Gebuehr und Prioritaetsgebuehr."""
    brutto = ticket * anteil * (kurs / einstieg)
    return brutto * (1.0 - cfg.gebuehr_pct / 100.0) - cfg.prioritaetsgebuehr_usd


def einsatz_mit_kosten(ticket: float, cfg: Config) -> float:
    """Was ein Kauf tatsaechlich kostet."""
    return ticket * (1.0 + cfg.gebuehr_pct / 100.0) + cfg.prioritaetsgebuehr_usd


# --- Tagesauswertung je Gate ----------------------------------------------


def gate_tag_auswerten(zeilen: list[dict[str, Any]], gate: str, schwelle: str,
                       sperrt, cfg: Config) -> dict[str, Any]:
    """
    Teilt die Coins eines Tages in "haette dieses Gate gesperrt" und
    "haette es durchgelassen" und vergleicht die Mediane der 24-Stunden-
    Veraenderung. 'sperrt' ist eine Funktion Zeile -> bool | None.
    None heisst: fuer diese Zeile nicht entscheidbar, sie faellt heraus.
    """
    durch: list[float] = []
    gesperrt: list[float] = []
    ohne_urteil = 0
    for z in zeilen:
        aend = z.get("aenderung_pct")
        if aend is None:
            continue
        urteil = sperrt(z)
        if urteil is None:
            ohne_urteil += 1
            continue
        (gesperrt if urteil else durch).append(float(aend))

    if len(durch) < cfg.tag_min_je_gruppe or len(gesperrt) < cfg.tag_min_je_gruppe:
        return {"gate": gate, "schwelle": schwelle, "n_durch": len(durch),
                "n_gesperrt": len(gesperrt), "med_durch_pct": None,
                "med_gesperrt_pct": None, "diff_pp": None,
                "positiv": "ungueltig", "ohne_urteil": ohne_urteil}

    md = statistics.median(durch)
    mg = statistics.median(gesperrt)
    diff = md - mg
    return {"gate": gate, "schwelle": schwelle, "n_durch": len(durch),
            "n_gesperrt": len(gesperrt), "med_durch_pct": round(md, 2),
            "med_gesperrt_pct": round(mg, 2), "diff_pp": round(diff, 2),
            "positiv": "ja" if diff > 0 else "nein", "ohne_urteil": ohne_urteil}


GATES = [
    ("BUNDLE", "insider>20", lambda z, c: None if z.get("insider_pct") is None
     else z["insider_pct"] > c.s_insider_max_pct),
    ("BUNDLE", "dev>5", lambda z, c: None if z.get("dev_pct") is None
     else z["dev_pct"] > c.s_dev_max_pct),
    ("BUNDLE", "top10>30", lambda z, c: None if z.get("top10_pct") is None
     else z["top10_pct"] > c.s_top10_max_pct),
    ("HEAT", "heat<3", lambda z, c: None if z.get("heat") is None
     else z["heat"] < c.s_heat_min),
    ("HEAT", "aend1h>300", lambda z, c: None if z.get("aend_1h_pct") is None
     else z["aend_1h_pct"] > c.s_aend_1h_max_pct),
    ("WHALE", "n<3", lambda z, c: None if z.get("whale_n") is None
     else z["whale_n"] < c.s_whale_min_n),
]


# --------------------------------------------------------------------------
# 3. Ablage — alles, was einen Neustart ueberleben muss
# --------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS coins (
  mint TEXT PRIMARY KEY, ticker TEXT, zeit TEXT NOT NULL, tag TEXT NOT NULL,
  alter_min REAL, liq_usd REAL, preis_usd REAL, mcap_usd REAL,
  guard TEXT, guard_grund TEXT,
  insider_pct REAL, dev_pct REAL, top10_pct REAL,
  heat REAL, kv_5m REAL, aend_1h_pct REAL,
  whale_n REAL, whale_exit TEXT,
  entscheidung TEXT, fehlende_felder TEXT
);
CREATE TABLE IF NOT EXISTS faellig (
  mint TEXT PRIMARY KEY, faellig_um TEXT NOT NULL, erledigt INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS ergebnis (
  mint TEXT PRIMARY KEY, tag TEXT NOT NULL, preis_dann REAL, preis_jetzt REAL,
  aenderung_pct REAL, pool_tot TEXT, gemessen_um TEXT, verspaetung_min REAL
);
CREATE TABLE IF NOT EXISTS positionen (
  mint TEXT PRIMARY KEY, ticker TEXT, auf_um TEXT, einstieg REAL,
  hoechst REAL, rest_anteil REAL, stufe1 INTEGER DEFAULT 0,
  stufe2 INTEGER DEFAULT 0, eingesetzt REAL, erloest REAL DEFAULT 0, offen INTEGER DEFAULT 1,
  zu_um TEXT, fehlversuche INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS buchungen (
  id INTEGER PRIMARY KEY AUTOINCREMENT, mint TEXT, zeit TEXT, art TEXT,
  anteil REAL, kurs REAL, betrag REAL, grund TEXT
);
CREATE TABLE IF NOT EXISTS gesehen (mint TEXT PRIMARY KEY, zuerst TEXT);
CREATE TABLE IF NOT EXISTS ticker_index (ticker TEXT, mint TEXT, zeit TEXT);
CREATE TABLE IF NOT EXISTS nodata (
  id INTEGER PRIMARY KEY AUTOINCREMENT, zeit TEXT, mint TEXT, dienst TEXT, grund TEXT
);
CREATE TABLE IF NOT EXISTS lauf (
  schluessel TEXT PRIMARY KEY, wert TEXT
);
CREATE TABLE IF NOT EXISTS zulauf_luecken (
  id INTEGER PRIMARY KEY AUTOINCREMENT, von TEXT, bis TEXT, minuten REAL, tag TEXT
);
CREATE INDEX IF NOT EXISTS idx_coins_tag ON coins(tag);
CREATE INDEX IF NOT EXISTS idx_faellig ON faellig(erledigt, faellig_um);
"""


class Ablage:
    def __init__(self, pfad: str) -> None:
        self.db = sqlite3.connect(str(bei_skript(pfad)), timeout=30.0)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        # Nachruesten, falls die Datenbank aus einer aelteren Fassung stammt.
        try:
            self.db.execute("ALTER TABLE ergebnis ADD COLUMN verspaetung_min REAL")
        except sqlite3.OperationalError as fehler:
            if "duplicate column" not in str(fehler).lower():
                raise
        for spalte, art in (("zu_um", "TEXT"), ("fehlversuche", "INTEGER DEFAULT 0")):
            try:
                self.db.execute(f"ALTER TABLE positionen ADD COLUMN {spalte} {art}")
            except sqlite3.OperationalError as fehler:
                if "duplicate column" not in str(fehler).lower():
                    raise
        self.db.commit()

    def schliessen(self) -> None:
        self.db.commit()
        self.db.close()

    # --- Lauf-Metadaten ---------------------------------------------------
    def zulauf_merken(self, zustand: str, seit: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO lauf VALUES ('zulauf_zustand', ?)",
                        (zustand,))
        self.db.execute("INSERT OR REPLACE INTO lauf VALUES ('zulauf_seit', ?)",
                        (seit,))
        self.db.commit()

    def zulauf_zustand(self) -> tuple[str, Optional[str]]:
        z = self.db.execute(
            "SELECT wert FROM lauf WHERE schluessel='zulauf_zustand'").fetchone()
        t = self.db.execute(
            "SELECT wert FROM lauf WHERE schluessel='zulauf_seit'").fetchone()
        return (z["wert"] if z else "unbekannt"), (t["wert"] if t else None)

    def zulauf_luecke(self, von: str, bis: str) -> None:
        """Haelt eine abgeschlossene Unterbrechung fest — als Tatsache, die
        spaeter bei der Beurteilung eines Messtags sichtbar ist."""
        try:
            minuten = (datetime.fromisoformat(bis)
                       - datetime.fromisoformat(von)).total_seconds() / 60.0
        except ValueError:
            return
        self.db.execute(
            "INSERT INTO zulauf_luecken (von, bis, minuten, tag) VALUES (?,?,?,?)",
            (von, bis, round(minuten, 1), von[:10]))
        self.db.commit()

    def lauf_pruefen(self, cfg: Config) -> None:
        """
        Merkt sich den Fingerabdruck der Konfiguration. Wurde an den Zahlen
        gedreht, beginnt die Zaehlung bei null — sichtbar, nicht heimlich.
        """
        neu = cfg.fingerabdruck()
        row = self.db.execute(
            "SELECT wert FROM lauf WHERE schluessel='fingerabdruck'").fetchone()
        heute = datetime.now(timezone.utc).date().isoformat()
        if row is None:
            self.db.execute("INSERT INTO lauf VALUES ('fingerabdruck', ?)", (neu,))
            self.db.execute("INSERT INTO lauf VALUES ('beginn', ?)", (heute,))
            self.db.commit()
            LOG.info("Neuer Lauf, Beginn %s, Fingerabdruck %s", heute, neu)
            return
        if row["wert"] != neu:
            LOG.warning("ACHTUNG: config.json wurde geaendert. Die 30-Tage-Zaehlung "
                        "beginnt am %s von vorn. Alter Fingerabdruck %s, neuer %s",
                        heute, row["wert"], neu)
            self.db.execute("UPDATE lauf SET wert=? WHERE schluessel='fingerabdruck'",
                            (neu,))
            self.db.execute("UPDATE lauf SET wert=? WHERE schluessel='beginn'", (heute,))
            self.db.commit()

    # --- Zulauf -----------------------------------------------------------
    def schon_gesehen(self, mint: str) -> bool:
        return self.db.execute("SELECT 1 FROM gesehen WHERE mint=?",
                               (mint,)).fetchone() is not None

    def merken(self, mint: str) -> None:
        self.db.execute("INSERT OR IGNORE INTO gesehen VALUES (?,?)",
                        (mint, jetzt_iso()))
        self.db.commit()

    def ticker_konflikt(self, ticker: str, mint: str) -> bool:
        if not ticker:
            return False
        row = self.db.execute(
            "SELECT mint FROM ticker_index WHERE ticker=? AND mint<>? LIMIT 1",
            (ticker, mint)).fetchone()
        self.db.execute("INSERT INTO ticker_index VALUES (?,?,?)",
                        (ticker, mint, jetzt_iso()))
        self.db.commit()
        return row is not None

    def nodata(self, mint: str, dienst: str, grund: str) -> None:
        self.db.execute("INSERT INTO nodata (zeit,mint,dienst,grund) VALUES (?,?,?,?)",
                        (jetzt_iso(), mint, dienst, grund))
        self.db.commit()

    # --- Messmenge --------------------------------------------------------
    def coin_schreiben(self, z: dict[str, Any]) -> None:
        spalten = ("mint,ticker,zeit,tag,alter_min,liq_usd,preis_usd,mcap_usd,"
                   "guard,guard_grund,insider_pct,dev_pct,top10_pct,heat,kv_5m,"
                   "aend_1h_pct,whale_n,whale_exit,entscheidung,fehlende_felder")
        platz = ",".join("?" * len(spalten.split(",")))
        werte = [z.get(s) for s in spalten.split(",")]
        self.db.execute(f"INSERT OR REPLACE INTO coins ({spalten}) VALUES ({platz})",
                        werte)
        self.db.commit()

    def faellig_setzen(self, mint: str, um: datetime) -> None:
        self.db.execute("INSERT OR REPLACE INTO faellig (mint,faellig_um,erledigt) "
                        "VALUES (?,?,0)", (mint, um.isoformat()))
        self.db.commit()

    def faellige(self, jetzt: datetime, grenze: int = 50) -> list[str]:
        rows = self.db.execute(
            "SELECT mint FROM faellig WHERE erledigt=0 AND faellig_um<=? LIMIT ?",
            (jetzt.isoformat(), grenze)).fetchall()
        return [r["mint"] for r in rows]

    def faellig_um(self, mint: str) -> Optional[datetime]:
        row = self.db.execute("SELECT faellig_um FROM faellig WHERE mint=?",
                              (mint,)).fetchone()
        return datetime.fromisoformat(row["faellig_um"]) if row else None

    def ergebnis_schreiben(self, mint: str, tag: str, dann: Optional[float],
                           jetzt_preis: Optional[float], aend: Optional[float],
                           tot: str, verspaetung_min: Optional[float] = None) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO ergebnis VALUES (?,?,?,?,?,?,?,?)",
            (mint, tag, dann, jetzt_preis, aend, tot, jetzt_iso(), verspaetung_min))
        self.db.execute("UPDATE faellig SET erledigt=1 WHERE mint=?", (mint,))
        self.db.commit()

    def preis_beim_urteil(self, mint: str) -> tuple[Optional[float], str]:
        row = self.db.execute("SELECT preis_usd,tag FROM coins WHERE mint=?",
                              (mint,)).fetchone()
        if row is None:
            return None, datetime.now(timezone.utc).date().isoformat()
        return row["preis_usd"], row["tag"]

    def tag_zeilen(self, tag: str) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT c.*, e.aenderung_pct, e.verspaetung_min FROM coins c "
            "JOIN ergebnis e ON e.mint=c.mint WHERE c.tag=?", (tag,)).fetchall()
        return [dict(r) for r in rows]

    # --- Papierdepot ------------------------------------------------------
    def offene(self) -> list[dict[str, Any]]:
        rows = self.db.execute("SELECT * FROM positionen WHERE offen=1").fetchall()
        return [dict(r) for r in rows]

    def position_auf(self, mint: str, ticker: str, einstieg: float,
                     eingesetzt: float) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO positionen "
            "(mint,ticker,auf_um,einstieg,hoechst,rest_anteil,stufe1,stufe2,"
            "eingesetzt,erloest,offen) VALUES (?,?,?,?,?,1.0,0,0,?,0,1)",
            (mint, ticker, jetzt_iso(), einstieg, einstieg, eingesetzt))
        self.db.execute(
            "INSERT INTO buchungen (mint,zeit,art,anteil,kurs,betrag,grund) "
            "VALUES (?,?,'kauf',1.0,?,?,'guard go')",
            (mint, jetzt_iso(), einstieg, -eingesetzt))
        self.db.commit()

    def position_aendern(self, mint: str, **felder: Any) -> None:
        if not felder:
            return
        satz = ",".join(f"{k}=?" for k in felder)
        self.db.execute(f"UPDATE positionen SET {satz} WHERE mint=?",
                        [*felder.values(), mint])
        self.db.commit()

    def buchung(self, mint: str, art: str, anteil: float, kurs: float,
                betrag: float, grund: str) -> None:
        self.db.execute(
            "INSERT INTO buchungen (mint,zeit,art,anteil,kurs,betrag,grund) "
            "VALUES (?,?,?,?,?,?,?)",
            (mint, jetzt_iso(), art, anteil, kurs, betrag, grund))
        self.db.commit()

    def realisiert_heute(self) -> float:
        """
        NUR abgeschlossene Trades. Ein offener Kauf ist kein Verlust.
        Vorher summierte das auch die Kaeufe: nach zwei Eroeffnungen griff
        die Tagesverlustgrenze und es wurde nichts mehr gekauft.
        """
        heute = datetime.now(timezone.utc).date().isoformat()
        row = self.db.execute(
            "SELECT COALESCE(SUM(erloest - eingesetzt),0) AS s FROM positionen "
            "WHERE offen=0 AND zu_um LIKE ?", (heute + "%",)).fetchone()
        return float(row["s"])

    def depot_stand(self) -> dict[str, float]:
        """Gebundenes Geld und realisiertes Ergebnis getrennt ausweisen."""
        offen = self.db.execute(
            "SELECT COALESCE(SUM(eingesetzt),0) AS s, COUNT(*) AS n "
            "FROM positionen WHERE offen=1").fetchone()
        zu = self.db.execute(
            "SELECT COALESCE(SUM(erloest - eingesetzt),0) AS s, COUNT(*) AS n "
            "FROM positionen WHERE offen=0").fetchone()
        return {"gebunden": float(offen["s"]), "n_offen": float(offen["n"]),
                "realisiert": float(zu["s"]), "n_zu": float(zu["n"])}


def jetzt_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------
# 4. Netz — ein geteilter Strichzettel je Dienst
# --------------------------------------------------------------------------


class Strichzettel:
    """
    Token-Bucket. Ein einziger Prozess kann mitzaehlen, wie viele Anfragen in
    der laufenden Minute schon gestellt wurden, und wartet rechtzeitig kurz.
    Ueber mehrere Agenten verteilt ginge das nicht — und jede Abweisung wuerde
    zu einer 'no data'-Zeile, also zu einem Coin, der aus der Stichprobe
    faellt, ohne dass es am Coin liegt.
    """

    def __init__(self, pro_minute: int) -> None:
        self.rate = pro_minute / 60.0
        self.vorrat = float(pro_minute)
        self.max = float(pro_minute)
        self.zuletzt = time.monotonic()
        self.sperre = asyncio.Lock()

    async def marke(self) -> None:
        async with self.sperre:
            while True:
                jetzt = time.monotonic()
                self.vorrat = min(self.max, self.vorrat + (jetzt - self.zuletzt) * self.rate)
                self.zuletzt = jetzt
                if self.vorrat >= 1.0:
                    self.vorrat -= 1.0
                    return
                await asyncio.sleep((1.0 - self.vorrat) / self.rate)


class Netz:
    def __init__(self, cfg: Config, ablage: Ablage) -> None:
        import httpx  # erst hier, damit selftest ohne httpx laeuft

        self.cfg = cfg
        self.ablage = ablage
        self.client = httpx.AsyncClient(
            timeout=cfg.http_timeout_sek,
            headers={"accept": "application/json", "user-agent": "schwarm/1.0"})
        self.zettel = {
            "dexscreener": Strichzettel(cfg.limit_dexscreener_pm),
            "rugcheck": Strichzettel(cfg.limit_rugcheck_pm),
        }

    async def schliessen(self) -> None:
        await self.client.aclose()

    async def holen(self, dienst: str, url: str, mint: str = "") -> Optional[Any]:
        """Gibt None zurueck, wenn etwas nicht geklappt hat. Nie geraten."""
        import httpx

        await self.zettel[dienst].marke()
        try:
            antwort = await self.client.get(url)
        except (httpx.TimeoutException, httpx.TransportError) as fehler:
            self.ablage.nodata(mint, dienst, f"verbindung: {type(fehler).__name__}")
            return None
        if antwort.status_code == 429:
            self.ablage.nodata(mint, dienst, "429 abgewiesen")
            return None
        if antwort.status_code >= 400:
            self.ablage.nodata(mint, dienst, f"http {antwort.status_code}")
            return None
        try:
            return antwort.json()
        except ValueError as fehler:
            self.ablage.nodata(mint, dienst, f"kein json: {fehler}")
            return None


# --------------------------------------------------------------------------
# 5. Der Prozess
# --------------------------------------------------------------------------


class Schwarm:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.ablage = Ablage(cfg.db_pfad)
        self.ablage.lauf_pruefen(cfg)
        self.netz = Netz(cfg, self.ablage)
        self.wallets = self._wallets_laden()
        self.laeuft = True

    def _wallets_laden(self) -> set[str]:
        """
        wallets.txt. Die erste Zeile MUSS ein Kommentar mit der Herkunftsregel
        sein. Fehlt sie, wird WHALE gar nicht ausgewertet — sonst misst man
        eine Liste, von der niemand mehr weiss, wie sie entstanden ist.
        """
        p = bei_skript("wallets.txt")
        if not p.exists():
            LOG.warning("wallets.txt fehlt. WHALE bleibt leer.")
            return set()
        zeilen = p.read_text("utf-8").splitlines()
        if not zeilen or not zeilen[0].lstrip().startswith("#"):
            LOG.warning("wallets.txt hat keine Herkunftszeile (#...). "
                        "WHALE wird NICHT ausgewertet.")
            return set()
        LOG.info("wallets.txt Herkunft: %s", zeilen[0].strip())
        return {z.strip() for z in zeilen[1:] if z.strip() and not z.startswith("#")}

    # --- Zulauf -----------------------------------------------------------

    async def zulauf(self) -> None:
        """
        Nimmt neue Mints entgegen und legt fuer jeden eine Eieruhr auf exakt
        das Auswertungsalter. So wird JEDER Coin im selben Alter gemessen.
        Ein Fuenfminutentakt wuerde die Coins zwischen 10 und 15 Minuten
        erwischen — genau in der Spanne, in der sich der Preis am staerksten
        bewegt. Dann vergleicht man Lebensabschnitte statt Coins.
        """
        if self.cfg.feed_art == "pumpportal":
            await self._zulauf_ws()
        else:
            await self._zulauf_poll()

    def _zulauf_weg(self) -> None:
        if getattr(self, "_weg_seit", None) is None:
            self._weg_seit = jetzt_iso()
            self.ablage.zulauf_merken("getrennt", self._weg_seit)

    def _zulauf_da(self) -> None:
        nun = jetzt_iso()
        seit = getattr(self, "_weg_seit", None)
        if seit is None:
            # Nach einem Neustart steht der letzte Zustand nur in der Ablage.
            zustand, gespeichert = self.ablage.zulauf_zustand()
            if zustand == "getrennt":
                seit = gespeichert
        if seit:
            self.ablage.zulauf_luecke(seit, nun)
            LOG.info("Zulauf wieder da, Unterbrechung seit %s", seit)
        self._weg_seit = None
        self.ablage.zulauf_merken("verbunden", nun)

    async def _zulauf_ws(self) -> None:
        import websockets

        wartezeit = 10
        while self.laeuft:
            try:
                async with websockets.connect(self.cfg.feed_ws_url) as ws:
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    LOG.info("Zulauf verbunden: %s", self.cfg.feed_ws_url)
                    self._zulauf_da()
                    wartezeit = 10
                    async for roh in ws:
                        try:
                            nachricht = json.loads(roh)
                        except ValueError:
                            continue
                        await self._neuer_mint(nachricht)
            except (OSError, websockets.exceptions.WebSocketException) as fehler:
                self._zulauf_weg()
                LOG.warning("Zulauf abgerissen (%s), neuer Versuch in %d s",
                            type(fehler).__name__, wartezeit)
                await asyncio.sleep(wartezeit)
                wartezeit = min(wartezeit * 2, 300)

    async def _zulauf_poll(self) -> None:
        while self.laeuft:
            daten = await self.netz.holen("dexscreener", self.cfg.feed_poll_url)
            if isinstance(daten, list):
                for eintrag in daten:
                    if eintrag.get("chainId") == "solana":
                        await self._neuer_mint({"mint": eintrag.get("tokenAddress")})
            await asyncio.sleep(self.cfg.feed_poll_sek)

    async def _neuer_mint(self, nachricht: dict[str, Any]) -> None:
        mint = nachricht.get("mint") or nachricht.get("tokenAddress")
        if not mint or self.ablage.schon_gesehen(mint):
            return
        self.ablage.merken(mint)
        ticker = nachricht.get("symbol") or ""
        verzug = self.cfg.auswertung_bei_alter_min * 60.0
        asyncio.create_task(self._nach_verzug_auswerten(mint, ticker, verzug))

    async def _nach_verzug_auswerten(self, mint: str, ticker: str,
                                     verzug_sek: float) -> None:
        await asyncio.sleep(verzug_sek)
        try:
            await self.auswerten(mint, ticker)
        except asyncio.CancelledError:
            raise
        except (KeyError, TypeError, ValueError) as fehler:
            LOG.exception("Auswertung von %s fehlgeschlagen: %s", mint, fehler)
            self.ablage.nodata(mint, "intern", f"{type(fehler).__name__}: {fehler}")

    # --- Auswertung eines Mints ------------------------------------------

    async def auswerten(self, mint: str, ticker: str) -> None:
        fehlend: list[str] = []

        # Rugcheck EINMAL. Alle Pruefungen lesen dasselbe Objekt.
        rc = await self.netz.holen("rugcheck",
                                   self.cfg.rugcheck_url.format(mint=mint), mint)
        dx_roh = await self.netz.holen("dexscreener",
                                       self.cfg.dex_paare_url.format(mint=mint), mint)

        paare = dx_roh if isinstance(dx_roh, list) else (dx_roh or {}).get("pairs") or []
        paar = tiefster_pool(paare) if paare else None
        if paar is None:
            fehlend.append("dexscreener")
        if rc is None:
            fehlend.append("rugcheck")

        kz = dex_kennzahlen(paar) if paar else {k: None for k in (
            "preis_usd", "mcap_usd", "liq_usd", "v5", "v1h", "kauf_5m",
            "verkauf_5m", "aend_1h_pct", "erstellt_ms")}

        if kz["liq_usd"] is not None and kz["liq_usd"] < self.cfg.min_liq_usd:
            return  # zu duenn, gar nicht erst aufnehmen

        ticker = ticker or (paar or {}).get("baseToken", {}).get("symbol") or ""
        konflikt = self.ablage.ticker_konflikt(ticker, mint)

        if rc is None or paar is None:
            guard = GuardErgebnis(False, "no data")
        else:
            guard = guard_pruefen(rc, paar, self.cfg, konflikt)

        anteile = halter_anteile(rc) if rc else {
            "insider_pct": None, "dev_pct": None, "top10_pct": None, "n_halter": None}

        alter = self.cfg.auswertung_bei_alter_min
        heat = heat_berechnen(kz["v5"], kz["v1h"], alter)
        kv = None
        if kz["kauf_5m"] is not None and kz["verkauf_5m"]:
            kv = kz["kauf_5m"] / kz["verkauf_5m"]

        whale_n, whale_exit = self._whale(rc)

        entscheidung = "gekauft" if guard.durch else "verworfen"
        zeile = {
            "mint": mint, "ticker": ticker, "zeit": jetzt_iso(),
            "tag": datetime.now(timezone.utc).date().isoformat(),
            "alter_min": alter, "liq_usd": kz["liq_usd"], "preis_usd": kz["preis_usd"],
            "mcap_usd": kz["mcap_usd"], "guard": "GO" if guard.durch else "NO-GO",
            "guard_grund": guard.grund, "insider_pct": anteile["insider_pct"],
            "dev_pct": anteile["dev_pct"], "top10_pct": anteile["top10_pct"],
            "heat": heat, "kv_5m": kv, "aend_1h_pct": kz["aend_1h_pct"],
            "whale_n": whale_n, "whale_exit": whale_exit,
            "entscheidung": entscheidung,
            "fehlende_felder": ",".join(fehlend),
        }
        self.ablage.coin_schreiben(zeile)

        # Ohne Preis beim Urteil ist die Nachmessung dauerhaft unmoeglich:
        # DexScreener hat keinen Verlauf, man kann morgen nicht fragen, was
        # dieser Coin heute wert war.
        if kz["preis_usd"] is None:
            self.ablage.nodata(mint, "intern", "kein preis beim urteil")
            return

        faellig_um = datetime.now(timezone.utc) + timedelta(
            hours=self.cfg.horizont_stunden)
        self.ablage.faellig_setzen(mint, faellig_um)

        if guard.durch:
            self._vielleicht_kaufen(mint, ticker, kz["preis_usd"])

    def _whale(self, rc: Optional[dict[str, Any]]) -> tuple[Optional[float], Optional[str]]:
        if rc is None or not self.wallets:
            return None, None
        halter = {h.get("address") or h.get("owner")
                  for h in (rc.get("topHolders") or [])}
        treffer = len(self.wallets & {h for h in halter if h})
        return float(treffer), "nein"

    def _vielleicht_kaufen(self, mint: str, ticker: str, kurs: float) -> None:
        """
        Das Papierdepot nimmt in Ankunftsreihenfolge auf, solange ein Platz
        frei ist. Das ist bewusst keine Auswahl: jede Auswahl waere ein
        weiteres unbewiesenes Gate. Die MESSUNG umfasst ohnehin alle
        GUARD-Durchlaeufer, nicht nur die vier im Depot.
        """
        if self.ablage.realisiert_heute() <= self.cfg.tagesverlust_halt_usd:
            return
        if len(self.ablage.offene()) >= self.cfg.max_offen:
            return
        einsatz = einsatz_mit_kosten(self.cfg.ticket_usd, self.cfg)
        self.ablage.position_auf(mint, ticker, kurs, einsatz)
        LOG.info("PAPIERKAUF %s zu %.10f", ticker or mint[:8], kurs)

    # --- Ausstiegsschleife ------------------------------------------------

    async def ausstiege(self) -> None:
        while self.laeuft:
            offene = self.ablage.offene()
            for pos in offene:
                try:
                    await self._position_pruefen(pos)
                except asyncio.CancelledError:
                    raise
                except (KeyError, TypeError, ValueError, ZeroDivisionError) as fehler:
                    LOG.exception("Positionspruefung %s: %s", pos["mint"], fehler)
            await asyncio.sleep(self.cfg.ausstiegspruefung_sek)

    async def _position_pruefen(self, pos: dict[str, Any]) -> None:
        mint = pos["mint"]
        roh = await self.netz.holen("dexscreener",
                                    self.cfg.dex_paare_url.format(mint=mint), mint)
        paare = roh if isinstance(roh, list) else (roh or {}).get("pairs") or []
        paar = tiefster_pool(paare) if paare else None
        kz = dex_kennzahlen(paar) if paar else {"preis_usd": None}
        kurs = kz["preis_usd"]

        if kurs is None or kurs <= 0:
            # Ohne Preis kein Urteil — aber NICHT endlos warten. Stirbt der
            # Pool, und das ist hier der Normalfall, wuerde die Position den
            # Platz sonst fuer immer belegen. Nach vier Leichen handelt das
            # Papierdepot nicht mehr. Genau das ist am 27.11. passiert.
            versuche = int(pos.get("fehlversuche") or 0) + 1
            if versuche < self.cfg.tote_position_nach_versuchen:
                self.ablage.position_aendern(mint, fehlversuche=versuche)
                return
            rest = float(pos["rest_anteil"])
            self.ablage.buchung(mint, "verkauf", rest, 0.0, 0.0, "pool_tot")
            self.ablage.position_aendern(
                mint, rest_anteil=0.0, offen=0, zu_um=jetzt_iso())
            LOG.info("AUSSTIEG %s pool_tot nach %d Versuchen ohne Preis",
                     pos.get("ticker") or mint[:8], versuche)
            return

        if pos.get("fehlversuche"):
            self.ablage.position_aendern(mint, fehlversuche=0)

        hoechst = max(float(pos["hoechst"]), kurs)
        if hoechst != pos["hoechst"]:
            self.ablage.position_aendern(mint, hoechst=hoechst)

        offen_seit = datetime.fromisoformat(pos["auf_um"])
        stunden = (datetime.now(timezone.utc) - offen_seit).total_seconds() / 3600.0

        raus = ausstiege_pruefen(
            einstieg=float(pos["einstieg"]), kurs=kurs, hoechst=hoechst,
            rest_anteil=float(pos["rest_anteil"]),
            stufe1_weg=bool(pos["stufe1"]), stufe2_weg=bool(pos["stufe2"]),
            stunden_offen=stunden, cfg=self.cfg)

        for a in raus:
            # Gebucht wird zu 'kurs' — dem Preis DIESES Abrufs, nicht zum
            # Ausloesepreis. Zwischen zwei Abrufen liegen 15 Sekunden, und bei
            # diesen Werten kann dazwischen ein Drittel liegen.
            erloes = nettoerloes(self.cfg.ticket_usd, a.anteil,
                                 float(pos["einstieg"]), kurs, self.cfg)
            self.ablage.buchung(mint, "verkauf", a.anteil, kurs, erloes, a.grund)
            neu_rest = float(pos["rest_anteil"]) - a.anteil
            felder: dict[str, Any] = {
                "rest_anteil": max(neu_rest, 0.0),
                "erloest": float(pos["erloest"]) + erloes,
            }
            if a.grund == "stufe1":
                felder["stufe1"] = 1
            if a.grund == "stufe2":
                felder["stufe2"] = 1
            if felder["rest_anteil"] <= 1e-9:
                felder["offen"] = 0
                felder["zu_um"] = jetzt_iso()
            self.ablage.position_aendern(mint, **felder)
            pos = {**pos, **felder}
            LOG.info("AUSSTIEG %s %s %.0f%% zu %.10f -> %.2f USD",
                     pos.get("ticker") or mint[:8], a.grund, a.anteil * 100, kurs, erloes)

    # --- Nachmessung ------------------------------------------------------

    async def nachmessen(self) -> None:
        """
        Jede Minute nachsehen, welche 24-Stunden-Messungen faellig sind.
        Die Liste steht in der Datenbank, nicht im Arbeitsspeicher: ein
        Neustart um drei Uhr nachts darf sie nicht verschlucken, sonst sieht
        der Tag hinterher vollstaendig aus und ist es nicht.
        """
        while self.laeuft:
            jetzt = datetime.now(timezone.utc)
            for mint in self.ablage.faellige(jetzt):
                try:
                    await self._einen_nachmessen(mint)
                except asyncio.CancelledError:
                    raise
                except (KeyError, TypeError, ValueError) as fehler:
                    LOG.exception("Nachmessung %s: %s", mint, fehler)
                await asyncio.sleep(0.2)
            await asyncio.sleep(self.cfg.faellig_pruefung_sek)

    async def _einen_nachmessen(self, mint: str) -> None:
        # Wie spaet ist diese Messung dran? Auf einem Rechner, der nachts
        # schlaeft, wird aus 24 Stunden leicht 32 — und das ist dann keine
        # 24-Stunden-Messung mehr, sondern eine andere Groesse.
        soll = self.ablage.faellig_um(mint)
        verspaetung = None if soll is None else max(
            (datetime.now(timezone.utc) - soll).total_seconds() / 60.0, 0.0)
        if verspaetung is not None and verspaetung > self.cfg.verspaetung_tolerant_min:
            LOG.warning("Nachmessung %s ist %.0f Minuten zu spaet — wird markiert",
                        mint[:8], verspaetung)
        dann, tag = self.ablage.preis_beim_urteil(mint)
        if dann is None or dann <= 0:
            self.ablage.ergebnis_schreiben(mint, tag, None, None, None, "fehlt", verspaetung)
            return
        roh = await self.netz.holen("dexscreener",
                                    self.cfg.dex_paare_url.format(mint=mint), mint)
        paare = roh if isinstance(roh, list) else (roh or {}).get("pairs") or []
        paar = tiefster_pool(paare) if paare else None

        # Toter Pool zaehlt als minus 100 Prozent. NICHT als "fehlt" und nicht
        # weglassen: sonst misst man nur die Ueberlebenden und holt sich genau
        # den Rueckschaufehler zurueck, den die Messung vermeiden soll.
        if paar is None:
            self.ablage.ergebnis_schreiben(mint, tag, dann, 0.0, -100.0, "ja", verspaetung)
            return
        kz = dex_kennzahlen(paar)
        jetzt_preis = kz["preis_usd"]
        liq = kz["liq_usd"]
        if jetzt_preis is None or (liq is not None and liq < 100.0):
            self.ablage.ergebnis_schreiben(mint, tag, dann, 0.0, -100.0, "ja", verspaetung)
            return
        aend = (jetzt_preis / dann - 1.0) * 100.0
        self.ablage.ergebnis_schreiben(mint, tag, dann, jetzt_preis,
                                       round(aend, 4), "nein", verspaetung)

    # --- Lauf -------------------------------------------------------------

    async def lauf(self) -> None:
        aufgaben = [asyncio.create_task(self.zulauf()),
                    asyncio.create_task(self.ausstiege()),
                    asyncio.create_task(self.nachmessen())]
        LOG.info("Schwarm laeuft. Phase 1: nur Papier, kein Wallet.")
        try:
            await asyncio.gather(*aufgaben)
        except asyncio.CancelledError:
            LOG.info("Beende.")
        finally:
            self.laeuft = False
            for a in aufgaben:
                a.cancel()
            await self.netz.schliessen()
            self.ablage.schliessen()


# --------------------------------------------------------------------------
# 6. Bericht
# --------------------------------------------------------------------------


def bericht(cfg: Config, tag: Optional[str] = None) -> str:
    ablage = Ablage(cfg.db_pfad)
    tag = tag or (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    alle_zeilen = ablage.tag_zeilen(tag)
    # Eine Messung, die deutlich zu spaet kam, misst einen anderen Horizont.
    # Sie bleibt in der Datenbank, zaehlt aber nicht mit.
    zeilen = [z for z in alle_zeilen
              if (z.get("verspaetung_min") or 0.0) <= cfg.verspaetung_tolerant_min]
    zu_spaet = len(alle_zeilen) - len(zeilen)
    aus: list[str] = [f"Tag {tag} — {len(zeilen)} nachgemessene Coins", ""]
    if zu_spaet:
        aus.append(f"ACHTUNG: {zu_spaet} Messungen kamen mehr als "
                   f"{cfg.verspaetung_tolerant_min:.0f} Minuten zu spaet und zaehlen "
                   f"nicht mit. Lief der Rechner durch?")
        aus.append("")
    if not zeilen:
        aus.append("Keine nachgemessenen Coins. Entweder laeuft der Lauf noch "
                   "keine 24 Stunden, oder der Zulauf steht.")
        ablage.schliessen()
        return "\n".join(aus)

    alle = [z["aenderung_pct"] for z in zeilen if z.get("aenderung_pct") is not None]
    tot = sum(1 for z in zeilen if z.get("aenderung_pct") == -100.0)
    aus.append(f"Median aller GUARD-Durchlaeufer: {statistics.median(alle):+.1f} %")
    aus.append(f"Davon tote Pools: {tot} von {len(alle)} "
               f"({tot / len(alle) * 100:.0f} %)")
    spaet = [z["verspaetung_min"] for z in zeilen if z.get("verspaetung_min")]
    if spaet:
        aus.append(f"Groesste Verspaetung unter den gezaehlten: "
                   f"{max(spaet):.0f} Minuten")
    aus.append("")
    aus.append(f"{'Gate':8} {'Schwelle':12} {'durch':>6} {'gesperrt':>9} "
               f"{'med durch':>10} {'med gesp':>9} {'diff':>7}  positiv")
    for gate, schwelle, pruef in GATES:
        e = gate_tag_auswerten(zeilen, gate, schwelle,
                               lambda z, p=pruef: p(z, cfg), cfg)
        md = "fehlt" if e["med_durch_pct"] is None else f"{e['med_durch_pct']:+.1f}"
        mg = "fehlt" if e["med_gesperrt_pct"] is None else f"{e['med_gesperrt_pct']:+.1f}"
        df = "fehlt" if e["diff_pp"] is None else f"{e['diff_pp']:+.1f}"
        aus.append(f"{gate:8} {schwelle:12} {e['n_durch']:>6} {e['n_gesperrt']:>9} "
                   f"{md:>10} {mg:>9} {df:>7}  {e['positiv']}")
    ablage.schliessen()
    return "\n".join(aus)


def status(cfg: Config) -> str:
    """
    Ein Blick beim Hochklappen des Rechners. Beantwortet drei Fragen:
    laeuft es noch, kommen Daten an, und wie weit sind die 30 Tage.
    """
    ablage = Ablage(cfg.db_pfad)
    db = ablage.db
    jetzt = datetime.now(timezone.utc)
    heute = jetzt.date().isoformat()
    gestern = (jetzt.date() - timedelta(days=1)).isoformat()
    aus: list[str] = [f"Schwarm — Stand {jetzt.strftime('%Y-%m-%d %H:%M')} UTC", ""]

    beginn = db.execute("SELECT wert FROM lauf WHERE schluessel='beginn'").fetchone()
    fp = db.execute("SELECT wert FROM lauf WHERE schluessel='fingerabdruck'").fetchone()
    if beginn:
        tage = (jetzt.date() - datetime.fromisoformat(beginn["wert"]).date()).days
        aus.append(f"Lauf seit {beginn['wert']} ({tage} Tage), "
                   f"Einstellungen {fp['wert'] if fp else '?'}")

    letzte = db.execute("SELECT MAX(zeit) AS z FROM coins").fetchone()["z"]
    if letzte:
        alter_min = (jetzt - datetime.fromisoformat(letzte)).total_seconds() / 60.0
        marke = "" if alter_min < 15 else "   <-- LAEUFT DER PROZESS NOCH?"
        aus.append(f"Letzte Auswertung vor {alter_min:.0f} Minuten{marke}")
    else:
        aus.append("Noch keine einzige Auswertung.   <-- LAEUFT DER PROZESS NOCH?")
    aus.append("")

    for name, tag in (("Heute", heute), ("Gestern", gestern)):
        r = db.execute("SELECT COUNT(*) AS n, SUM(guard='GO') AS go "
                       "FROM coins WHERE tag=?", (tag,)).fetchone()
        aus.append(f"{name:12} {r['n'] or 0:>5} geprueft, "
                   f"{r['go'] or 0:>4} durch GUARD")

    offen = db.execute("SELECT COUNT(*) AS n FROM faellig WHERE erledigt=0").fetchone()
    aus.append(f"{'Ausstehend':12} {offen['n']:>5} Nachmessungen")

    vor1h = (jetzt - timedelta(hours=1)).isoformat()
    ausfall = db.execute("SELECT dienst, COUNT(*) AS n FROM nodata WHERE zeit>? "
                         "GROUP BY dienst", (vor1h,)).fetchall()
    if ausfall:
        teile = ", ".join(f"{r['dienst']} {r['n']}" for r in ausfall)
        aus.append(f"{'Ausfaelle':12} {sum(r['n'] for r in ausfall):>5} "
                   f"in der letzten Stunde ({teile})")
    else:
        aus.append(f"{'Ausfaelle':12} {0:>5} in der letzten Stunde")

    zl = zulauf_lage(db, jetzt, heute)
    if zl["weg_min"] is not None:
        aus.append(f"{'Zulauf':12} {'WEG':>5} seit {zl['weg_min']:.0f} Minuten"
                   f"   <-- KEINE NEUEN COINS")
    else:
        aus.append(f"{'Zulauf':12} {zl['zustand']:>5}")
    aus.append(f"{'Luecke':12} {zl['luecke_heute']:>5.0f} Minuten ohne Zulauf heute")
    wz = wallets_zahl()
    if wz == 0:
        aus.append(f"{'WHALE':12} {'AUS':>5} wallets.txt ohne Eintrag — "
                   f"das Gate misst nichts")
    else:
        aus.append(f"{'WHALE':12} {wz:>5} Adressen in wallets.txt")
    aus.append("")

    d = ablage.depot_stand()
    aus.append(f"Papierdepot  {int(d['n_offen'])} von {cfg.max_offen} offen, "
               f"{d['gebunden']:.2f} USD darin gebunden")
    aus.append(f"             realisiert {d['realisiert']:+.2f} USD aus "
               f"{int(d['n_zu'])} abgeschlossenen Trades")

    tage_mit = db.execute("SELECT COUNT(DISTINCT tag) AS n FROM ergebnis").fetchone()
    aus.append(f"Tage mit Nachmessungen: {tage_mit['n']} von "
               f"{cfg.tage_bis_entscheidung} — ob ein Tag gueltig ist, sagt 'bericht'")

    ablage.schliessen()
    return "\n".join(aus)


# ---------------------------------------------------------------------------
# 7b. Seite — eine statische HTML-Datei aus der Datenbank
# ---------------------------------------------------------------------------
# Kein Webserver, kein Port, kein Prozess, der abstuerzen kann. Ein Timer ruft
# das hier alle paar Minuten auf, Caddy liefert die Datei aus. Faellt die
# Erzeugung aus, steht die letzte Fassung da — mit sichtbarem Zeitstempel.

STIL = """
*{box-sizing:border-box}
body{margin:0;padding:28px 20px 60px;background:#0f1115;color:#e6e8ec;
 font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif}
.w{max-width:860px;margin:0 auto}
h1{font-size:21px;margin:0 0 2px;font-weight:600}
h2{font-size:15px;margin:34px 0 10px;font-weight:600;color:#aab0bb;
 text-transform:uppercase;letter-spacing:.06em}
.sub{color:#7d8591;font-size:13px;margin:0 0 22px}
.karte{background:#171a21;border:1px solid #242934;border-radius:10px;
 padding:14px 16px;margin-bottom:10px}
.reihe{display:flex;justify-content:space-between;gap:14px;padding:5px 0}
.reihe span:first-child{color:#9aa2ae}
.zahl{font-variant-numeric:tabular-nums;font-weight:600}
.gut{color:#5ec27a}.schlecht{color:#e06a63}.neutral{color:#c9a227}
.warn{background:#2a1d1d;border-color:#5c2b28;color:#f0b4b0}
.gate{margin-bottom:18px}
.gname{display:flex;justify-content:space-between;font-size:14px;margin-bottom:5px}
.gname b{font-weight:600}
.bar{position:relative;height:16px;background:#242934;border-radius:4px;overflow:hidden}
.bar i{display:block;height:100%;background:#3d6b8a}
.bar i.ja{background:#2f7d4f}
.ziel{position:absolute;top:-3px;bottom:-3px;width:2px;background:#c9a227}
.mini{color:#7d8591;font-size:12px;margin-top:4px}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:right;padding:5px 6px;border-bottom:1px solid #242934}
th:first-child,td:first-child{text-align:left}
th{color:#7d8591;font-weight:500}
.fuss{color:#5f6773;font-size:12px;margin-top:34px;line-height:1.7}
svg{display:block;width:100%;height:auto}
"""


def _bars_svg(werte: list[tuple[str, Optional[float]]], hoehe: int = 64) -> str:
    """Kleine Balken ueber und unter der Null. Werte: (Tag, diff_pp|None)."""
    if not werte:
        return '<div class="mini">noch keine Tage</div>'
    gross = max((abs(w) for _, w in werte if w is not None), default=1.0) or 1.0
    breite, n = 100.0, len(werte)
    bw = breite / max(n, 1) * 0.68
    mitte = hoehe / 2
    teile = [f'<svg viewBox="0 0 {breite} {hoehe}" preserveAspectRatio="none" '
             f'role="img" aria-label="taegliche Differenz in Prozentpunkten">']
    teile.append(f'<line x1="0" y1="{mitte}" x2="{breite}" y2="{mitte}" '
                 f'stroke="#3a404d" stroke-width="0.4"/>')
    for i, (_, w) in enumerate(werte):
        x = (i + 0.5) * breite / n - bw / 2
        if w is None:
            teile.append(f'<rect x="{x:.2f}" y="{mitte-1:.2f}" width="{bw:.2f}" '
                         f'height="2" fill="#3a404d"/>')
            continue
        h = abs(w) / gross * (mitte - 3)
        y = mitte - h if w > 0 else mitte
        farbe = "#2f7d4f" if w > 0 else "#9e4a44"
        teile.append(f'<rect x="{x:.2f}" y="{y:.2f}" width="{bw:.2f}" '
                     f'height="{max(h,0.6):.2f}" fill="{farbe}"/>')
    teile.append("</svg>")
    return "".join(teile)


def wallets_zahl() -> int:
    """Wie viele echte Adressen stehen in wallets.txt? Null heisst: das
    WHALE-Gate misst gegen nichts und wird nie ein Ergebnis liefern."""
    p = bei_skript("wallets.txt")
    if not p.exists():
        return 0
    try:
        zeilen = p.read_text(encoding="utf-8").splitlines()
    except OSError:
        return 0
    return sum(1 for z in zeilen if z.strip() and not z.lstrip().startswith("#"))


def zulauf_lage(db: sqlite3.Connection, jetzt: datetime,
                heute: str) -> dict[str, Any]:
    """
    Wie steht es um den Datenstrom? Eine stille Unterbrechung ist die
    gefaehrlichste Stoerung ueberhaupt: die Nachmessungen laufen weiter,
    die Seite sieht gesund aus, und trotzdem fehlen Stunden an Zulauf.
    Deshalb wird sie gezaehlt und angezeigt, nicht nur ins Log geschrieben.
    """
    z = db.execute(
        "SELECT wert FROM lauf WHERE schluessel='zulauf_zustand'").fetchone()
    t = db.execute(
        "SELECT wert FROM lauf WHERE schluessel='zulauf_seit'").fetchone()
    zustand = z["wert"] if z else "unbekannt"
    seit = t["wert"] if t else None

    weg_min = None
    offen_heute = 0.0
    if zustand == "getrennt" and seit:
        try:
            ab = datetime.fromisoformat(seit)
        except ValueError:
            ab = None
        if ab is not None:
            weg_min = (jetzt - ab).total_seconds() / 60.0
            tagesanfang = jetzt.replace(hour=0, minute=0, second=0, microsecond=0)
            offen_heute = max(0.0, (jetzt - max(ab, tagesanfang)).total_seconds() / 60.0)

    zu = db.execute("SELECT COALESCE(SUM(minuten),0) AS m FROM zulauf_luecken "
                    "WHERE tag=?", (heute,)).fetchone()["m"]
    return {"zustand": zustand, "seit": seit, "weg_min": weg_min,
            "luecke_heute": float(zu or 0.0) + offen_heute}


def seite(cfg: Config) -> str:
    """Baut die ganze Seite als HTML-Zeichenkette."""
    ablage = Ablage(cfg.db_pfad)
    db = ablage.db
    jetzt = datetime.now(timezone.utc)
    heute = jetzt.date().isoformat()
    gestern = (jetzt.date() - timedelta(days=1)).isoformat()

    # --- Gesundheit ------------------------------------------------------
    letzte = db.execute("SELECT MAX(zeit) AS z FROM coins").fetchone()["z"]
    still_min = None
    if letzte:
        still_min = (jetzt - datetime.fromisoformat(letzte)).total_seconds() / 60.0
    lebt = still_min is not None and still_min < 15

    def zaehl(tag: str) -> tuple[int, int]:
        r = db.execute("SELECT COUNT(*) AS n, SUM(guard='GO') AS go FROM coins "
                       "WHERE tag=?", (tag,)).fetchone()
        return int(r["n"] or 0), int(r["go"] or 0)

    n_heute, go_heute = zaehl(heute)
    n_gestern, go_gestern = zaehl(gestern)
    offen_mess = db.execute(
        "SELECT COUNT(*) AS n FROM faellig WHERE erledigt=0").fetchone()["n"]
    vor1h = (jetzt - timedelta(hours=1)).isoformat()
    ausf = db.execute("SELECT COUNT(*) AS n FROM nodata WHERE zeit>?",
                      (vor1h,)).fetchone()["n"]
    beginn = db.execute(
        "SELECT wert FROM lauf WHERE schluessel='beginn'").fetchone()
    zl = zulauf_lage(db, jetzt, heute)

    # --- Je Gate ueber alle Tage ----------------------------------------
    tage = [r["tag"] for r in db.execute(
        "SELECT DISTINCT tag FROM ergebnis ORDER BY tag").fetchall()]
    je_tag: dict[str, list[dict[str, Any]]] = {}
    med_alle: list[tuple[str, Optional[float]]] = []
    for tag in tage:
        alle = ablage.tag_zeilen(tag)
        gueltig = [z for z in alle
                   if (z.get("verspaetung_min") or 0.0) <= cfg.verspaetung_tolerant_min]
        je_tag[tag] = gueltig
        werte = [z["aenderung_pct"] for z in gueltig
                 if z.get("aenderung_pct") is not None]
        med_alle.append((tag, statistics.median(werte) if werte else None))

    gate_zeilen = []
    for gate, schwelle, pruef in GATES:
        verlauf: list[tuple[str, Optional[float]]] = []
        positiv = gueltige = 0
        for tag in tage:
            e = gate_tag_auswerten(je_tag[tag], gate, schwelle,
                                   lambda z, p=pruef: p(z, cfg), cfg)
            if e["positiv"] == "ungueltig":
                verlauf.append((tag, None))
                continue
            gueltige += 1
            positiv += 1 if e["positiv"] == "ja" else 0
            verlauf.append((tag, e["diff_pp"]))
        gate_zeilen.append({"gate": gate, "schwelle": schwelle, "positiv": positiv,
                            "gueltige": gueltige, "verlauf": verlauf})

    # --- Papierdepot -----------------------------------------------------
    d = ablage.depot_stand()
    ablage.schliessen()

    # --- Bauen -----------------------------------------------------------
    t: list[str] = []
    a = t.append
    a("<!DOCTYPE html><html lang='de'><head><meta charset='utf-8'>")
    a("<meta name='viewport' content='width=device-width,initial-scale=1'>")
    a("<meta http-equiv='refresh' content='300'>")
    a("<title>Schwarm — Messlauf</title>")
    a(f"<style>{STIL}</style></head><body><div class='w'>")

    a("<h1>Schwarm — Messlauf pump.fun</h1>")
    a(f"<p class='sub'>Stand {jetzt.strftime('%d.%m.%Y %H:%M')} UTC"
      + (f" &middot; Lauf seit {beginn['wert']}" if beginn else "") + "</p>")

    if not lebt:
        a("<div class='karte warn'><b>Der Prozess meldet sich nicht.</b> "
          + (f"Letzte Auswertung vor {still_min:.0f} Minuten."
             if still_min is not None else "Noch keine Auswertung.")
          + " Die Zahlen unten sind alt.</div>")

    if zl["weg_min"] is not None and zl["weg_min"] >= 10:
        a("<div class='karte warn'><b>Zulauf unterbrochen.</b> Seit "
          f"{zl['weg_min']:.0f} Minuten kommen keine neuen Coins an. "
          "Die Nachmessungen laufen weiter — es fehlt der Nachschub, "
          "nicht die Messung.</div>")

    a("<h2>Zulauf</h2><div class='karte'>")
    for name, (nn, gg) in (("Heute", (n_heute, go_heute)),
                           ("Gestern", (n_gestern, go_gestern))):
        q = f" ({gg / nn * 100:.0f} %)" if nn else ""
        a(f"<div class='reihe'><span>{name}</span><span class='zahl'>"
          f"{nn} geprüft &middot; {gg} durch GUARD{q}</span></div>")
    a(f"<div class='reihe'><span>Nachmessungen ausstehend</span>"
      f"<span class='zahl'>{offen_mess}</span></div>")
    a(f"<div class='reihe'><span>Ausfälle letzte Stunde</span>"
      f"<span class='zahl'>{ausf}</span></div>")
    zustand_text = ("unterbrochen seit %.0f Minuten" % zl["weg_min"]
                    if zl["weg_min"] is not None else zl["zustand"])
    a(f"<div class='reihe'><span>Datenstrom</span>"
      f"<span class='zahl'>{zustand_text}</span></div>")
    a(f"<div class='reihe'><span>Lücke heute</span>"
      f"<span class='zahl'>{zl['luecke_heute']:.0f} Minuten ohne Zulauf</span></div>")
    a("</div>")

    if wallets_zahl() == 0:
        a("<div class='karte warn'><b>WHALE misst nichts.</b> In wallets.txt "
          "steht keine einzige Adresse. Das Gate bleibt alle 30 Tage "
          "„nicht auswertbar\u201c — nicht aus Datenmangel, sondern weil "
          "die Liste leer ist.</div>")

    a("<h2>Entscheidung je Gate</h2>")
    if not tage:
        a("<div class='karte'>Noch keine abgeschlossene Nachmessung. "
          "Die erste ist 24 Stunden nach dem ersten geprüften Coin fällig.</div>")
    for g in gate_zeilen:
        ziel = cfg.positive_tage_fuer_ja
        ges = cfg.tage_bis_entscheidung
        anteil = g["positiv"] / ges * 100.0
        klasse = "ja" if g["positiv"] >= ziel else ""
        if g["gueltige"] == 0:
            urteil = "<span class='mini'>nicht auswertbar</span>"
        elif g["gueltige"] < ges:
            urteil = (f"<span class='neutral'>{g['positiv']} von "
                      f"{g['gueltige']} gültigen Tagen</span>")
        elif g["positiv"] >= ziel:
            urteil = "<span class='gut'>trennt — darf sperren</span>"
        elif g["positiv"] <= cfg.positive_tage_fuer_nein:
            urteil = "<span class='schlecht'>sortiert die besseren aus</span>"
        else:
            urteil = "<span class='neutral'>nichts gezeigt</span>"
        a("<div class='karte gate'>")
        a(f"<div class='gname'><b>{g['gate']} &middot; {g['schwelle']}</b>{urteil}</div>")
        a(f"<div class='bar'><i class='{klasse}' style='width:{anteil:.1f}%'></i>"
          f"<span class='ziel' style='left:{ziel / ges * 100:.1f}%'></span></div>")
        a(f"<div class='mini'>{g['positiv']} positiv von {g['gueltige']} gültigen "
          f"&middot; Marke bei {ziel} von {ges}</div>")
        a(_bars_svg(g["verlauf"]))
        a("<div class='mini'>tägliche Differenz in Prozentpunkten: "
          "Durchgelassene minus Gesperrte</div>")
        a("</div>")

    a("<h2>Das Gelände</h2><div class='karte'>")
    a("<div class='mini'>Median der 24-Stunden-Veränderung aller "
      "GUARD-Durchläufer, je Tag. Tote Pools zählen als −100 %.</div>")
    a(_bars_svg(med_alle, hoehe=56))
    if med_alle and med_alle[-1][1] is not None:
        a(f"<div class='reihe'><span>letzter Tag</span><span class='zahl'>"
          f"{med_alle[-1][1]:+.1f} %</span></div>")
    a("</div>")

    a("<h2>Papierdepot</h2><div class='karte'>")
    a(f"<div class='reihe'><span>offen</span><span class='zahl'>"
      f"{int(d['n_offen'])} von {cfg.max_offen} &middot; "
      f"{d['gebunden']:.2f} USD gebunden</span></div>")
    kl = "gut" if d["realisiert"] > 0 else ("schlecht" if d["realisiert"] < 0 else "")
    a(f"<div class='reihe'><span>realisiert</span><span class='zahl {kl}'>"
      f"{d['realisiert']:+.2f} USD aus {int(d['n_zu'])} Trades</span></div>")
    a("</div>")

    a("<p class='fuss'>Phase 1: nur Papier, kein Wallet, keine Order. "
      "GUARD sperrt, die übrigen Gates werden nur gemessen.<br>"
      f"Ein Tag ist nur gültig, wenn auf beiden Seiten eines Gates mindestens "
      f"{cfg.tag_min_je_gruppe} Coins stehen. Vorher ist nichts zu sehen, und das "
      "ist richtig so.<br>"
      "Seite erneuert sich alle fünf Minuten von selbst.</p>")
    a("</div></body></html>")
    return "".join(t)

# --------------------------------------------------------------------------
# 7. Selbsttest — braucht kein Netz
# --------------------------------------------------------------------------


def selftest() -> int:
    cfg = Config()
    fehler: list[str] = []

    def pruefe(name: str, ist: Any, soll: Any, toleranz: float = 1e-6) -> None:
        ok = (ist is soll) if soll is None else (
            ist is not None and abs(float(ist) - float(soll)) <= toleranz)
        print(f"  {'OK  ' if ok else 'FEHL'} {name}: {ist} (erwartet {soll})")
        if not ok:
            fehler.append(name)

    print("HEAT — gleichmaessiger Coin, Gesamtvolumen 1200 USD")
    print("  Erwartung: neue Formel 1,0 in jedem Alter; alte Formel steigt an")
    for alter, erwartet_alt in ((10, 6.0), (15, 4.0), (20, 3.0), (30, 2.0), (60, 1.0)):
        # gleichmaessig: Volumen proportional zur Zeit
        v_ges = 1200.0
        v5 = v_ges * 5.0 / alter if alter <= 60 else v_ges * 5.0 / 60.0
        v1h = v_ges
        pruefe(f"heat neu, Alter {alter} min", heat_berechnen(v5, v1h, alter), 1.0)
        pruefe(f"heat alt, Alter {alter} min", heat_alt_berechnen(v5, v1h), erwartet_alt)

    print("\nHEAT — echter Schub: letzte 5 Minuten dreifaches Tempo, Alter 20")
    # 15 Minuten Vorlauf mit Rate r, dann 5 Minuten mit 3r
    r = 10.0
    v_vor, v5 = 15 * r, 5 * 3 * r
    pruefe("heat neu", heat_berechnen(v5, v_vor + v5, 20), 3.0)
    pruefe("heat alt (ueberzeichnet)", heat_alt_berechnen(v5, v_vor + v5), 6.0)

    print("\nHEAT — Randfaelle")
    pruefe("kein Vorlaufvolumen", heat_berechnen(100.0, 100.0, 20), None)
    pruefe("Volumen fehlt", heat_berechnen(None, 100.0, 20), None)
    pruefe("zu jung", heat_berechnen(10.0, 20.0, 9), None)

    print("\nGUARD")
    gut_rc = {"rugged": False, "mintAuthority": None, "freezeAuthority": None,
              "risks": [{"name": "Low amount of LP Providers", "level": "warn"}],
              "markets": [{"lp": {"lpLockedPct": 100.0, "lpLockedUSD": 41000}}]}
    gut_dx = {"txns": {"h1": {"buys": 40, "sells": 12}}}
    e = guard_pruefen(gut_rc, gut_dx, cfg, False)
    pruefe("sauberer Coin durch", 1.0 if e.durch else 0.0, 1.0)

    honig = {"txns": {"h1": {"buys": 25, "sells": 0}}}
    e = guard_pruefen(gut_rc, honig, cfg, False)
    pruefe("Honeypot gesperrt", 0.0 if e.durch else 1.0, 1.0)
    print(f"       Grund: {e.grund}")

    e = guard_pruefen({**gut_rc, "mintAuthority": "Abc"}, gut_dx, cfg, False)
    pruefe("offene Mint-Autoritaet gesperrt", 0.0 if e.durch else 1.0, 1.0)

    lose = {**gut_rc, "markets": [{"lp": {"lpLockedPct": 12.0, "lpLockedUSD": 41000}}]}
    e = guard_pruefen(lose, gut_dx, cfg, False)
    pruefe("unverschlossene LP gesperrt", 0.0 if e.durch else 1.0, 1.0)

    e = guard_pruefen(gut_rc, gut_dx, cfg, True)
    pruefe("Copycat gesperrt", 0.0 if e.durch else 1.0, 1.0)

    print("\nAusstiegsleiter — das Beispiel aus der Vorlage nachgerechnet")
    print("  25 $ Einsatz, +50 % 40 % raus, +150 % 40 % raus, Rest Trailing")
    print("  Hoechststand +240 %, Ausstieg bei -30 % davon = +138 %")
    cfg_frei = Config(gebuehr_pct=0.0, prioritaetsgebuehr_usd=0.0)
    einstieg = 1.0
    erloes = 0.0
    a = ausstiege_pruefen(einstieg, 1.5, 1.5, 1.0, False, False, 0.1, cfg_frei)
    erloes += sum(nettoerloes(25.0, x.anteil, einstieg, 1.5, cfg_frei) for x in a)
    pruefe("nach Stufe 1", erloes, 15.0)
    a = ausstiege_pruefen(einstieg, 2.5, 2.5, 0.6, True, False, 0.2, cfg_frei)
    erloes += sum(nettoerloes(25.0, x.anteil, einstieg, 2.5, cfg_frei) for x in a)
    pruefe("nach Stufe 2", erloes, 40.0)
    a = ausstiege_pruefen(einstieg, 2.38, 3.4, 0.2, True, True, 0.5, cfg_frei)
    erloes += sum(nettoerloes(25.0, x.anteil, einstieg, 2.38, cfg_frei) for x in a)
    pruefe("nach Trailing", erloes, 51.90, toleranz=0.01)
    pruefe("Gesamtergebnis in Prozent", (erloes / 25.0 - 1.0) * 100.0, 107.6,
           toleranz=0.1)

    print("\nAusstiegsleiter — Stop und Zeitstop")
    a = ausstiege_pruefen(1.0, 0.49, 1.2, 1.0, False, False, 0.5, cfg)
    pruefe("Stop bei -51 %", 1.0 if a and a[0].grund == "stop" else 0.0, 1.0)
    a = ausstiege_pruefen(1.0, 1.05, 1.1, 1.0, False, False, 6.5, cfg)
    pruefe("Zeitstop nach 6 h ohne +20 %",
           1.0 if a and a[0].grund == "dead money" else 0.0, 1.0)
    a = ausstiege_pruefen(1.0, 1.05, 1.1, 1.0, False, False, 5.0, cfg)
    pruefe("vor 6 h kein Zeitstop", 1.0 if a else 0.0, 0.0)

    print("\nKosten im Papier")
    pruefe(f"Einsatz 25 $ mit {cfg.gebuehr_pct} % und {cfg.prioritaetsgebuehr_usd} $",
           einsatz_mit_kosten(25.0, cfg),
           25.0 * (1 + cfg.gebuehr_pct / 100) + cfg.prioritaetsgebuehr_usd,
           toleranz=1e-9)
    print(f"       Hin und zurueck kosten {2 * cfg.gebuehr_pct:.2f} % an Plattformgebuehr")

    print("\nPoolauswahl — der Fehler vom 27.11.2026")
    print("  Ein frisches Bonding-Curve-Paar ohne Liquiditaetsangabe muss")
    print("  trotzdem gefunden werden, sonst faellt jeder Coin durch")
    ohne_liq = [{"dexId": "pumpfun", "priceUsd": "0.00004123"}]
    pruefe("Paar ohne Liquiditaetsangabe wird gefunden",
           0.0 if tiefster_pool(ohne_liq) is None else 1.0, 1.0)
    pruefe("und sein Preis kommt an",
           dex_kennzahlen(tiefster_pool(ohne_liq))["preis_usd"], 0.00004123,
           toleranz=1e-12)
    zwei = [{"liquidity": {"usd": 500}, "priceUsd": "1"},
            {"liquidity": {"usd": 9000}, "priceUsd": "2"}]
    pruefe("von zweien gewinnt der tiefere Pool",
           dex_kennzahlen(tiefster_pool(zwei))["preis_usd"], 2.0)
    pruefe("leere Liste bleibt None",
           0.0 if tiefster_pool([]) is None else 1.0, 0.0)

    print("\nTagesauswertung je Gate")
    zeilen = ([{"top10_pct": 10.0, "aenderung_pct": -20.0} for _ in range(6)] +
              [{"top10_pct": 80.0, "aenderung_pct": -70.0} for _ in range(6)])
    e = gate_tag_auswerten(zeilen, "BUNDLE", "top10>30",
                           lambda z: z["top10_pct"] > cfg.s_top10_max_pct, cfg)
    pruefe("diff_pp", e["diff_pp"], 50.0)
    pruefe("positiv", 1.0 if e["positiv"] == "ja" else 0.0, 1.0)

    wenig = [{"top10_pct": 10.0, "aenderung_pct": -20.0} for _ in range(3)]
    e = gate_tag_auswerten(wenig, "BUNDLE", "top10>30",
                           lambda z: z["top10_pct"] > cfg.s_top10_max_pct, cfg)
    pruefe("zu kleine Gruppe ist ungueltig",
           1.0 if e["positiv"] == "ungueltig" else 0.0, 1.0)

    print()
    if fehler:
        print(f"FEHLGESCHLAGEN: {len(fehler)} Pruefungen — {fehler}")
        return 1
    print("Alle Pruefungen bestanden.")
    return 0


# --------------------------------------------------------------------------
# 8. Einstieg
# --------------------------------------------------------------------------


def main(argv: list[str]) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S")
    befehl = argv[1] if len(argv) > 1 else "selftest"

    if befehl == "selftest":
        return selftest()

    cfg = Config.laden("config.json")

    if befehl == "seite":
        ziel = Path(argv[2]) if len(argv) > 2 else bei_skript("web/index.html")
        ziel.parent.mkdir(parents=True, exist_ok=True)
        # Erst daneben schreiben, dann umbenennen: so sieht der Webserver
        # nie eine halbe Datei.
        vorlaeufig = ziel.with_suffix(ziel.suffix + ".neu")
        vorlaeufig.write_text(seite(cfg), "utf-8")
        vorlaeufig.replace(ziel)
        print(f"geschrieben: {ziel}")
        return 0

    if befehl == "status":
        print(status(cfg))
        return 0

    if befehl == "bericht":
        tag = argv[2] if len(argv) > 2 else None
        print(bericht(cfg, tag))
        return 0

    if befehl == "lauf":
        schwarm = Schwarm(cfg)
        try:
            asyncio.run(schwarm.lauf())
        except KeyboardInterrupt:
            LOG.info("Abbruch durch Nutzer.")
        return 0

    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
