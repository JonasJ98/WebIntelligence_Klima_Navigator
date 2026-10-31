"""
Klima-Navigator Winzer Mainfranken: automatisierte Datenpipeline (Portfolio Web Intelligence)

Vier Quellen, drei Typen:
  1. DWD Tageswerte KL      Messung, CSV in ZIP je Station
  2. Open-Meteo (ERA5-Land) Reanalyse-Modell, REST/JSON; Modell fest gesetzt (--om-modell), nicht "Best Match"
  3. DWD Phaenologie Weinrebe  Beobachtung, CSV, Phasen per Phase_id
  4. LWG Bayern Weinmosternte  amtliche Jahresstatistik, PDF-Tabelle

Ausgabe (Ordner --out):
  wetter_tag_long.csv        Tageswerte beider Wetterquellen + Kennzahlen (fuer SeekTable)
  jahr_zusammenfassung.csv   eine Zeile je Jahr, alle vier Quellen verknuepft

Installation (PowerShell):
  pip install pandas requests pdfplumber

Aufruf (PowerShell):
  python klima_pipeline.py --von 1975 --bis 2021 --out .\\daten

Kennzahlen (eigene Definitionen):
  hitzetag = Tmax >= 30 C | frosttag = Tmin < 0 C | spaetfrosttag = Frosttag im April oder Mai
"""
import argparse
import io
import json
import math
from datetime import date
import re
import zipfile
from pathlib import Path

import pandas as pd
import requests

DWD = "https://opendata.dwd.de/climate_environment/CDC/observations_germany"
KL_DIR = f"{DWD}/climate/daily/kl/historical/"
PH_DIR = f"{DWD}/phenology/annual_reporters/vine/historical/"
LWG_PDF = "https://www.lwg.bayern.de/mam/cms06/weinbau/dateien/weinmosternte.pdf"
WUE_LAT, WUE_LON = 49.79, 9.95  # Naeherung Wuerzburg; fuer eine konkrete Weinlage anpassen
META: dict = {"lat": WUE_LAT, "lon": WUE_LON}  # wird als meta.json fuer den Bericht gespeichert


# ---------- Hilfsfunktionen ----------
def http_get(url: str) -> bytes:
    r = requests.get(url, timeout=120)
    r.raise_for_status()
    return r.content


def decode(raw: bytes) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


def list_dir(url: str) -> list[str]:
    """Dateinamen aus der HTML-Verzeichnisliste (Apache-Index)."""
    html = decode(http_get(url))
    return [h for h in re.findall(r'href="([^"?/][^"]*)"', html) if not h.startswith("http")]


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(a))


def kennzahlen(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["jahr"] = df["datum"].dt.year
    df["monat"] = df["datum"].dt.month
    df["hitzetag"] = (df["tmax"] >= 30).astype(int)
    df["frosttag"] = (df["tmin"] < 0).astype(int)
    df["spaetfrosttag"] = ((df["tmin"] < 0) & df["monat"].isin([4, 5])).astype(int)
    return df


# ---------- Quelle 1: DWD Tageswerte KL ----------
STATION_RE = re.compile(
    r"^\s*(\d{5})\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(.+?)\s{2,}(\S.*?)\s*$"
)


def finde_dwd_station(text: str, name: str, von: int) -> tuple[str, str]:
    kandidaten = []
    for zeile in text.splitlines():
        m = STATION_RE.match(zeile)
        if not m:
            continue
        sid, v, b, _h, _lat, _lon, sname, land = m.groups()
        if name.lower().replace("ue", "ü") in sname.lower() or name.lower() in sname.lower():
            if "bayern" in land.lower():
                kandidaten.append((sid, int(v[:4]), int(b[:4]), sname))
    if not kandidaten:
        raise SystemExit(f"Keine DWD-Station mit '{name}' in Bayern gefunden. Mit --dwd-station-id angeben.")
    # bevorzugt: Station, deren Reihe den Start abdeckt, dann mit dem spaetesten Ende
    passend = [k for k in kandidaten if k[1] <= von] or kandidaten
    sid, v, b, sname = sorted(passend, key=lambda k: -k[2])[0]
    print(f"[DWD KL] Kandidaten: {kandidaten}\n[DWD KL] gewaehlt: {sid} {sname} ({v}-{b})")
    return sid, sname


def lade_dwd_kl(name: str, station_id: str | None, von: int, bis: int) -> pd.DataFrame:
    station_name = name
    if not station_id:
        txt = decode(http_get(KL_DIR + "KL_Tageswerte_Beschreibung_Stationen.txt"))
        station_id, station_name = finde_dwd_station(txt, name, von)
    META["dwd_station"] = f"{station_name} (Stations-ID {station_id})"
    datei = next(f for f in list_dir(KL_DIR) if f.startswith(f"tageswerte_KL_{station_id}_") and f.endswith("_hist.zip"))
    with zipfile.ZipFile(io.BytesIO(http_get(KL_DIR + datei))) as z:
        produkt = next(n for n in z.namelist() if n.startswith("produkt_klima_tag"))
        roh = pd.read_csv(z.open(produkt), sep=";", skipinitialspace=True, na_values=["-999", -999])
    roh.columns = [c.strip() for c in roh.columns]
    df = pd.DataFrame(
        {
            "datum": pd.to_datetime(roh["MESS_DATUM"].astype(str), format="%Y%m%d"),
            "tmax": roh["TXK"],
            "tmin": roh["TNK"],
            "niederschlag_mm": roh["RSK"],
        }
    )
    df["quelle"] = "DWD Station"
    return df[(df["datum"].dt.year >= von) & (df["datum"].dt.year <= bis)]


# ---------- Quelle 2: Open-Meteo ----------
OM_URL = "https://archive-api.open-meteo.com/v1/archive"
OM_LABEL = "Open-Meteo"  # Wert der Spalte 'quelle'; das Modell steht in meta.json
OM_AUFLOESUNG = {"era5_land": "ERA5-Land, Raster etwa 11 km", "era5": "ERA5, Raster etwa 25 km"}


def om_abfrage(modell: str, start: str, ende: str) -> requests.Response:
    return requests.get(
        OM_URL,
        params={
            "latitude": WUE_LAT,
            "longitude": WUE_LON,
            "start_date": start,
            "end_date": ende,
            "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
            "timezone": "Europe/Berlin",
            "models": modell,
        },
        timeout=120,
    )


def pruefe_om_modell(modell: str) -> None:
    """Stellt sicher, dass 'models' von der API wirklich ausgewertet wird (unbekannte Parameter werden sonst
    still ignoriert und es gaelte wieder 'Best Match' mit wechselnden Modellen)."""
    ok = om_abfrage(modell, "2000-01-01", "2000-01-02")
    if ok.status_code != 200:
        raise SystemExit(
            f"Open-Meteo lehnt models='{modell}' ab (HTTP {ok.status_code}): {ok.text[:300]}\n"
            "Gueltigen Namen im URL-Builder der Dokumentation nachsehen und mit --om-modell setzen."
        )
    test = om_abfrage("__ungueltig__", "2000-01-01", "2000-01-02")
    if test.status_code == 200:
        print("WARNUNG: Open-Meteo scheint den Parameter 'models' zu ignorieren -> Modell nicht gesichert (Best Match).")
        META["om_modell_geprueft"] = False
    else:
        META["om_modell_geprueft"] = True


def lade_open_meteo(von: int, bis: int, modell: str) -> pd.DataFrame:
    pruefe_om_modell(modell)
    r = om_abfrage(modell, f"{von}-01-01", f"{bis}-12-31")
    r.raise_for_status()
    META["om_modell"] = modell
    META["om_aufloesung"] = OM_AUFLOESUNG.get(modell, modell)
    d = r.json()["daily"]
    df = pd.DataFrame(
        {
            "datum": pd.to_datetime(d["time"]),
            "tmax": pd.to_numeric(pd.Series(d["temperature_2m_max"]), errors="coerce"),
            "tmin": pd.to_numeric(pd.Series(d["temperature_2m_min"]), errors="coerce"),
            "niederschlag_mm": pd.to_numeric(pd.Series(d["precipitation_sum"]), errors="coerce"),
        }
    )
    META["om_niederschlag_modell"] = modell
    if df["niederschlag_mm"].isna().all():
        # Beobachtet: mit era5_land liefert Open-Meteo keinen Tagesniederschlag (alle Werte leer).
        # Ersatz: Niederschlag aus ERA5 (gleiche Abfrage, anderes Modell); die Temperaturen bleiben unveraendert.
        print(f"WARNUNG: {modell} liefert keinen Niederschlag. Versuche Niederschlag aus ERA5.")
        r2 = om_abfrage("era5", f"{von}-01-01", f"{bis}-12-31")
        if r2.status_code == 200:
            ers = pd.to_numeric(pd.Series(r2.json()["daily"]["precipitation_sum"]), errors="coerce")
            if len(ers) == len(df) and ers.notna().any():
                df["niederschlag_mm"] = ers.values
                META["om_niederschlag_modell"] = "era5"
        if META["om_niederschlag_modell"] != "era5":
            META["om_niederschlag_modell"] = None
            print("WARNUNG: Auch ERA5 liefert keinen Niederschlag; Open-Meteo-Niederschlag bleibt leer.")
    df["quelle"] = OM_LABEL
    return df


# ---------- Quelle 3: DWD Phaenologie Weinrebe ----------
def lese_csv(raw: bytes) -> pd.DataFrame:
    df = pd.read_csv(io.StringIO(decode(raw)), sep=";", skipinitialspace=True, dtype=str)
    df.columns = [c.strip() for c in df.columns]
    return df.apply(lambda s: s.str.strip())


def spalte(df: pd.DataFrame, *teile: str) -> str:
    for c in df.columns:
        if all(t in c.lower() for t in teile):
            return c
    raise SystemExit(f"Spalte mit {teile} nicht gefunden. Vorhandene Spalten: {list(df.columns)}")


def id_spalte(df: pd.DataFrame, praefix: str) -> str:
    """Spalte wie 'Phase_id' oder 'Phasen_id' bzw. 'Stations_id' (Schreibweise im DWD-Ordner schwankt)."""
    for c in df.columns:
        low = c.lower().strip()
        if low.startswith(praefix) and low.endswith("_id"):
            return c
    raise SystemExit(f"Keine ID-Spalte '{praefix}*_id' gefunden. Vorhandene Spalten: {list(df.columns)}")


def finde_phase(defn: pd.DataFrame, muster: str) -> str:
    """Phase-ID anhand eines Regex im Phasennamen; bei Mehrdeutigkeit bitte --bluete-phase/--lese-phase setzen."""
    idc = id_spalte(defn, "phase")
    namec = next((c for c in defn.columns if c.lower().strip() == "phase"), None)
    texte = defn[namec] if namec else defn.apply(lambda z: " ".join(z.astype(str)), axis=1)
    treffer = defn[texte.astype(str).map(lambda s: bool(re.search(muster, s, re.I)))]
    ids = sorted(set(treffer[idc]))
    if len(ids) != 1:
        zeigen = [c for c in (idc, namec) if c]
        print(defn[zeigen].drop_duplicates().to_string(index=False))
        raise SystemExit(f"Phase fuer '{muster}' nicht eindeutig ({ids}). Mit --bluete-phase / --lese-phase setzen (siehe Liste oben).")
    return ids[0]


def lade_phaenologie(radius_km: float, bluete: str | None, lese: str | None, von: int, bis: int) -> pd.DataFrame:
    namen = list_dir(PH_DIR)
    stat = lese_csv(http_get(PH_DIR + next(n for n in namen if n.startswith("PH_Beschreibung_Phaenologie_Stationen_Jahresmelder"))))
    lat, lon = spalte(stat, "breite"), spalte(stat, "laenge")
    sid_s = spalte(stat, "stations_id")
    stat["_km"] = [haversine_km(WUE_LAT, WUE_LON, float(a), float(b)) for a, b in zip(stat[lat], stat[lon])]
    nah = set(stat.loc[stat["_km"] <= radius_km, sid_s])
    print(f"[Phaenologie] {len(nah)} Stationen im Umkreis von {radius_km:.0f} km")

    defn = lese_csv(http_get(PH_DIR + "PH_Beschreibung_Phasendefinition_Jahresmelder_Weinrebe.txt"))
    bluete = bluete or finde_phase(defn, r"bl(ü|ue)te.*beginn|beginn.*bl(ü|ue)te")
    lese = lese or finde_phase(defn, r"^(?!.*bl).*lese")
    print(f"[Phaenologie] Phase_id Bluete={bluete}, Lese={lese}")
    META.update({"phaen_stationen": len(nah), "phaen_radius_km": radius_km, "phase_bluete": bluete, "phase_lese": lese})

    daten = [
        n
        for n in namen
        if n.startswith("PH_Jahresmelder_Weinrebe_Weinrebe_") and n.endswith(".txt")
    ]
    frames = [lese_csv(http_get(PH_DIR + n)) for n in daten]
    ph = pd.concat(frames, ignore_index=True).drop_duplicates()
    ph = ph.rename(
        columns={
            id_spalte(ph, "stations"): "Stations_id",
            id_spalte(ph, "phase"): "Phase_id",
            spalte(ph, "referenzjahr"): "Referenzjahr",
            spalte(ph, "jultag"): "Jultag",
        }
    )
    ph = ph[ph["Stations_id"].isin(nah) & ph["Phase_id"].isin([bluete, lese])].copy()
    ph["Referenzjahr"] = ph["Referenzjahr"].astype(int)
    ph["Jultag"] = ph["Jultag"].astype(int)
    ph = ph[(ph["Referenzjahr"] >= von) & (ph["Referenzjahr"] <= bis)]
    ph["phase"] = ph["Phase_id"].map({bluete: "bluete_jultag", lese: "lese_jultag"})
    out = ph.pivot_table(index="Referenzjahr", columns="phase", values="Jultag", aggfunc="median")
    out["phaen_meldungen"] = ph.groupby("Referenzjahr").size()
    return out.reset_index().rename(columns={"Referenzjahr": "jahr"})


# ---------- Quelle 4: LWG Weinmosternte (PDF) ----------
ZEILE_RE = re.compile(r"^\s*((?:19|20)\d{2})\s+([\d.]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s*$")


def parse_lwg_text(text: str) -> pd.DataFrame:
    zeilen = []
    for z in text.splitlines():
        m = ZEILE_RE.match(z)
        if m:
            j, menge, wl, qw, pw, mg = m.groups()
            f = lambda s: float(s.replace(".", "").replace(",", "."))
            zeilen.append(
                {
                    "jahr": int(j),
                    "menge_hl": int(menge.replace(".", "")),
                    "anteil_wein_landwein_pct": f(wl),
                    "anteil_qualitaetswein_pct": f(qw),
                    "anteil_praedikatswein_pct": f(pw),
                    "mostgewicht_oechsle": f(mg),
                }
            )
    if not zeilen:
        raise SystemExit("Keine Tabellenzeilen im LWG-PDF erkannt. Layout geaendert? Text pruefen.")
    return pd.DataFrame(zeilen).drop_duplicates("jahr")


def lade_lwg() -> pd.DataFrame:
    import pdfplumber

    with pdfplumber.open(io.BytesIO(http_get(LWG_PDF))) as pdf:
        text = "\n".join(p.extract_text() or "" for p in pdf.pages)
    return parse_lwg_text(text)


# ---------- Zusammenfuehren ----------
def jahreswerte(wetter: pd.DataFrame) -> pd.DataFrame:
    w = wetter.copy()
    w["niederschlag_mm"] = pd.to_numeric(w["niederschlag_mm"], errors="coerce")  # immer Zahlen, nie Text
    g = w.groupby(["jahr", "quelle"]).agg(
        hitzetage=("hitzetag", "sum"),
        frosttage=("frosttag", "sum"),
        spaetfrosttage=("spaetfrosttag", "sum"),
        # min_count=1: fehlen alle Tageswerte eines Jahres, bleibt der Jahreswert leer statt 0
        niederschlag_mm=("niederschlag_mm", lambda s: s.sum(min_count=1)),
    )
    breit = g.unstack("quelle")
    breit.columns = [f"{k}_{'dwd' if 'DWD' in q else 'om'}" for k, q in breit.columns]
    return breit.reset_index()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--von", type=int, default=1975)
    p.add_argument("--bis", type=int, default=2021)
    p.add_argument("--out", default="daten")
    p.add_argument("--dwd-station-name", default="Würzburg")
    p.add_argument("--dwd-station-id", default=None)
    p.add_argument("--radius-km", type=float, default=40)
    p.add_argument("--bluete-phase", default=None)
    p.add_argument("--lese-phase", default=None)
    p.add_argument("--om-modell", default="era5_land", help="Open-Meteo-Modell, z. B. era5_land (11 km) oder era5 (25 km)")
    a = p.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    wetter = kennzahlen(
        pd.concat(
            [lade_dwd_kl(a.dwd_station_name, a.dwd_station_id, a.von, a.bis), lade_open_meteo(a.von, a.bis, a.om_modell)],
            ignore_index=True,
        )
    )
    # Datenchecks fuer den Bericht (Vollstaendigkeit, fehlende Werte, doppelte Tage)
    META["erwartet"] = (date(a.bis, 12, 31) - date(a.von, 1, 1)).days + 1
    for q, kurz in (("DWD Station", "dwd"), (OM_LABEL, "om")):
        t_ = wetter[wetter["quelle"] == q]
        META[f"n_{kurz}"] = int(len(t_))
        META[f"fehlt_{kurz}"] = int(t_[["tmax", "tmin"]].isna().any(axis=1).sum())
        META[f"fehlt_nied_{kurz}"] = int(t_["niederschlag_mm"].isna().sum())
        META[f"dup_{kurz}"] = int(t_.duplicated("datum").sum())
    tag = wetter.assign(datum=wetter["datum"].dt.strftime("%Y-%m-%d"))
    tag.to_csv(out / "wetter_tag_long.csv", index=False, sep=";", decimal=",")

    # Phaenologie und LWG sind fuer den Wetter-Vergleich (Aufgabe 2) nicht noetig: bei einem Fehler dort
    # wird mit den Wetterdaten weitergemacht und eine Warnung ausgegeben.
    jahr = jahreswerte(wetter)
    for name, holen in (
        ("Phaenologie", lambda: lade_phaenologie(a.radius_km, a.bluete_phase, a.lese_phase, a.von, a.bis)),
        ("LWG Weinmosternte", lade_lwg),
    ):
        try:
            jahr = jahr.merge(holen(), on="jahr", how="left")
        except (SystemExit, Exception) as e:  # noqa: BLE001
            print(f"WARNUNG: {name} uebersprungen -> {e}")
            META.setdefault("uebersprungen", []).append(name)
    jahr.to_csv(out / "jahr_zusammenfassung.csv", index=False, sep=";", decimal=",")
    META.update({"von": a.von, "bis": a.bis, "abruf": date.today().strftime("%d.%m.%Y")})
    (out / "meta.json").write_text(json.dumps(META, ensure_ascii=False, indent=2), encoding="utf-8")
    print(jahr.describe().T[["count", "mean", "min", "max"]])
    print(f"fertig -> {out.resolve()}")


if __name__ == "__main__":
    main()
