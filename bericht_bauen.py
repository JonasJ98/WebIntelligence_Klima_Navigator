"""
Erzeugt aus den Pipeline-Ergebnissen (klima_pipeline.py) Tabelle 1, Abbildung 1 und das
Word-Dokument fuer Portfolio-Aufgabe 2.

Aufruf (PowerShell), nach klima_pipeline.py:
  pip install pandas matplotlib python-docx
  python bericht_bauen.py --daten .\\daten --out Adolf_Portfolio2.docx

Nur Layout ansehen (ohne Daten, mit Platzhaltern):
  python bericht_bauen.py --layout --out Adolf_Portfolio2_Layout.docx

Gelb markierte Stellen im Dokument sind Platzhalter fuer deine eigene Auswertung und Reflexion.
Die Zahlen im Text und in Tabelle 1 werden aus den Daten berechnet, nichts davon ist von Hand eingetragen.
"""
import argparse
import json
from datetime import date
from pathlib import Path

import pandas as pd

FONT = "Arial"
KENNZAHLEN = [
    ("hitzetage", "Hitzetage (Tmax ≥ 30 °C)", "Tage/Jahr"),
    ("frosttage", "Frosttage (Tmin < 0 °C)", "Tage/Jahr"),
    ("spaetfrosttage", "Spätfrosttage (April, Mai)", "Tage/Jahr"),
    ("niederschlag_mm", "Niederschlag", "mm/Jahr"),
]


def de(x: float, nd: int = 1, vorzeichen: bool = False) -> str:
    if pd.isna(x):
        return "–"
    s = f"{x:+,.{nd}f}" if vorzeichen else f"{x:,.{nd}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


# ---------------------------------------------------------------- Auswertung
def lese(daten: Path, name: str) -> pd.DataFrame:
    """CSV einlesen; Zahlen mit Komma oder Punkt als Dezimaltrenner werden zu echten Zahlen, leere Felder zu NaN."""
    df = pd.read_csv(daten / name, sep=";", dtype=str)
    for c in df.columns:
        if c in ("datum", "quelle"):
            continue
        df[c] = pd.to_numeric(df[c].str.replace(",", ".", regex=False), errors="coerce")
    return df


def auswerten(daten: Path):
    jahr = lese(daten, "jahr_zusammenfassung.csv")
    meta_pfad = daten / "meta.json"
    if meta_pfad.exists():
        meta = json.loads(meta_pfad.read_text(encoding="utf-8"))
    else:  # aeltere Pipeline-Version ohne meta.json: Angaben aus den Daten ableiten
        meta = {
            "von": int(jahr["jahr"].min()),
            "bis": int(jahr["jahr"].max()),
            "lat": 49.79,
            "lon": 9.95,
            "abruf": date.today().strftime("%d.%m.%Y"),
            "dwd_station": "[Station und Stations-ID eintragen]",
        }
        print("Hinweis: meta.json fehlt, Station und Abrufdatum bitte im Dokument pruefen.")

    zeilen = []
    for key, label, einheit in KENNZAHLEN:
        d, o = f"{key}_dwd", f"{key}_om"
        paar = jahr[["jahr", d, o]].dropna()
        md, mo = jahr[d].mean(), jahr[o].mean()  # Mittel je Quelle einzeln, damit eine leere Quelle die andere nicht ausblendet
        abw = (mo - md) / md * 100 if (md and pd.notna(mo)) else float("nan")
        r = paar[d].corr(paar[o]) if len(paar) > 2 and paar[d].std() > 0 and paar[o].std() > 0 else float("nan")
        zeilen.append(
            {"key": key, "Kennzahl": f"{label}, {einheit}", "DWD": md, "OM": mo, "Abweichung_pct": abw, "r": r, "n_jahre": len(paar)}
        )
    tab = pd.DataFrame(zeilen)
    tab.to_csv(daten / "tabelle1_vergleich.csv", index=False, sep=";", decimal=",")

    # Datenchecks: stehen normalerweise in meta.json (von der Pipeline berechnet); sonst aus der Tagesdatei
    von, bis = int(meta["von"]), int(meta["bis"])
    if "n_dwd" not in meta and not (daten / "wetter_tag_long.csv").exists():
        meta["erwartet"] = (date(bis, 12, 31) - date(von, 1, 1)).days + 1
        for kurz in ("dwd", "om"):
            meta.update({f"n_{kurz}": "–", f"fehlt_{kurz}": "–", f"dup_{kurz}": "–"})
        print("Hinweis: wetter_tag_long.csv fehlt, Datenchecks im Text sind leer.")
    elif "n_dwd" not in meta:
        tag = lese(daten, "wetter_tag_long.csv")
        meta["erwartet"] = (date(bis, 12, 31) - date(von, 1, 1)).days + 1
        for q, kurz in (("DWD Station", "dwd"), ("Open-Meteo", "om")):
            t = tag[tag["quelle"] == q]
            meta[f"n_{kurz}"] = len(t)
            meta[f"fehlt_{kurz}"] = int(t[["tmax", "tmin"]].isna().any(axis=1).sum())
            meta[f"dup_{kurz}"] = int(t.duplicated("datum").sum())
    return tab, jahr, dict(meta)


def abbildung(jahr: pd.DataFrame, ctx: dict, pfad: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(6.4, 2.6), sharex=True)
    for ax, (key, titel) in zip(axes, [("hitzetage", "Hitzetage (Tmax ≥ 30 °C)"), ("spaetfrosttage", "Spätfrosttage (April, Mai)")]):
        ax.plot(jahr["jahr"], jahr[f"{key}_dwd"], color="#1b4f8a", linestyle="-", marker="o", markersize=2.5, linewidth=1.2, label="DWD-Station")
        ax.plot(jahr["jahr"], jahr[f"{key}_om"], color="#c4600a", linestyle="--", marker="s", markersize=2.5, linewidth=1.2, label="Open-Meteo")
        ax.set_title(titel, fontsize=9)
        ax.set_xlabel("Jahr", fontsize=8)
        ax.tick_params(labelsize=8)
        ax.grid(alpha=0.3, linewidth=0.5)
        for s in ("top", "right"):
            ax.spines[s].set_visible(False)
    axes[0].set_ylabel("Tage pro Jahr", fontsize=8)
    axes[1].legend(fontsize=8, frameon=False, loc="upper right")
    fig.tight_layout()
    fig.savefig(pfad, dpi=220)
    plt.close(fig)


# ---------------------------------------------------------------- Dokument
def bauen(out: Path, tab, ctx: dict, png: Path | None, layout: bool) -> None:
    from docx import Document
    from docx.enum.table import WD_TABLE_ALIGNMENT
    from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_COLOR_INDEX
    from docx.oxml.ns import qn
    from docx.shared import Cm, Pt, RGBColor

    doc = Document()
    sec = doc.sections[0]
    sec.page_width, sec.page_height = Cm(21.0), Cm(29.7)
    sec.left_margin = sec.right_margin = Cm(2.2)
    sec.top_margin, sec.bottom_margin = Cm(2.0), Cm(1.8)

    st = doc.styles["Normal"]
    st.font.name, st.font.size = FONT, Pt(11)
    st.element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
    st.paragraph_format.space_after = Pt(5)
    st.paragraph_format.line_spacing = 1.08

    def run(p, text, bold=False, ph=False, italic=False, size=11, color=None):
        r = p.add_run(text)
        r.font.name, r.font.size, r.bold, r.italic = FONT, Pt(size), bold, italic
        r._element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
        if ph:
            r.font.highlight_color = WD_COLOR_INDEX.YELLOW
        if color:
            r.font.color.rgb = RGBColor.from_string(color)
        return r

    def par(*segs, align=WD_ALIGN_PARAGRAPH.JUSTIFY, after=5, before=0, keep=False):
        p = doc.add_paragraph()
        p.alignment = align
        p.paragraph_format.space_after, p.paragraph_format.space_before = Pt(after), Pt(before)
        p.paragraph_format.keep_with_next = keep
        for s in segs:
            if isinstance(s, str):
                run(p, s)
            else:
                kind, text = s
                run(p, text, bold=(kind == "b"), ph=(kind == "ph"), italic=(kind == "i"))
        return p

    def kopf(text):
        return par(("b", text), align=WD_ALIGN_PARAGRAPH.LEFT, before=7, after=3, keep=True)

    def V(key, nd=None):  # Wert aus Kontext, im Layout-Modus Platzhalter
        if layout:
            return "…"
        v = ctx[key]
        return de(v, nd) if nd is not None else str(v)

    # ---- Titelblock
    p = doc.add_paragraph()
    p.paragraph_format.space_after = Pt(2)
    run(p, "Klima-Navigator: Vergleich von DWD-Messungen und Open-Meteo-Reanalyse für Würzburg", bold=True, size=14)
    par(("b", "Jonas Adolf"), align=WD_ALIGN_PARAGRAPH.LEFT, after=0)
    par("THWS · Web Intelligence · WS 2026/27 · Portfolio 2", align=WD_ALIGN_PARAGRAPH.LEFT, after=4)

    # Modellangabe: aus meta.json; fehlt sie (aeltere Pipeline-Laeufe), war es der Modell-Mix 'Best Match'
    if layout:
        om_text = "…"
    else:
        om_text = ctx.get("om_aufloesung") or "im Modell-Mix „Best Match“ (IFS, ERA5, ERA5-Land; je nach Zeitraum wechselnd)"

    # ---- 1
    kopf("1  Fragestellung und Datenquellen")
    par(
        "Der Klima-Navigator soll Winzer in Mainfranken bei der Einschätzung von Hitze und Spätfrost unterstützen. "
        "Untersucht wird, ob sich diese Risiken je nach Datengrundlage unterschiedlich darstellen. Verglichen werden die Tagesmessungen "
        "einer Station des Deutschen Wetterdienstes (DWD) [1] mit der Reanalyse von Open-Meteo [2], beide mit Tageshöchst- und "
        "Tagestiefstwert der Lufttemperatur sowie Niederschlag. Die DWD-Daten sind Messwerte eines Standorts. Open-Meteo liefert modellierte "
        f"Werte der Reanalyse {om_text} [2].",
        *([("ph", " [Der Modellparameter wurde von der API offenbar ignoriert: verwendetes Modell prüfen und hier korrigieren.]")]
          if (not layout and ctx.get("om_modell_geprueft") is False) else []),
    )
    par(
        "Zusätzlich liegen phänologische Beobachtungen der Weinrebe [3] und die Weinmosternte der LWG [4] in der Jahrestabelle vor. "
        "Sie sind für die Verknüpfung mit Blüte und Erntemenge in späteren Aufgaben gedacht und hier nicht Gegenstand des Vergleichs."
    )

    # ---- 2
    kopf("2  Vergleichsaufbau und Analysewerkzeug")
    par(
        f"Der gemeinsame Zeitraum ist {V('von')}–{V('bis')}. Open-Meteo wurde für die Position Würzburg "
        f"({de(ctx['lat'], 4) if not layout else '…'}° N; {de(ctx['lon'], 4) if not layout else '…'}° O) abgerufen, die DWD-Daten stammen von "
        f"der Station {V('dwd_station')}. Als Kennzahlen dienen Hitzetag (Tmax ≥ 30 °C), Frosttag (Tmin < 0 °C), Spätfrosttag "
        "(Frosttag im April oder Mai) und der Jahresniederschlag. Die Schwellenwerte habe ich selbst festgelegt."
    )
    par(
        "Als Analysewerkzeug dient Python (pandas, matplotlib). Die Tageswerte werden je Quelle zu Jahreswerten summiert und über die Jahre "
        "gemittelt. Die Abweichung ist (Open-Meteo − DWD) / DWD, r der Korrelationskoeffizient der beiden Jahresreihen. "
        f"Die DWD-Reihe umfasst {V('n_dwd')} Tageswerte, die Open-Meteo-Reihe {V('n_om')} (erwartet: {V('erwartet')} Kalendertage). "
        f"Ohne Temperaturwert sind {V('fehlt_dwd')} (DWD) und {V('fehlt_om')} (Open-Meteo) Tage; doppelte Datumseinträge gibt es "
        f"{V('dup_dwd')} bzw. {V('dup_om')}."
    )

    if png and png.exists():
        p = doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.paragraph_format.space_after, p.paragraph_format.keep_with_next = Pt(2), True
        p.add_run().add_picture(str(png), width=Cm(14.2))
    else:
        par(("ph", "[Abbildung 1 wird vom Skript eingefügt]"), align=WD_ALIGN_PARAGRAPH.CENTER, after=2, before=6, keep=True)
    par(
        ("i", f"Abb. 1: Hitzetage und Spätfrosttage je Jahr, {V('von')}–{V('bis')}, DWD-Station und Open-Meteo. Eigene Auswertung."),
        align=WD_ALIGN_PARAGRAPH.LEFT,
        after=6,
    )

    # ---- 3
    kopf("3  Ergebnisse und Vergleich")
    par("Tabelle 1 zeigt die mittleren Jahreswerte je Quelle. Angaben sind gerundet; die Berechnung verwendet ungerundete Werte.", keep=True, after=3)

    heads = ["Kennzahl", "DWD", "Open-Meteo", "Abweichung", "r"]
    widths = [Cm(7.0), Cm(2.0), Cm(3.1), Cm(2.9), Cm(1.5)]
    rows = []
    if layout or tab is None:
        rows.append(["[wird vom Skript befüllt]", "…", "…", "…", "…"])
    else:
        for _, z in tab.iterrows():
            abw = "–" if pd.isna(z["Abweichung_pct"]) else de(z["Abweichung_pct"], 1, True) + " %"
            rows.append([z["Kennzahl"], de(z["DWD"], 1), de(z["OM"], 1), abw, de(z["r"], 2)])
    tb = doc.add_table(rows=1 + len(rows), cols=5)
    tb.style = "Table Grid"
    tb.alignment = WD_TABLE_ALIGNMENT.CENTER
    tb.autofit = False
    for ci, w in enumerate(widths):  # Spaltenraster setzen, sonst verteilt LibreOffice/Word gleichmaessig
        tb.columns[ci].width = w
    from docx.oxml import OxmlElement

    for ri, vals in enumerate([heads] + rows):
        trPr = tb.rows[ri]._tr.get_or_add_trPr()
        trPr.append(OxmlElement("w:cantSplit"))  # Zeilen nicht ueber Seitenumbruch teilen
        for ci, v in enumerate(vals):
            c = tb.cell(ri, ci)
            c.width = widths[ci]
            pp = c.paragraphs[0]
            pp.paragraph_format.keep_with_next = True  # Tabelle samt Unterschrift zusammenhalten
            pp.paragraph_format.space_after = Pt(1)
            pp.alignment = WD_ALIGN_PARAGRAPH.LEFT if ci == 0 else WD_ALIGN_PARAGRAPH.RIGHT
            run(pp, v, bold=(ri == 0), ph=(layout and ri > 0))
    par(
        ("i", f"Tabelle 1: Mittlere Jahreswerte {V('von')}–{V('bis')}; Abweichung = (Open-Meteo − DWD) / DWD; r = Korrelation der Jahreswerte. "
              f"Quelle: eigene Aggregation, Abruf {V('abruf')}."),
        align=WD_ALIGN_PARAGRAPH.LEFT,
        before=3,
        after=5,
    )
    if not layout and tab is not None:
        nied = ctx.get("om_niederschlag_modell", "unbekannt")
        if nied == "era5":
            par("Der Open-Meteo-Niederschlag stammt aus ERA5 (Raster etwa 25 km), weil das gewählte Modell ERA5-Land ihn nicht liefert; "
                "Temperaturen und Niederschlag haben dadurch unterschiedliche Raster.", after=3)
        elif nied is None:
            par("Das gewählte Open-Meteo-Modell liefert keinen Niederschlag; die Zeile bleibt daher ohne Open-Meteo-Wert.", after=3)
        t2 = tab.dropna(subset=["Abweichung_pct"])
        if len(t2):
            m = t2.loc[t2["Abweichung_pct"].abs().idxmax()]
            name = m["Kennzahl"].rsplit(",", 1)[0]  # ohne Einheit; Klammern mit Komma bleiben erhalten
            par(f"Die größte relative Abweichung zeigt die Kennzahl „{name}“ mit {de(m['Abweichung_pct'], 1, True)} %.", after=3)
    par(
        ("ph", "[Eigene Auswertung: Welche Kennzahl weicht am stärksten ab? Folgen beide Quellen demselben Verlauf (siehe r und Abb. 1)? "
               "Was heißt das für die Einschätzung von Spätfrost am Standort?]")
    )

    # ---- 4
    kopf("4  Grenzen und Nutzen für den Klima-Navigator")
    par(
        "Die Ergebnisse gelten für eine Station und eine Rasterzelle; ein Weinberg kann durch Hanglage und Kaltluft deutlich andere "
        "Tiefstwerte haben. Eine Station misst nur ihren eigenen Standort, ein Raster mittelt über mehrere Kilometer. Die Schwellenwerte "
        "sind meine Festlegung und beeinflussen vor allem die Spätfrostzählung. ",
        ("ph", "[Eigenes Fazit: Welche Quelle würde ich für den Klima-Navigator nutzen und warum? Reflexion in 2–3 Sätzen: "
               "Was war überraschend, was hat nicht funktioniert, wo wende ich das später an? KI-Nutzung konkret benennen.]"),
    )

    # ---- Literatur
    kopf("Literatur und Datennachweis")
    for z in [
        "[1] Deutscher Wetterdienst. Climate Data Center (CDC), Open Data: Tageswerte „KL“ der Klimastationen. opendata.dwd.de. Zugriff: ",
        "[2] Open-Meteo. Historical Weather API. open-meteo.com. Zugriff: ",
        "[3] Deutscher Wetterdienst. Climate Data Center (CDC), Open Data: Phänologie, Jahresmelder Weinrebe. opendata.dwd.de. Zugriff: ",
        "[4] LWG Bayern. Weinmosternte: Gesamtmenge und Mostgewicht. lwg.bayern.de. Zugriff: ",
    ]:
        p = par(z + V("abruf") + ".", align=WD_ALIGN_PARAGRAPH.LEFT, after=1)
        p.paragraph_format.left_indent, p.paragraph_format.first_line_indent = Cm(0.7), Cm(-0.7)
    par(("ph", "[Link zu Skript und Daten ergänzen, z. B. GitHub]"), align=WD_ALIGN_PARAGRAPH.LEFT, before=2)

    doc.core_properties.author = "Jonas Adolf"
    doc.core_properties.title = "Portfolio Web Intelligence – Aufgabe 2"
    doc.save(out)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--daten", default="daten")
    ap.add_argument("--out", default="Adolf_Portfolio2.docx")
    ap.add_argument("--layout", action="store_true", help="nur Layout mit Platzhaltern, ohne Daten")
    a = ap.parse_args()
    out = Path(a.out)

    if a.layout:
        bauen(out, None, {}, None, True)
        print(f"Layout geschrieben: {out}")
        return

    daten = Path(a.daten)
    tab, jahr, ctx = auswerten(daten)
    png = daten / "abb1_hitze_spaetfrost.png"
    abbildung(jahr, ctx, png)
    bauen(out, tab, ctx, png, False)
    print(tab.to_string(index=False))
    print(f"Tabelle -> {daten / 'tabelle1_vergleich.csv'}\nAbbildung -> {png}\nDokument -> {out}")


if __name__ == "__main__":
    main()
