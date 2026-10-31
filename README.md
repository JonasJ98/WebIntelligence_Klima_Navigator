# Klima-Navigator: Vergleich von DWD-Messungen und Open-Meteo (Würzburg)

Portfolio Web Intelligence (THWS, WS 2026/27), Aufgabe 2.

Vergleicht Tageswerte der DWD-Station Würzburg (05705) mit der Open-Meteo-Reanalyse (ERA5-Land, Niederschlag aus ERA5) für 1975–2021 und lädt DWD-Phänologie (Weinrebe) sowie LWG-Weinmosternte.

```
pip install pandas requests pdfplumber matplotlib python-docx scipy
python klima_pipeline.py --von 1975 --bis 2021 --out daten_era5land
python bericht_bauen.py --daten daten_era5land --out Bericht.docx
```

- `klima_pipeline.py`: automatischer Abruf und Aggregation
- `bericht_bauen.py`: Tabelle 1, Abbildung 1 und Bericht
- `jahr_zusammenfassung.csv`, `tabelle1_vergleich.csv`, `meta.json`: Ergebnisse des Laufs vom 31.10.2026

Kennzahlen: Hitzetag Tmax ≥ 30 °C, Frosttag Tmin < 0 °C, Spätfrosttag = Frosttag im April/Mai.
Datenquellen: DWD CDC Open Data, Open-Meteo Historical Weather API, LWG Bayern.
