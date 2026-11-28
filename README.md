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

## Aufgabe 4: Big-Data-Pipeline (`apps_script/`)

Google Apps Script, das stündliche DWD-Lufttemperatur (`hourly/air_temperature`) aller 13 Stationen im Umkreis von 50 km um Würzburg verarbeitet:

1. **Data Lake:** ZIPs von opendata.dwd.de laden, `produkt_*` unverändert als CSV in den Drive-Ordner `raw_dwd_stundenwerte_tu` legen.
2. **Schema-on-read:** je Datei eine BigQuery External Table (`lake_tu_<id>_<hist|akt>`), View `lake_tu_stunde`.
3. **Computation to data:** CTAS `tu_stunde` (partitioniert nach Monat, geclustert nach Station, −999 → NULL, Dedup), daraus `jahreswerte_region` und `tageswerte_365`.
4. **Ausgabe:** nur die kleinen Ergebnistabellen in die Google-Tabelle `klima_navigator_bigquery` → AppSheet. Messwerte landen im Tab `Pipeline_Log`.

Einrichtung: Projekt anlegen, `Code.gs` und `appsscript.json` übernehmen (Dienst BigQuery v2), `schritt1_rohdatenHistorisch()` bis „fertig“, dann `schritt2_aktualisieren()`. `triggerEinrichten()` richtet die tägliche Aktualisierung um 6 Uhr ein (derzeit pausiert, um BigQuery-Guthaben zu sparen).

Lauf vom 28.11.2026: 3.531.541 Rohzeilen → 3.463.213 bereinigte Stundenwerte → 349 Jahres- und 4.726 Tageswerte. Gleiche Abfrage: 161,27 MB / 42,7 s direkt auf dem Lake vs. 0,42 MB / 254 ms mit Partitionsfilter.
