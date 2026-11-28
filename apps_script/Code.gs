/**
 * Klima-Navigator – Big-Data-Pipeline (Portfolio Web Intelligence, Aufgabe 4)
 *
 *  1. Ingestion:        DWD-Stundenwerte Lufttemperatur aller Stationen im Umkreis von Würzburg
 *                       -> unverändert (Native Format) in den Drive-Ordner "WebIntelligence_Drive" (Data Lake)
 *  2. Schema-on-read:   je Drive-Datei eine BigQuery External Table (alle Spalten STRING), darüber eine View
 *  3. Computation to data: partitionierte + geclusterte Tabelle, Aggregation in BigQuery
 *  4. Ausgabe:          nur kleine Ergebnistabellen -> Google-Tabelle "klima_navigator_bigquery" -> AppSheet
 *
 * Ablauf: schritt1_rohdatenHistorisch() so oft ausführen, bis das Log "fertig" meldet,
 *         danach schritt2_aktualisieren(). Optional: triggerEinrichten() für tägliche Aktualisierung.
 * Voraussetzung: Dienst "BigQuery API" (v2) unter "Dienste" hinzugefügt.
 */
const CFG = {
  PROJEKT: 'webintelligencews27',
  DATASET: 'klima_navigator',
  REGION: 'europe-west3',                      // Frankfurt
  LAKE_ORDNER_ID: '1C_Qu7rrF__f-iQvP9JnXqcwlxbrJofe9',
  ROH_ORDNER: 'raw_dwd_stundenwerte_tu',
  SHEET_NAME: 'klima_navigator_bigquery',
  ZENTRUM: { lat: 49.79, lon: 9.95 },          // Würzburg, wie in Aufgabe 2
  RADIUS_KM: 50,
  AKTIV_BIS_MIN: 20200101,                     // nur Stationen, die mindestens bis 2020 messen
  AB_JAHR: 1975,                               // Auswertungszeitraum wie in Aufgabe 2
  DWD: 'https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly/air_temperature/',
  MAX_LAUFZEIT_MS: 270000,
};
const BT = String.fromCharCode(96);
const T = (name) => BT + CFG.PROJEKT + '.' + CFG.DATASET + '.' + name + BT;

// ---------------------------------------------------------------- Schritt 1: Historische Rohdaten
function schritt1_rohdatenHistorisch() {
  const start = Date.now();
  const ordner = rohOrdner_();
  const stationen = stationen_();
  const dateien = histDateien_();
  let neu = 0, offen = 0;
  for (const st of stationen) {
    const name = 'dwd_tu_stunde_' + st.id + '_hist.csv';
    if (ordner.getFilesByName(name).hasNext()) continue;
    if (Date.now() - start > CFG.MAX_LAUFZEIT_MS) { offen++; continue; }
    const zip = dateien[st.id];
    if (!zip) { Logger.log('Keine historische Datei für ' + st.id + ' ' + st.name); continue; }
    const produkt = produktAusZip_(CFG.DWD + 'historical/' + zip);
    speichere_(ordner, name, produkt, CFG.DWD + 'historical/' + zip);
    neu++;
    Logger.log('gespeichert: ' + name + ' (' + st.name + ', ' + st.km.toFixed(1) + ' km)');
  }
  log_('Ingestion historisch', neu + ' Dateien neu, ' + offen + ' offen', '', Date.now() - start);
  Logger.log(offen ? 'Noch ' + offen + ' Stationen offen -> Funktion erneut ausführen.' : 'fertig: alle ' + stationen.length + ' Stationen im Data Lake.');
}

// ---------------------------------------------------------------- Schritt 2: Aktuelle Daten + BigQuery + Export
function schritt2_aktualisieren() {
  const start = Date.now();
  const ordner = rohOrdner_();
  const stationen = stationen_();
  // 2a Ingestion: aktuelle Werte (DWD "recent", ca. letzte 500 Tage, täglich aktualisiert)
  stationen.forEach(st => {
    const url = CFG.DWD + 'recent/stundenwerte_TU_' + st.id + '_akt.zip';
    try { speichere_(ordner, 'dwd_tu_stunde_' + st.id + '_akt.csv', produktAusZip_(url), url); }
    catch (e) { Logger.log('Keine aktuellen Daten für ' + st.id + ': ' + e.message); }
  });
  log_('Ingestion aktuell', stationen.length + ' Stationen', '', Date.now() - start);

  // 2b Schema-on-read: External Tables auf die Drive-Dateien + View über alle
  datasetSicherstellen_();
  const lake = externeTabellen_(ordner);
  const union = lake.map(t => "SELECT *, '" + t.teil + "' AS teil FROM " + T(t.tid)).join('\nUNION ALL\n');
  bq_('CREATE OR REPLACE VIEW ' + T('lake_tu_stunde') + " OPTIONS(description='Alle Rohdateien im Data Lake (Schema-on-read)') AS\n" + union);
  bq_(stationenSql_(stationen));

  // 2c Computation to data: Rohdaten typisieren, bereinigen, partitionieren, clustern
  const r1 = bq_(
    'CREATE OR REPLACE TABLE ' + T('tu_stunde') + '\n' +
    'PARTITION BY DATE_TRUNC(datum, MONTH)\nCLUSTER BY station_id\n' +
    "OPTIONS(description='DWD-Stundenwerte Lufttemperatur, bereinigt; Partition je Monat, Cluster je Station') AS\n" +
    "SELECT station_id, zeit, DATE(zeit, 'Europe/Berlin') AS datum, tt_tu, rf_tu, qn_9 FROM (\n" +
    '  SELECT SAFE_CAST(TRIM(STATIONS_ID) AS INT64) AS station_id,\n' +
    "         SAFE.PARSE_TIMESTAMP('%Y%m%d%H', TRIM(MESS_DATUM)) AS zeit,\n" +
    '         NULLIF(SAFE_CAST(TRIM(TT_TU) AS FLOAT64), -999) AS tt_tu,\n' +
    '         NULLIF(SAFE_CAST(TRIM(RF_TU) AS FLOAT64), -999) AS rf_tu,\n' +
    '         SAFE_CAST(TRIM(QN_9) AS INT64) AS qn_9, teil\n' +
    '  FROM ' + T('lake_tu_stunde') + ')\n' +
    'WHERE zeit IS NOT NULL AND station_id IS NOT NULL\n' +
    "QUALIFY ROW_NUMBER() OVER (PARTITION BY station_id, zeit ORDER BY IF(teil = 'hist', 0, 1)) = 1");
  log_('BigQuery: Lake -> tu_stunde (partitioniert)', '', r1.bytes, r1.ms);

  // 2d Aggregation: Tageswerte -> Jahreswerte je Station (Kennzahlen aus Aufgabe 2 + Spätfrost-Stunden)
  const tagCte =
    'WITH tag AS (\n' +
    '  SELECT station_id, datum, MAX(tt_tu) AS tmax, MIN(tt_tu) AS tmin, COUNT(tt_tu) AS n_stunden,\n' +
    '         COUNTIF(tt_tu < 0) AS frost_stunden\n' +
    '  FROM ' + T('tu_stunde') + '\n' +
    '  WHERE datum >= DATE(' + CFG.AB_JAHR + ', 1, 1)\n' +
    '  GROUP BY station_id, datum\n' +
    '  HAVING n_stunden >= 20)\n';           // Tage mit Lücken (Veracity) nicht werten
  const r2 = bq_(
    'CREATE OR REPLACE TABLE ' + T('jahreswerte_region') + ' AS\n' + tagCte +
    "SELECT CONCAT(CAST(t.station_id AS STRING), '_', CAST(EXTRACT(YEAR FROM datum) AS STRING)) AS id,\n" +
    '       t.station_id, s.station, EXTRACT(YEAR FROM datum) AS jahr,\n' +
    '       COUNTIF(tmax >= 30) AS hitzetage,\n' +
    '       COUNTIF(tmin < 0) AS frosttage,\n' +
    '       COUNTIF(tmin < 0 AND EXTRACT(MONTH FROM datum) IN (4, 5)) AS spaetfrosttage,\n' +
    '       SUM(IF(EXTRACT(MONTH FROM datum) IN (4, 5), frost_stunden, 0)) AS spaetfrost_stunden,\n' +
    '       COUNT(*) AS tage_mit_daten\n' +
    'FROM tag t JOIN ' + T('stationen') + ' s USING (station_id)\n' +
    'GROUP BY id, t.station_id, s.station, jahr');
  log_('BigQuery: Aggregation Jahreswerte', '', r2.bytes, r2.ms);

  const r3 = bq_(
    'CREATE OR REPLACE TABLE ' + T('tageswerte_365') + ' AS\n' + tagCte.replace(
      'WHERE datum >= DATE(' + CFG.AB_JAHR + ', 1, 1)', 'WHERE datum >= DATE_SUB(CURRENT_DATE(), INTERVAL 365 DAY)') +
    "SELECT CONCAT(CAST(t.station_id AS STRING), '_', CAST(datum AS STRING)) AS id,\n" +
    '       t.station_id, s.station, datum, ROUND(tmax, 1) AS tmax, ROUND(tmin, 1) AS tmin, frost_stunden,\n' +
    '       tmax >= 30 AS hitzetag, tmin < 0 AS frosttag\n' +
    'FROM tag t JOIN ' + T('stationen') + ' s USING (station_id)');
  log_('BigQuery: Tageswerte letzte 365 Tage', '', r3.bytes, r3.ms);

  messwerte_();
  exportNachSheets_();
  log_('Pipeline gesamt', '', '', Date.now() - start);
}

// ---------------------------------------------------------------- Messwerte für das Portfolio
function messwerte_() {
  const zahl = (sql) => bq_(sql, true);
  const roh = zahl('SELECT COUNT(*) FROM ' + T('lake_tu_stunde'));
  log_('Zeilen im Data Lake (roh, Stundenwerte)', roh.zeilen[0][0], roh.bytes, roh.ms);
  ['tu_stunde', 'jahreswerte_region', 'tageswerte_365', 'stationen'].forEach(t => {
    const r = zahl('SELECT COUNT(*) FROM ' + T(t));
    log_('Zeilen ' + t, r.zeilen[0][0], '', '');
  });
  // Gleiche Frage (Spätfrost-Stunden Würzburg, April/Mai 2024) einmal mit, einmal ohne Partitionsfilter
  const frage = 'SELECT COUNTIF(tt_tu < 0) FROM ' + T('tu_stunde') + ' WHERE station_id = 5705 AND ';
  const mit = zahl(frage + "datum BETWEEN '2024-04-01' AND '2024-05-31'");
  log_('Abfrage MIT Partitionsfilter (Spätfrost-Std. 04-05/2024)', mit.zeilen[0][0], mit.bytes, mit.ms);
  const ohne = zahl(frage + 'EXTRACT(YEAR FROM zeit) = 2024 AND EXTRACT(MONTH FROM zeit) IN (4, 5)');
  log_('Abfrage OHNE Partitionsfilter (gleiche Frage)', ohne.zeilen[0][0], ohne.bytes, ohne.ms);
  const lake = zahl("SELECT COUNTIF(SAFE_CAST(TRIM(TT_TU) AS FLOAT64) BETWEEN -998 AND 0) FROM " + T('lake_tu_stunde') +
    " WHERE TRIM(STATIONS_ID) = '5705' AND SUBSTR(TRIM(MESS_DATUM), 1, 6) IN ('202404', '202405') AND teil = 'hist'");
  log_('Gleiche Frage direkt auf Drive-Rohdaten (External Table)', lake.zeilen[0][0], lake.bytes, lake.ms);
}

// ---------------------------------------------------------------- Export für AppSheet
function exportNachSheets_() {
  const ss = sheet_();
  [['Stationen', 'SELECT * FROM ' + T('stationen') + ' ORDER BY entfernung_km'],
   ['Jahreswerte_Region', 'SELECT * FROM ' + T('jahreswerte_region') + ' ORDER BY station_id, jahr DESC'],
   ['Tageswerte_365', 'SELECT * FROM ' + T('tageswerte_365') + ' ORDER BY station_id, datum DESC']].forEach(([tab, sql]) => {
    const r = bq_(sql);
    const sh = ss.getSheetByName(tab) || ss.insertSheet(tab);
    sh.clearContents();
    const werte = [r.felder].concat(r.zeilen.map(z => z.map(wert_)));
    sh.getRange(1, 1, werte.length, r.felder.length).setValues(werte);
    sh.setFrozenRows(1);
  });
  const leer = ss.getSheetByName('Tabellenblatt1') || ss.getSheetByName('Sheet1');
  if (leer && ss.getSheets().length > 1) ss.deleteSheet(leer);
}

function triggerEinrichten() {
  ScriptApp.getProjectTriggers().filter(t => t.getHandlerFunction() === 'schritt2_aktualisieren')
    .forEach(t => ScriptApp.deleteTrigger(t));
  ScriptApp.newTrigger('schritt2_aktualisieren').timeBased().everyDays(1).atHour(6).create();
}

// ---------------------------------------------------------------- Hilfsfunktionen
function stationen_() {
  const txt = UrlFetchApp.fetch(CFG.DWD + 'historical/TU_Stundenwerte_Beschreibung_Stationen.txt')
    .getBlob().getDataAsString('ISO-8859-1');
  const out = [];
  txt.split(/\r?\n/).forEach(z => {
    const m = z.match(/^\s*(\d{5})\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(.*)$/);
    if (!m) return;
    const rest = m[7].trim().split(/\s{2,}/);
    const st = { id: m[1], von: +m[2], bis: +m[3], hoehe: +m[4], lat: +m[5], lon: +m[6], name: rest[0] };
    st.km = km_(CFG.ZENTRUM.lat, CFG.ZENTRUM.lon, st.lat, st.lon);
    if (st.km <= CFG.RADIUS_KM && st.bis >= CFG.AKTIV_BIS_MIN) out.push(st);
  });
  return out.sort((a, b) => a.km - b.km);
}

function stationenSql_(stationen) {
  const esc = s => String(s).replace(/\\/g, '\\\\').replace(/'/g, "\\'");
  const zeilen = stationen.map(s =>
    'STRUCT(' + Number(s.id) + " AS station_id, '" + esc(s.name) + "' AS station, " + s.hoehe + ' AS hoehe_m, ' +
    s.lat + ' AS lat, ' + s.lon + ' AS lon, ' + s.km.toFixed(1) + ' AS entfernung_km, ' +
    "CONCAT(CAST(" + s.lat + " AS STRING), ',', CAST(" + s.lon + " AS STRING)) AS standort, " +
    "PARSE_DATE('%Y%m%d', '" + s.von + "') AS messbeginn)");
  return 'CREATE OR REPLACE TABLE ' + T('stationen') + ' AS SELECT * FROM UNNEST([\n' + zeilen.join(',\n') + '])';
}

function histDateien_() {
  const html = UrlFetchApp.fetch(CFG.DWD + 'historical/').getContentText();
  const map = {};
  (html.match(/stundenwerte_TU_\d{5}_\d{8}_\d{8}_hist\.zip/g) || []).forEach(f => { map[f.substr(16, 5)] = f; });
  return map;
}

function produktAusZip_(url) {
  const zip = UrlFetchApp.fetch(url).getBlob().setContentType('application/zip');
  const produkt = Utilities.unzip(zip).find(b => b.getName().indexOf('produkt_') === 0);
  if (!produkt) throw new Error('Keine Produktdatei in ' + url);
  return produkt;
}

function speichere_(ordner, name, blob, quelle) {
  const alt = ordner.getFilesByName(name);
  while (alt.hasNext()) alt.next().setTrashed(true);
  const original = blob.getName();
  const f = ordner.createFile(blob.setName(name).setContentType('text/csv'));
  f.setDescription('Quelle: ' + quelle + ' | Originaldatei: ' + original + ' | Abruf: ' + new Date().toISOString());
  return f;
}

function externeTabellen_(ordner) {
  const it = ordner.getFiles();
  const out = [];
  while (it.hasNext()) {
    const f = it.next();
    const m = f.getName().match(/^dwd_tu_stunde_(\d{5})_(hist|akt)\.csv$/);
    if (!m) continue;
    const tid = 'lake_tu_' + m[1] + '_' + m[2];
    try { BigQuery.Tables.remove(CFG.PROJEKT, CFG.DATASET, tid); } catch (e) { /* existiert noch nicht */ }
    BigQuery.Tables.insert({
      tableReference: { projectId: CFG.PROJEKT, datasetId: CFG.DATASET, tableId: tid },
      description: 'Schema-on-read auf Drive-Datei ' + f.getName(),
      externalDataConfiguration: {
        sourceUris: ['https://drive.google.com/open?id=' + f.getId()],
        sourceFormat: 'CSV',
        schema: { fields: ['STATIONS_ID', 'MESS_DATUM', 'QN_9', 'TT_TU', 'RF_TU', 'EOR'].map(n => ({ name: n, type: 'STRING' })) },
        csvOptions: { fieldDelimiter: ';', skipLeadingRows: '1', allowJaggedRows: true },
      },
    }, CFG.PROJEKT, CFG.DATASET);
    out.push({ tid: tid, teil: m[2] });
  }
  if (!out.length) throw new Error('Keine Rohdateien im Data Lake – zuerst schritt1_rohdatenHistorisch() ausführen.');
  return out;
}

function datasetSicherstellen_() {
  try { BigQuery.Datasets.get(CFG.PROJEKT, CFG.DATASET); }
  catch (e) {
    BigQuery.Datasets.insert({
      datasetReference: { projectId: CFG.PROJEKT, datasetId: CFG.DATASET },
      location: CFG.REGION,
      description: 'Klima-Navigator: Data Lake (Drive) + BigQuery, Portfolio Web Intelligence Aufgabe 4',
    }, CFG.PROJEKT);
  }
}

function bq_(sql, ohneCache) {
  let r = BigQuery.Jobs.query({ query: sql, useLegacySql: false, location: CFG.REGION, timeoutMs: 120000,
                                useQueryCache: !ohneCache }, CFG.PROJEKT);
  const jobId = r.jobReference.jobId;
  const opt = { location: CFG.REGION, timeoutMs: 60000 };
  while (!r.jobComplete) { Utilities.sleep(2000); r = BigQuery.Jobs.getQueryResults(CFG.PROJEKT, jobId, opt); }
  const job = BigQuery.Jobs.get(CFG.PROJEKT, jobId, { location: CFG.REGION });
  if (job.status.errorResult) throw new Error(job.status.errorResult.message + '\n' + sql);
  let zeilen = r.rows || [];
  let token = r.pageToken;
  while (token) {
    const p = BigQuery.Jobs.getQueryResults(CFG.PROJEKT, jobId, { location: CFG.REGION, pageToken: token });
    zeilen = zeilen.concat(p.rows || []);
    token = p.pageToken;
  }
  const s = job.statistics;
  return {
    felder: r.schema ? r.schema.fields.map(f => f.name) : [],
    zeilen: zeilen.map(x => x.f.map(c => c.v)),
    bytes: Number(s.totalBytesProcessed || 0),
    ms: Number(s.endTime) - Number(s.startTime),
  };
}

function rohOrdner_() {
  const lake = DriveApp.getFolderById(CFG.LAKE_ORDNER_ID);
  const it = lake.getFoldersByName(CFG.ROH_ORDNER);
  return it.hasNext() ? it.next() : lake.createFolder(CFG.ROH_ORDNER);
}

function sheet_() {
  const lake = DriveApp.getFolderById(CFG.LAKE_ORDNER_ID);
  const it = lake.getFilesByName(CFG.SHEET_NAME);
  if (it.hasNext()) return SpreadsheetApp.openById(it.next().getId());
  const ss = SpreadsheetApp.create(CFG.SHEET_NAME);
  DriveApp.getFileById(ss.getId()).moveTo(lake);
  return ss;
}

function log_(schritt, ergebnis, bytes, ms) {
  const ss = sheet_();
  const sh = ss.getSheetByName('Pipeline_Log') || ss.insertSheet('Pipeline_Log');
  if (sh.getLastRow() === 0) sh.appendRow(['zeitpunkt', 'schritt', 'ergebnis', 'bytes_verarbeitet', 'mb_verarbeitet', 'laufzeit_ms']);
  sh.appendRow([new Date(), schritt, ergebnis, bytes, bytes === '' ? '' : Math.round(bytes / 1e4) / 100, ms]);
  Logger.log(schritt + ' | ' + ergebnis + ' | ' + bytes + ' B | ' + ms + ' ms');
}

function wert_(v) {
  if (v === null) return '';
  if (v === 'true' || v === 'false') return v === 'true';
  return /^-?\d+(\.\d+)?$/.test(v) && v.length < 15 ? Number(v) : v;
}

function km_(lat1, lon1, lat2, lon2) {
  const r = Math.PI / 180, dphi = (lat2 - lat1) * r, dl = (lon2 - lon1) * r;
  const a = Math.sin(dphi / 2) ** 2 + Math.cos(lat1 * r) * Math.cos(lat2 * r) * Math.sin(dl / 2) ** 2;
  return 6371 * 2 * Math.asin(Math.sqrt(a));
}
