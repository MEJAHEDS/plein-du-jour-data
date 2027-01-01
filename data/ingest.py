"""Ingestion des prix des carburants (données officielles, Licence Ouverte Etalab).

Le lac est incrémental : il garde son historique d'une exécution à l'autre et ajoute, à chaque
exécution, les fichiers quotidiens officiels (donnees.roulez-eco.fr/opendata/jour/AAAAMMJJ) des
jours qui lui manquent. L'archive annuelle ne sert qu'à reconstruire l'historique (--backfill) :
elle a déjà été publiée vide une fois, on n'en dépend donc plus au quotidien.

  lake/price_changes.parquet  (une ligne par changement de prix, fenêtre glissante)
  lake/stations.parquet       (dernière fiche connue de chaque station)

En production, le lac est conservé comme fichier d'une release GitHub (voir le workflow).

Usage :
  python ingest.py                     # ajoute les jours manquants au lac existant
  python ingest.py --require-lake      # idem, échoue si le lac est absent (production)
  python ingest.py --backfill 2026     # recharge une année complète depuis l'archive annuelle
Sans lac ni --backfill, démarre avec les fichiers quotidiens encore en ligne (environ 5 semaines).
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import pathlib
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = pathlib.Path(__file__).resolve().parent
LAKE = ROOT / "lake"
CHANGES = LAKE / "price_changes.parquet"
STATIONS = LAKE / "stations.parquet"
URL_YEAR = "https://donnees.roulez-eco.fr/opendata/annee/{year}"
URL_DAY = "https://donnees.roulez-eco.fr/opendata/jour/{day:%Y%m%d}"

# Noms du flux officiel -> clés utilisées par l'app (lib/models/station.dart).
FUELS = {"Gazole": "gazole", "E10": "e10", "SP95": "sp95", "SP98": "sp98", "E85": "e85", "GPLc": "gplc"}
SCHEMA = pa.schema([("station_id", pa.string()), ("fuel", pa.string()),
                    ("changed_at", pa.timestamp("s")), ("price", pa.float64())])


def fetch(url: str) -> bytes | None:
    """Télécharge une archive ; None si le site renvoie autre chose qu'un zip (pas encore publiée)."""
    req = urllib.request.Request(url, headers={"User-Agent": "plein-du-jour-data/1.0"})
    with urllib.request.urlopen(req, timeout=300) as r:
        data = r.read()
    return data if zipfile.is_zipfile(io.BytesIO(data)) else None


def parse(data: bytes) -> tuple[pa.Table, dict[str, dict]]:
    """Lit le XML officiel (annuel ou quotidien, même format) : changements de prix et fiches stations."""
    stations: dict[str, dict] = {}
    cols = {k: [] for k in SCHEMA.names}
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        name = next((n for n in z.namelist() if n.endswith(".xml")), None)
        if name is None:
            return SCHEMA.empty_table(), stations
        with z.open(name) as f:
            for _, el in ET.iterparse(io.BufferedReader(f), events=("end",)):
                if el.tag != "pdv":
                    continue
                sid = el.get("id")
                lat, lon = el.get("latitude"), el.get("longitude")
                stations[sid] = {
                    "station_id": sid,
                    "cp": (el.get("cp") or "").strip(),
                    "pop": el.get("pop"),  # R = route, A = autoroute
                    "lat": float(lat) / 100000 if lat else None,
                    "lon": float(lon) / 100000 if lon else None,
                    "city": (el.findtext("ville") or "").strip(),
                }
                for p in el.iter("prix"):
                    fuel = FUELS.get(p.get("nom"))
                    maj, val = p.get("maj"), p.get("valeur")
                    if not fuel or not maj or not val:
                        continue
                    price = float(val)
                    if price > 100:  # anciens fichiers : prix en millièmes d'euro
                        price /= 1000
                    cols["station_id"].append(sid)
                    cols["fuel"].append(fuel)
                    cols["changed_at"].append(dt.datetime.fromisoformat(maj.replace(" ", "T")[:19]))
                    cols["price"].append(price)
                el.clear()
    return pa.table(cols, schema=SCHEMA), stations


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--backfill", type=int, nargs="*", default=[], help="années à recharger en entier")
    ap.add_argument("--require-lake", action="store_true", help="échoue si le lac est absent")
    ap.add_argument("--start-days", type=int, default=45, help="sans lac : jours quotidiens à charger")
    ap.add_argument("--keep-days", type=int, default=400, help="historique conservé dans le lac")
    args = ap.parse_args()
    today = dt.date.today()
    LAKE.mkdir(exist_ok=True)

    parts: list[pa.Table] = []
    stations: dict[str, dict] = {}
    if CHANGES.exists():
        parts.append(pq.read_table(CHANGES).cast(SCHEMA))
        print(f"lac existant : {parts[0].num_rows:,} changements")
    elif args.require_lake:
        raise SystemExit(f"Lac absent ({CHANGES.name}) : arrêt, aucune donnée envoyée.")
    if STATIONS.exists():
        stations = {r["station_id"]: r for r in pq.read_table(STATIONS).to_pylist()}

    for year in args.backfill:
        data = fetch(URL_YEAR.format(year=year))
        table, seen = parse(data) if data else (SCHEMA.empty_table(), {})
        if table.num_rows == 0:
            raise SystemExit(f"Archive {year} vide ou absente côté source : backfill impossible.")
        parts.append(table)
        stations.update(seen)
        print(f"backfill {year} : {table.num_rows:,} changements")

    # Jours à ajouter : depuis le dernier jour présent dans le lac (rechargé, il peut être incomplet).
    if parts and sum(t.num_rows for t in parts):
        last = max(max(t.column("changed_at").to_pylist(), default=dt.datetime.min) for t in parts).date()
        start = max(last, today - dt.timedelta(days=args.start_days))
    else:
        start = today - dt.timedelta(days=args.start_days)
    day, added, missing = start, 0, []
    while day < today:  # le fichier du jour n'existe qu'une fois la journée terminée
        data = fetch(URL_DAY.format(day=day))
        if data:
            table, seen = parse(data)
            parts.append(table)
            stations.update(seen)  # le plus récent l'emporte
            added += table.num_rows
        else:
            missing.append(day.isoformat())
        day += dt.timedelta(days=1)
    print(f"fichiers quotidiens depuis le {start} : {added:,} prix lus"
          + (f", absents : {', '.join(missing)}" if missing else ""))

    if not parts:
        raise SystemExit("Aucun prix ingéré : ni lac, ni archive, ni fichier quotidien.")
    con = duckdb.connect()
    con.register("t", pa.concat_tables(parts))
    merged = con.sql(f"""
        select distinct station_id, fuel, changed_at, round(price, 3) as price from t
        where changed_at >= current_date - interval {args.keep_days} day
        order by station_id, fuel, changed_at
    """).to_arrow_table()
    if merged.num_rows == 0:
        raise SystemExit("Lac vide après fusion : arrêt.")
    newest = max(merged.column("changed_at").to_pylist())
    if newest.date() < today - dt.timedelta(days=3):
        raise SystemExit(f"Dernier prix du {newest:%Y-%m-%d} : données pas à jour côté source, arrêt.")

    pq.write_table(merged.cast(SCHEMA), CHANGES, compression="zstd")
    for old in LAKE.glob("price_changes_*.parquet"):  # ancien format, un fichier par année
        old.unlink()
    pq.write_table(pa.Table.from_pylist(list(stations.values())), STATIONS)
    oldest = min(merged.column("changed_at").to_pylist())
    print(f"lac : {merged.num_rows:,} changements du {oldest:%Y-%m-%d} au {newest:%Y-%m-%d %H:%M}, "
          f"{len(stations):,} stations")


if __name__ == "__main__":
    main()
