"""Ingestion des prix des carburants (données officielles, Licence Ouverte Etalab).

Télécharge les archives annuelles de donnees.roulez-eco.fr (toutes les variations de prix
de chaque station), et les convertit en Parquet :
  lake/price_changes_<année>.parquet  (une ligne par changement de prix)
  lake/stations.parquet               (dernière fiche connue de chaque station)

Usage : python ingest.py [--days 120] [--years 2025 2026]
Par défaut : les années nécessaires pour couvrir les N derniers jours.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import pathlib
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = pathlib.Path(__file__).resolve().parent
RAW = ROOT / "raw"
LAKE = ROOT / "lake"
URL = "https://donnees.roulez-eco.fr/opendata/annee/{year}"

# Noms du flux officiel -> clés utilisées par l'app (lib/models/station.dart).
FUELS = {"Gazole": "gazole", "E10": "e10", "SP95": "sp95", "SP98": "sp98", "E85": "e85", "GPLc": "gplc"}


def download(year: int, force: bool) -> pathlib.Path | None:
    """Renvoie le chemin de l'archive, ou None si elle n'est pas encore publiée."""
    RAW.mkdir(exist_ok=True)
    path = RAW / f"annee_{year}.zip"
    # L'année en cours change tous les jours : on la retélécharge. Une année passée est figée,
    # à condition que la copie locale date d'après sa fin (sinon il lui manque les derniers jours).
    if path.exists() and not force and year < dt.date.today().year and zipfile.is_zipfile(path):
        saved = dt.date.fromtimestamp(path.stat().st_mtime)
        if saved > dt.date(year + 1, 1, 1):
            return path
    req = urllib.request.Request(URL.format(year=year), headers={"User-Agent": "plein-du-jour-data/1.0"})
    with urllib.request.urlopen(req, timeout=300) as r:
        path.write_bytes(r.read())
    if not zipfile.is_zipfile(path):
        # Début janvier, le site renvoie une page HTML tant que l'archive de l'année n'existe pas.
        path.unlink()
        print(f"{year}: archive pas encore publiée, année ignorée")
        return None
    return path


def parse(zip_path: pathlib.Path, year: int) -> dict[str, dict]:
    """Écrit les changements de prix en Parquet, renvoie les fiches stations vues."""
    stations: dict[str, dict] = {}
    cols = {k: [] for k in ("station_id", "fuel", "changed_at", "price")}
    with zipfile.ZipFile(zip_path) as z:
        name = next((n for n in z.namelist() if n.endswith(".xml")), None)
        if name is None:
            print(f"{year}: archive sans fichier XML, ignorée")
            return stations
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
    LAKE.mkdir(exist_ok=True)
    out = LAKE / f"price_changes_{year}.parquet"
    if not cols["changed_at"]:
        # Le 1er janvier, l'archive de la nouvelle année existe mais ne contient encore aucun prix.
        out.unlink(missing_ok=True)
        print(f"{year}: aucun changement de prix pour l'instant, année ignorée")
        return stations
    table = pa.table({
        "station_id": pa.array(cols["station_id"], pa.string()),
        "fuel": pa.array(cols["fuel"], pa.string()),
        "changed_at": pa.array(cols["changed_at"], pa.timestamp("s")),
        "price": pa.array(cols["price"], pa.float64()),
    })
    pq.write_table(table, out, compression="zstd")
    print(f"{year}: {table.num_rows:,} changements, {len(stations):,} stations, dernier : {max(cols['changed_at'])}")
    return stations


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=120)
    ap.add_argument("--years", type=int, nargs="*")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()
    today = dt.date.today()
    years = args.years or sorted({today.year, (today - dt.timedelta(days=args.days)).year})
    stations: dict[str, dict] = {}
    for y in years:
        path = download(y, args.force)
        if path is None:
            (LAKE / f"price_changes_{y}.parquet").unlink(missing_ok=True)
        else:
            stations.update(parse(path, y))  # l'année la plus récente l'emporte
        # Seule l'année en cours peut être vide (premiers jours de janvier). Une année passée vide
        # = archive officielle défectueuse : on s'arrête plutôt que de calculer sur un historique tronqué.
        if y < today.year and not (LAKE / f"price_changes_{y}.parquet").exists():
            raise SystemExit(f"Archive {y} vide ou absente côté source : arrêt, aucune donnée envoyée.")
    if not list(LAKE.glob("price_changes_*.parquet")):
        raise SystemExit("Aucun changement de prix ingéré : archives vides ou introuvables.")
    rows = list(stations.values())
    pq.write_table(pa.Table.from_pylist(rows), LAKE / "stations.parquet")
    print(f"stations.parquet : {len(rows):,} stations")


if __name__ == "__main__":
    main()
