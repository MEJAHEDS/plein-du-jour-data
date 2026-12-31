"""Export vers Supabase : fiabilité des stations (station_price_stats) et prix médians départementaux (dept_daily_median).

Écrit des fichiers SQL par lots dans out/ (upsert), puis, avec --push, les exécute :
- en CI : avec psql et l'URL de connexion du secret PDJ_DB_URL ;
- en local : sur le projet Supabase lié via la CLI (`supabase db query --remote -f`).
Aucune clé n'est écrite dans le code.
Les lignes plus anciennes que le dernier calcul sont supprimées à la fin.

Usage : python export.py [--push] [--batch 2000]
"""

from __future__ import annotations

import argparse
import os
import pathlib
import subprocess

import duckdb

ROOT = pathlib.Path(__file__).resolve().parent
OUT = ROOT / "out"
REPO = ROOT.parent

COLS = ("station_id", "fuel", "dept", "motorway", "days_observed", "cheap_days", "cheap_share",
        "typical_price", "typical_gap", "first_day", "history", "history_end")


def lit(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, list):
        return "'{" + ",".join(str(int(x)) for x in v) + "}'"
    return "'" + str(v).replace("'", "''") + "'"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--push", action="store_true")
    ap.add_argument("--batch", type=int, default=2000)
    args = ap.parse_args()

    con = duckdb.connect(str(ROOT / "warehouse.duckdb"), read_only=True)
    rows = con.sql("""
        select station_id, fuel, dept, motorway, days_observed, cheap_days, cheap_share,
               typical_price, typical_gap, first_day::varchar, history, last_day::varchar
          from mart_station_reliability
         where days_observed >= 14
    """).fetchall()
    run_at = con.sql("select now()::varchar").fetchone()[0]

    OUT.mkdir(exist_ok=True)
    for old in OUT.glob("*.sql"):
        old.unlink()
    files = []
    for i in range(0, len(rows), args.batch):
        values = ",\n".join("(" + ",".join(lit(v) for v in r) + ", now())" for r in rows[i:i + args.batch])
        sql = (
            f"insert into public.station_price_stats ({', '.join(COLS)}, updated_at) values\n{values}\n"
            "on conflict (station_id, fuel) do update set "
            + ", ".join(f"{c} = excluded.{c}" for c in COLS[2:]) + ", updated_at = excluded.updated_at;\n"
        )
        path = OUT / f"batch_{i // args.batch:03d}.sql"
        path.write_text(sql)
        files.append(path)
    # Prix médians par département et par jour (carnet de pleins). Les jours déjà exportés sont
    # conservés : la table accumule l'historique (purgé au-delà de 400 jours).
    med = con.sql("""
        select dept, fuel, day::varchar, median_price, stations
          from mart_dept_daily_median
    """).fetchall()
    mcols = ("dept", "fuel", "day", "median_price", "stations")
    for i in range(0, len(med), 5000):
        values = ",\n".join("(" + ",".join(lit(v) for v in r) + ", now())" for r in med[i:i + 5000])
        path = OUT / f"median_{i // 5000:03d}.sql"
        path.write_text(
            f"insert into public.dept_daily_median ({', '.join(mcols)}, updated_at) values\n{values}\n"
            "on conflict (dept, fuel, day) do update set median_price = excluded.median_price, "
            "stations = excluded.stations, updated_at = excluded.updated_at;\n"
        )
        files.append(path)
    print(f"{len(med):,} prix médians départementaux")

    # Garde-fou : on ne purge les anciennes lignes que si le calcul du jour est complet.
    if len(rows) >= 10000:
        cleanup = OUT / "zz_cleanup.sql"
        cleanup.write_text(
            f"delete from public.station_price_stats where updated_at < '{run_at}'::timestamptz - interval '1 hour';\n"
            "delete from public.dept_daily_median where day < current_date - 400;\n"
        )
        files.append(cleanup)
    else:
        print(f"ATTENTION : seulement {len(rows)} lignes, pas de purge des anciennes données.")
    print(f"{len(rows):,} lignes, {len(files)} fichiers SQL dans {OUT}")

    if args.push:
        db_url = (os.environ.get("PDJ_DB_URL") or "").strip().strip("'\"") or None
        if os.environ.get("CI") and not db_url:
            raise SystemExit("PDJ_DB_URL est vide : ajoutez le secret GitHub (chaîne « postgresql://… »).")
        if db_url and not db_url.startswith(("postgresql://", "postgres://")):
            raise SystemExit("PDJ_DB_URL doit être une chaîne complète « postgresql://… » "
                             f"(valeur reçue de {len(db_url)} caractères, qui ne commence pas ainsi).")
        for f in files:
            cmd = (["psql", db_url, "-v", "ON_ERROR_STOP=1", "-q", "-f", str(f)] if db_url
                   else ["supabase", "db", "query", "--remote", "--yes", "-f", str(f)])
            subprocess.run(cmd, cwd=REPO, check=True, stdout=subprocess.DEVNULL)
            print(f"  envoyé : {f.name}")


if __name__ == "__main__":
    main()
