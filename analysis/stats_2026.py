"""Chiffres clés 2026 (gazole), recalculables à partir du lac Parquet.

Prérequis : python -I data/ingest.py --backfill 2026   (archive annuelle complète)
Usage     : python -I analysis/stats_2026.py

Méthode : prix affiché par chaque station en fin de journée (dernier changement connu,
ignoré s'il a plus de 8 jours, même règle que l'app). Département = 2 premiers chiffres
du code postal (3 pour l'outre-mer). Les stations d'autoroute sont mises à part.
"""

import pathlib

import duckdb

LAKE = pathlib.Path(__file__).resolve().parent.parent / "data" / "lake"
if not (LAKE / "price_changes.parquet").exists():
    raise SystemExit("Lac absent : lancez d'abord python -I data/ingest.py --backfill 2026")
c = duckdb.connect()

c.sql(f"""
create table ch as
  select station_id, changed_at, price from '{LAKE}/price_changes.parquet'
  where fuel = 'gazole' and price between 0.5 and 4 and year(changed_at) = 2026;
create table st as select * from '{LAKE}/stations.parquet';
create table days as
  select d::date as day from range(date '2026-01-01', date '2026-12-31', interval 1 day) t(d);
create table dp as
  select g.station_id, g.day, c.price, c.changed_at
  from (select p.station_id, d.day, d.day + interval 1 day as eod
          from (select distinct station_id from ch) p cross join days d) g
  asof join ch c on c.station_id = g.station_id and c.changed_at < g.eod;
delete from dp where price is null or changed_at < day - interval 8 day;
create table x as
  select d.station_id, d.day, d.price,
         case when s.cp like '97%' then left(s.cp, 3) else left(s.cp, 2) end as dept,
         s.pop = 'A' as motorway
  from dp d join st s using (station_id);
""")


def show(label, sql):
    print(f"{label:<45}", c.sql(sql).fetchone())


show("prix quotidiens, stations, premier/dernier jour",
     "select count(*), count(distinct station_id), min(day), max(day) from x")

show("autoroute vs route : c€/L, € pour 50 L", """
  with m as (select day, median(price) filter (where motorway) a,
                         median(price) filter (where not motorway) r from x group by day)
  select round(avg(a - r) * 100, 1), round(avg(a - r) * 50, 2) from m""")

show("10 % les moins chères vs médiane du dept", """
  with d as (select dept, day, median(price) med, quantile_cont(price, 0.10) p10
               from x where not motorway group by all having count(*) >= 5)
  select round(avg(med - p10) * 100, 1), round(avg(med - p10) * 50, 2) from d""")

show("écart max entre jours de la semaine", """
  with n as (select day, avg(price) p from x where not motorway group by day),
       r as (select day, p - avg(p) over (partition by yearweek(day)) dev from n),
       w as (select isodow(day) k, avg(dev) d from r group by k)
  select round((max(d) - min(d)) * 100, 2), round((max(d) - min(d)) * 50, 2) from w""")

show("25 % moins chères en janvier : nb, % encore en déc.", """
  with r as (select station_id, month(day) mo,
                    percent_rank() over (partition by dept, motorway, day order by price) pr from x),
       m as (select station_id, mo, avg(pr) apr from r where mo in (1, 12) group by all),
       j as (select a.station_id, a.apr jan, b.apr de
               from m a join m b on a.station_id = b.station_id and a.mo = 1 and b.mo = 12)
  select count(*) filter (where jan < 0.25),
         round(100.0 * count(*) filter (where jan < 0.25 and de < 0.25)
               / count(*) filter (where jan < 0.25), 1)
  from j""")
