-- Fiabilité de chaque station sur la fenêtre : part des jours où elle était
-- parmi les 25 % les moins chères de son secteur, prix habituel et historique quotidien.
{% set days = var('window_days') %}
with last as (
    select max(day) as last_day from {{ ref('fct_station_daily_rank') }}
),
spine as (
    select (last_day - (i * interval 1 day))::date as day from last, range(0, {{ days }}) t(i)
),
r as (
    select * from {{ ref('fct_station_daily_rank') }}
    where peers >= 8   -- trop peu de stations pour comparer sinon
      and day in (select day from spine)
),
stats as (
    select
        station_id,
        fuel,
        any_value(dept) as dept,
        any_value(motorway) as motorway,
        count(*) as days_observed,
        count(*) filter (where pct_rank <= 0.25) as cheap_days,
        round(count(*) filter (where pct_rank <= 0.25) / count(*), 3) as cheap_share,
        round(median(price), 3) as typical_price,
        round(median(price - dept_median), 3) as typical_gap,   -- écart habituel à la médiane du secteur (€/L)
        min(day) as first_day
    from r
    group by station_id, fuel
),
-- Historique aligné sur le calendrier : un point par jour, 0 quand la station n'avait pas de prix valable.
hist as (
    select k.station_id, k.fuel,
           list(coalesce(cast(round(r.price * 1000) as integer), 0) order by s.day) as history
    from stats k
    cross join spine s
    left join r on r.station_id = k.station_id and r.fuel = k.fuel and r.day = s.day
    group by k.station_id, k.fuel
)
select stats.*, hist.history, (select last_day from last) as last_day
from stats join hist using (station_id, fuel)
