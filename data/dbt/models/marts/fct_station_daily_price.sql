-- Prix affiché par chaque station en fin de journée, pour chaque jour de la fenêtre
-- (dernier prix connu, s'il a moins de max_price_age_days jours).
{% set days = var('window_days') + 1 %}
with bounds as (
    select max(changed_at)::date as last_day from {{ ref('stg_price_changes') }}
),
days as (
    select (last_day - (i * interval 1 day))::date as day
    from bounds, range(0, {{ days }}) t(i)
),
changes as (
    select * from {{ ref('stg_price_changes') }}
    where changed_at >= (select last_day from bounds) - interval {{ days + var('max_price_age_days') }} day
),
pairs as (
    select distinct station_id, fuel from changes
),
latest as (
    select
        p.station_id, p.fuel, d.day,
        arg_max(c.price, c.changed_at) as price,
        max(c.changed_at) as changed_at
    from pairs p
    cross join days d
    join changes c
      on c.station_id = p.station_id and c.fuel = p.fuel
     and c.changed_at < d.day + interval 1 day
     and c.changed_at >= d.day - interval {{ var('max_price_age_days') }} day
    group by all
)
select l.*, s.dept, s.motorway
from latest l
join {{ ref('stg_stations') }} s using (station_id)
