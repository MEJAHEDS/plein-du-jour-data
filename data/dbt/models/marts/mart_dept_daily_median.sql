-- Prix médian par département, carburant et jour (hors autoroute) : référence pour
-- « Vos économies réelles » dans le carnet de pleins de l'app.
select
    dept,
    fuel,
    day,
    round(median(price), 3) as median_price,
    count(*) as stations
from {{ ref('fct_station_daily_price') }}
where not motorway
group by dept, fuel, day
having count(*) >= 5
