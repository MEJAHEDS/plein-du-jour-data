-- Rang de chaque station parmi celles de son département, chaque jour et pour chaque carburant.
-- Les autoroutes sont comparées entre elles à part (elles fausseraient le classement).
select
    station_id, fuel, day, price, dept, motorway,
    count(*) over w as peers,
    percent_rank() over (w order by price) as pct_rank,
    median(price) over w as dept_median
from {{ ref('fct_station_daily_price') }}
window w as (partition by dept, motorway, fuel, day)
