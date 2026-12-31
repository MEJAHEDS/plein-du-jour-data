-- Stations : département (secteur de comparaison) et type route / autoroute.
select
    station_id,
    cp,
    case
        when cp like '20%' then '20'          -- Corse
        when cp like '97%' then left(cp, 3)   -- outre-mer (hors flux métropole en pratique)
        else left(cp, 2)
    end as dept,
    pop = 'A' as motorway,
    lat,
    lon,
    city
from {{ source('lake', 'stations') }}
where cp is not null and length(cp) = 5
