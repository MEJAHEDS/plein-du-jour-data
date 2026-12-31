-- Changements de prix nettoyés : prix plausibles, doublons retirés.
select distinct
    station_id,
    fuel,
    changed_at,
    round(price, 3) as price
from {{ source('lake', 'price_changes') }}
where price between 0.3 and 4.0
