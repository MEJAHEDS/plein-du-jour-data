select * from {{ ref('mart_station_reliability') }}
where cheap_share < 0 or cheap_share > 1 or cheap_days > days_observed or len(history) != {{ var('window_days') }}
