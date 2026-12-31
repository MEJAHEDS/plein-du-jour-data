-- Fiabilité de plusieurs stations pour un carburant (pages ville du site, lecture publique).
create or replace function public.station_reliability(p_station_ids text[], p_fuel text)
returns table (
  station_id text, days_observed smallint, cheap_days smallint, cheap_share real, typical_gap numeric
)
language sql
stable
security definer
set search_path = ''
as $$
  select s.station_id, s.days_observed, s.cheap_days, s.cheap_share, s.typical_gap
    from public.station_price_stats s
   where s.station_id = any (p_station_ids[1:600])
     and s.fuel = p_fuel;
$$;

revoke all on function public.station_reliability(text[], text) from public;
grant execute on function public.station_reliability(text[], text) to anon, authenticated;
