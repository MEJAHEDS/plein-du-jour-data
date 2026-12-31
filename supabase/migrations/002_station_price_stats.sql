-- Plein du Jour : statistiques de prix par station, calculées chaque jour par le pipeline data
-- (data/ : ingestion des archives officielles + modèles dbt). Lecture publique via station_stats().

create table if not exists public.station_price_stats (
  station_id     text not null check (station_id ~ '^[0-9]{5,10}$'),
  fuel           text not null check (fuel in ('gazole', 'e10', 'sp95', 'sp98', 'e85', 'gplc')),
  dept           text not null,
  motorway       boolean not null default false,
  days_observed  smallint not null,
  cheap_days     smallint not null,       -- jours parmi les 25 % les moins chères du secteur
  cheap_share    real not null,
  typical_price  numeric(5, 3) not null,  -- prix médian sur la fenêtre (€/L)
  typical_gap    numeric(5, 3) not null,  -- écart médian au prix médian du secteur (€/L)
  first_day      date not null,
  history        smallint[] not null,     -- prix quotidiens en millièmes d'euro, du plus ancien au plus récent
  history_end    date not null,           -- date du dernier point de l'historique
  updated_at     timestamptz not null default now(),
  primary key (station_id, fuel)
);

-- Aucun accès direct : lecture par la fonction ci-dessous, écriture par le pipeline (rôle postgres).
alter table public.station_price_stats enable row level security;

create or replace function public.station_stats(p_station_id text)
returns table (
  fuel text, days_observed smallint, cheap_days smallint, cheap_share real,
  typical_price numeric, typical_gap numeric, first_day date, history smallint[], history_end date
)
language sql
stable
security definer
set search_path = ''
as $$
  select s.fuel, s.days_observed, s.cheap_days, s.cheap_share,
         s.typical_price, s.typical_gap, s.first_day, s.history, s.history_end
    from public.station_price_stats s
   where s.station_id = p_station_id;
$$;

revoke all on function public.station_stats(text) from public;
grant execute on function public.station_stats(text) to anon, authenticated;
