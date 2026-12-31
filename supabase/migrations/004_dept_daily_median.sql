-- Prix médian par département, carburant et jour (pipeline data/). Sert à calculer, dans le
-- carnet de pleins de l'app, l'économie de chaque plein par rapport au prix médian local.
create table if not exists public.dept_daily_median (
  dept          text not null check (dept ~ '^[0-9]{2,3}$'),
  fuel          text not null check (fuel in ('gazole', 'e10', 'sp95', 'sp98', 'e85', 'gplc')),
  day           date not null,
  median_price  numeric(5, 3) not null,
  stations      smallint not null,
  updated_at    timestamptz not null default now(),
  primary key (dept, fuel, day)
);

alter table public.dept_daily_median enable row level security;

create or replace function public.dept_medians(p_depts text[], p_from date)
returns table (dept text, fuel text, day date, median_price numeric)
language sql
stable
security definer
set search_path = ''
as $$
  select m.dept, m.fuel, m.day, m.median_price
    from public.dept_daily_median m
   where m.dept = any (p_depts[1:20])
     and m.day >= greatest(p_from, current_date - 400);
$$;

revoke all on function public.dept_medians(text[], date) from public;
grant execute on function public.dept_medians(text[], date) to anon, authenticated;
