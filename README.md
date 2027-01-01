# Plein du Jour · pipeline data

[![ci](https://github.com/MEJAHEDS/plein-du-jour-data/actions/workflows/ci.yml/badge.svg)](https://github.com/MEJAHEDS/plein-du-jour-data/actions/workflows/ci.yml)

Le pipeline qui calcule, chaque jour, **quelles stations-service restent vraiment les moins chères** et
**combien un conducteur a économisé** sur ses pleins. Il alimente [Plein du Jour](https://pleindujour.fr),
une appli iPhone et web gratuite, sans publicité, construite sur les prix officiels des carburants.

En production depuis le 18 décembre 2026, une exécution par jour.

*English summary at the bottom.*

---

## Le problème

Les applis de prix des carburants montrent le prix **du jour**. Deux questions restent sans réponse :

1. **Une station pas chère aujourd'hui l'est-elle encore demain ?** Une promo d'un jour ne vaut pas une
   station qui reste bon marché toute l'année, et c'est celle-là qu'on veut choisir comme station habituelle.
2. **Combien est-ce que j'économise vraiment ?** Pour un chauffeur VTC qui fait un ou deux pleins par semaine,
   la réponse doit être un montant en euros, pas une impression.

Il faut pour ça l'historique complet des prix de ~10 000 stations, nettoyé, classé par département et par jour.

## Ce que ça produit dans l'appli

| Donnée calculée | Affichée dans l'appli |
|---|---|
| Part des jours où la station était parmi les 25 % les moins chères de son département (90 jours) | Badge « Régulièrement parmi les moins chères » dans la fiche station |
| Historique quotidien du prix (90 jours) | Courbe de prix dans la fiche station |
| Prix médian de chaque département, chaque jour | « −6 c€/L · 3 € économisés » sur chaque plein du carnet, total du mois |

## Architecture

```mermaid
flowchart LR
  A["Fichiers quotidiens officiels<br/>donnees.roulez-eco.fr<br/>(XML zippé, Licence Ouverte)"] -->|ingest.py| B["Lac Parquet incrémental<br/>une ligne par changement de prix"]
  B -->|dbt + DuckDB| C["staging<br/>stg_price_changes · stg_stations"]
  C --> D["faits<br/>fct_station_daily_price<br/>fct_station_daily_rank"]
  D --> E["marts testés<br/>mart_station_reliability<br/>mart_dept_daily_median"]
  E -->|export.py · upsert par lots| F[("Supabase Postgres<br/>RLS, lecture via RPC")]
  F --> G["Appli Flutter<br/>iPhone + web"]
  H["GitHub Actions<br/>tous les jours"] -.-> A
```

| Étape | Fichier | Rôle |
|---|---|---|
| Ingestion | [`data/ingest.py`](data/ingest.py) | Ajoute au lac les fichiers quotidiens officiels des jours manquants (XML lu en flux, mémoire constante), fenêtre glissante de 400 jours |
| Staging | [`stg_price_changes`](data/dbt/models/staging/stg_price_changes.sql), [`stg_stations`](data/dbt/models/staging/stg_stations.sql) | Typage, filtres de prix aberrants, département (Corse et outre-mer compris), autoroute ou route |
| Prix journalier | [`fct_station_daily_price`](data/dbt/models/marts/fct_station_daily_price.sql) | Prix affiché en fin de journée ; un prix non modifié depuis plus de 8 jours est considéré comme périmé |
| Classement | [`fct_station_daily_rank`](data/dbt/models/marts/fct_station_daily_rank.sql) | Rang de chaque station dans son département, chaque jour ; les autoroutes sont classées entre elles |
| Fiabilité | [`mart_station_reliability`](data/dbt/models/marts/mart_station_reliability.sql) | Agrégat 90 jours par station et carburant, historique aligné sur le calendrier |
| Médianes | [`mart_dept_daily_median`](data/dbt/models/marts/mart_dept_daily_median.sql) | Prix médian par département et par jour (hors autoroute, au moins 5 stations) |
| Export | [`data/export.py`](data/export.py) | Lots SQL idempotents (`insert … on conflict do update`), envoyés avec `psql` |
| Base | [`supabase/migrations`](supabase/migrations) | Tables sous RLS, aucun accès direct ; l'appli lit par des fonctions `security definer` |

## Choix techniques

- **DuckDB plutôt qu'un entrepôt cloud.** Une année, c'est 5,4 millions de changements de prix : ça tient sur
  un portable et dans un runner GitHub gratuit, en deux minutes et demie. Les modèles sont en SQL standard
  et passeraient sur BigQuery en changeant le profil dbt.
- **13 tests dbt à chaque exécution** : unicité des clés, valeurs non nulles, part de jours bon marché entre 0
  et 1. Si un test échoue, rien n'est envoyé en base.
- **Un export qui ne peut pas vider la base.** Les anciennes lignes ne sont purgées que si le calcul du jour
  dépasse 10 000 lignes : une archive tronquée ou un format changé ne fait pas disparaître les données de l'appli.
- **Aucune clé dans le code.** L'URL de la base est un secret GitHub, vérifiée au démarrage avec un message
  d'erreur explicite (vide, ou pas au format `postgresql://`).
- **Lecture publique sans exposer les tables.** L'appli utilise une clé anonyme ; elle ne peut qu'appeler
  trois fonctions en lecture (`station_stats`, `station_reliability`, `dept_medians`), avec des paramètres bornés.
- **Ne pas dépendre d'un seul fichier source.** Le 31 décembre 2026, l'archive annuelle officielle a été
  republiée avec tous ses prix vides. Le pipeline s'est arrêté sans rien écraser, puis est passé à un lac
  incrémental : il garde son historique entre deux exécutions et y ajoute chaque jour le fichier quotidien
  officiel. L'archive annuelle ne sert plus qu'à reconstruire une année (`--backfill`).
- **Planification réaliste.** Le cron de GitHub prend parfois plusieurs heures de retard. Le pipeline a un
  créneau de secours qui vérifie d'abord si l'exécution du jour a déjà réussi ; comme l'export est
  idempotent, une double exécution ne casse rien.

## Ce que disent les données (gazole, 2026)

Calculé sur 3,09 millions de prix journaliers de 9 809 stations, du 1er janvier au 30 décembre 2026.
Reproductible avec [`analysis/stats_2026.py`](analysis/stats_2026.py), à partir de l'archive annuelle 2026
(calcul fait le 31 décembre, avant que la source ne republie cette archive vide).

| Question | Réponse |
|---|---|
| L'autoroute coûte combien de plus ? | **+12,0 c€/L**, soit environ **6 €** sur un plein de 50 L |
| Choisir une station parmi les 10 % les moins chères de son département rapporte combien ? | **6,7 c€/L** sous la médiane, soit environ **3,30 €** par plein de 50 L |
| Y a-t-il un « jour moins cher » pour faire le plein ? | Pas vraiment : **0,7 c€/L** d'écart au maximum entre jours de la semaine, environ **0,35 €** par plein |
| Les stations bon marché le restent-elles ? | Sur 2 158 stations parmi les 25 % les moins chères en janvier, **44 %** l'étaient encore en décembre (25 % si c'était le hasard) |

Conclusion : **le choix de la station compte environ dix fois plus que le jour du plein**, et une partie des
stations bon marché le restent toute l'année. C'est exactement ce que l'appli met en avant.

## Lancer en local

```sh
python3 -m venv .venv && .venv/bin/pip install -r data/requirements.txt
.venv/bin/python -I data/ingest.py                          # fichiers quotidiens -> data/lake/
(cd data/dbt && ../../.venv/bin/dbt build --profiles-dir .) # modèles + tests
.venv/bin/python -I data/export.py                          # lots SQL dans data/out/ (sans envoi)
.venv/bin/python -I data/ingest.py --backfill 2026 && .venv/bin/python -I analysis/stats_2026.py  # chiffres ci-dessus
```

L'envoi en base (`export.py --push`) tourne en production depuis le dépôt de l'application, qui reste privé.
Ce dépôt contient l'intégralité du code data, à l'identique.

## Données et licence

- Prix : flux officiel des prix des carburants, publié par l'État sous
  [Licence Ouverte](https://www.etalab.gouv.fr/licence-ouverte-open-licence/). Plein du Jour est un projet
  personnel indépendant, sans lien avec l'administration.
- Code : licence MIT.

---

## English summary

A daily batch pipeline behind [Plein du Jour](https://pleindujour.fr), a free, ad-free fuel price app for France.
It ingests the official open-data price archives (5.4M price changes in 2026) into Parquet, models them with
**dbt on DuckDB** (13 tests), and upserts the results into **Supabase Postgres**, where the Flutter app reads them
through row-level-secured RPCs. It answers two questions the live price can't: *which stations stay cheap over
time* (share of days in the cheapest quartile of their département over 90 days) and *how much a driver actually
saved* on each fill-up (vs. the département's daily median). Runs daily on GitHub Actions, in production since
December 2026.

Key finding from 2026 diesel data: picking a station in the cheapest 10% saves about 10× more than picking the
"right" weekday.

---

Soufiane Mejahed · [soufianemejahed.com](https://soufianemejahed.com) ·
[LinkedIn](https://www.linkedin.com/in/soufiane-mejahed-569345251/)
