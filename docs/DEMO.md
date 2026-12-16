# Scénario de démonstration — VoltPredict

**Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef

Objectif : montrer en **10 à 12 minutes** que la plateforme est complète, que les données
circulent du terrain jusqu'au dashboard, que le modèle est réellement entraîné et que la
gouvernance est opérationnelle.

Préparation : `docker compose up -d` doit être terminé, le bootstrap exécuté (voir
`README.md` §3). Vérifier avant de commencer :

```bash
docker compose ps                       # 10 services longs "running"/"healthy" (+ 2 one-shot termines)
curl -s http://localhost:8083/connectors/voltpredict-ops-cdc/status
```

---

## Séquence 0 — cadrage (30 s)

> « Un opérateur de 100 stations et 400 bornes ne sait pas quelles bornes seront libres
> dans 30 minutes. VoltPredict ingère 18 mois d'historique **et** le flux terrain en
> temps réel, contrôle la qualité, entraîne un modèle léger, et publie la probabilité de
> disponibilité borne par borne, avec un catalogue et un registre RGPD. »

Afficher le diagramme `docs/figures/architecture.png`.

## Séquence 1 — le pipeline batch (2 min)

1. **Airflow** http://localhost:8080 → DAG `voltpredict_daily` → onglet *Graph*.
   Montrer les 11 tâches vertes, les durées, l'ordre.
2. Cliquer sur `train` → *Logs* : montrer les deux runs MLflow, l'AUC de validation,
   la sélection du champion et les artefacts générés.
3. **MLflow** http://localhost:5000 → expérience `voltpredict_availability` :
   deux runs (`logreg`, `gbt`), paramètres, métriques (AUC ROC, AUC PR, accuracy, F1),
   artefacts (`roc_curve.json`, matrice de confusion, importance des features).
   Onglet *Models* → `voltpredict_availability` version `champion`.

Message : « le modèle n'est pas un mock : il est entraîné sur ~300 000 observations
générées par feature engineering Spark, avec un découpage temporel 70/15/15. »

## Séquence 2 — le lakehouse (1 min 30)

MinIO http://localhost:9001 (`minio` / `minio123`) → bucket `lakehouse` :

```
bronze/  silver/  gold/  _checkpoints/
```

- Ouvrir `gold/cube_usage/_delta_log/` : montrer les fichiers `*.json` de transaction
  (ACID, time travel).
- Dans un terminal :

```bash
docker compose exec airflow /opt/venv-jobs/bin/python -c "
import sys; sys.path.insert(0,'/opt/voltpredict')
from jobs.common import spark as SP
from config import settings as S
s = SP.get_spark('demo')
print(s.read.format('delta').load(S.gold('cube_usage')).count())
s.read.format('delta').load(S.gold('fact_sessions')).groupBy('city').count().show()
"
```

Message : « Bronze garde le brut, Silver nettoie et met en quarantaine, Gold expose un
modèle en étoile et un cube analytique calculé en Spark SQL. »

## Séquence 3 — la qualité (1 min)

```bash
docker compose exec postgres psql -U voltpredict -d serving -c \
 "select layer, table_name, expectations, succeeded, failed,
         round(success_rate::numeric, 3) as taux, success
    from serving.quality_results
   order by run_ts desc, layer, table_name limit 14;"
```

- Montrer une suite critique réussie (sessions) et le taux global.
- Ouvrir `docs/quality/quality_report.json` : détail des attentes (unicité,
  formats `^CP-\d{4}$`, plages d'énergie, fraîcheur).
- Option forte : casser volontairement une attente (par exemple `min_value: 400000`
  → `900000` sur `sessions_history`), relancer `gx_silver`, montrer la tâche Airflow en
  échec **et** `success_rate < 1`. Puis restaurer.

Message : « la qualité n'est pas un rapport PDF : un échec critique bloque le pipeline. »

## Séquence 4 — le temps réel (2 min 30)

1. **Kafka** : montrer les topics et un message.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --list
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic ev.charger_status --max-messages 3
```

2. **CDC Debezium** : modifier une borne dans `ops` et voir l'événement arriver.

```bash
docker compose exec postgres psql -U voltpredict -d ops -c \
 "update charge_points set power_kw = power_kw where charge_point_id='CP-0001';"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic ops.public.charge_points \
  --max-messages 1 --from-beginning
```

3. **Streaming** : montrer l'agrégat minute qui avance.

```bash
docker compose exec postgres psql -U voltpredict -d serving -c \
 "select minute_ts, events_total, session_started, session_ended, round(energy_kwh::numeric,2) as kwh
    from serving.realtime_kpi_minute order by minute_ts desc limit 8;"
```

4. **Grafana** http://localhost:3000 → dashboard *VoltPredict — Temps réel* :
   compteurs disponibles / en charge / en panne, énergie par quart d'heure, flux
   d'événements, table des bornes à risque. Laisser le rafraîchissement 30 s tourner :
   les compteurs bougent pendant la présentation.

## Séquence 5 — le modèle en production (1 min)

```bash
docker compose exec postgres psql -U voltpredict -d serving -c \
 "select city, station_name, charge_point_id, round(prob_available::numeric,3) as p,
         predicted_available, risk_level, target_ts
    from serving.predictions_latest order by prob_available limit 10;"
```

Montrer dans Superset le graphique « Répartition du risque » et la table « Bornes les
plus à risque ».

Message : « le score est recalculé à chaque run ; il est consommé par le dashboard
métier et par le monitoring temps réel. »

## Séquence 6 — Superset (2 min)

http://localhost:8088 (`admin` / `admin`) → *VoltPredict — Pilotage du réseau* :

1. cartes KPI : sessions, énergie, revenu, taux d'utilisation ;
2. sessions par ville, revenu par tranche horaire, énergie par classe de puissance ;
3. évolution quotidienne des sessions et de la disponibilité ;
4. heures les plus chargées, top 10 stations, occupation par type de jour ;
5. table des bornes à risque.

Puis *VoltPredict — Modèles, qualité et gouvernance* : performances MLflow, réconciliation
Lambda, contrôles GX, catalogue, registre RGPD.

## Séquence 7 — la réconciliation Lambda (1 min)

```bash
docker compose exec postgres psql -U voltpredict -d serving -c \
 "select hour_ts, batch_sessions, stream_sessions, round(sessions_diff_pct::numeric,2) as pct_s,
         batch_energy_kwh, stream_energy_kwh, round(energy_diff_pct::numeric,2) as pct_e, status
    from serving.reconciliation order by hour_ts desc;"
```

Message : « les 3 dernières heures sont vues deux fois — par le batch et par le flux. On
publie l'écart et un statut. C'est la contre-vérification que Kappa ne donne pas. »

## Séquence 8 — gouvernance et RGPD (1 min)

1. `docs/CATALOG.md` : ~40 tables, couche, propriétaire, classification, rétention,
   volumes mesurés.
2. Dashboard Superset « catalogue » et « registre RGPD ».
3. `docs/GOUVERNANCE_RGPD.md` : minimisation (`subscriber_key`), 5 traitements, rétention,
   matrice d'accès, art. 22.

```bash
docker compose exec postgres psql -U voltpredict -d serving -c \
 "select table_name, layer, classification, retention from governance.catalog_tables order by layer, table_name limit 12;"
```

## Séquence 9 — clôture (30 s)

- Ce qui est démontré : ingestion batch + CDC + streaming, lakehouse médaillon, qualité
  bloquante, ML réel avec registre, orchestration, deux outils de restitution, catalogue
  et RGPD.
- Limites assumées : dataset synthétique, broker unique, `local[4]`, horizon de prédiction
  unique.
- Piste : API d'inférence en ligne et horizons multiples (15/30/60 min).

---

## Aide-mémoire des URLs

| Outil | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MLflow | http://localhost:5000 | — |
| Superset | http://localhost:8088 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| MinIO | http://localhost:9001 | minio / minio123 |
| Kafka Connect | http://localhost:8083 | — |

## En cas de problème pendant la démo

| Symptôme | Réaction |
|---|---|
| Grafana vide | le simulateur tourne-t-il ? `docker compose logs --tail 20 simulator` ; relancer `docker compose restart simulator` |
| Pas de nouvelles prédictions | relancer `docker compose exec airflow /opt/venv-jobs/bin/python /opt/voltpredict/jobs/ml/score.py` |
| Réconciliation `EN_ATTENTE` | le rejeu des 3 h n'est pas encore consommé : attendre 1–2 min ou relancer le DAG |
| Superset lent au premier chargement | premier appel = compilation des requêtes ; recharger la page |
| Un conteneur en `unhealthy` | `docker compose logs --tail 50 <service>` puis `docker compose restart <service>` |
