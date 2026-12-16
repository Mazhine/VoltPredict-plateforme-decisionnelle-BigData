# Support de soutenance — VoltPredict

13 slides — 10 minutes de présentation + démonstration. Le fichier `SOUTENANCE.pptx`
est généré depuis ce plan par `docs/make_slides.py`.

---

## Slide 1 — VoltPredict : prédire la disponibilité des bornes

- *Prédire la disponibilité d'une borne de recharge pour véhicules électriques*
- Projet Processus Décisionnel BigData — sujet B
- **Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef
- Architecture **Lambda** · 12 services Docker · données 18 mois + temps réel

> *Notes : annoncer le fil rouge — « une question simple, une plateforme complète :
> cette borne sera-t-elle libre dans 30 minutes ? »*

---

## Slide 2 — Le problème

**Aujourd'hui : on constate. Il faudrait anticiper.**

- 100 stations, **400 bornes**, 4 agglomérations
- L'état des bornes est connu **maintenant**, jamais **dans 30 minutes**
- Conséquences : files d'attente, abandons de charge, revenu non réalisé, pannes subies
- Trois horizons à concilier : rentabilité (passé), supervision (instant), disponibilité (30 min)

> *Notes : insister sur le fait que le problème est décisionnel, pas technique. Le
> conducteur décide « partir ou attendre » ; l'exploitant décide « réallouer ou
> maintenir ».*

---

## Slide 3 — Question prédictive et indicateurs

**`label_available(borne, t) = 1` si la borne est libre à `t + 30 min`**

| Famille | Indicateurs |
|---|---|
| Modèle | AUC ROC, AUC PR, accuracy, précision / rappel, matrice de confusion |
| Décision | probabilité par borne, classe, niveau de risque |
| Exploitation | utilisation, disponibilité, sessions, énergie, revenu, minutes de panne |
| Confiance | taux de succès qualité, écart batch/speed, fraîcheur du flux |

> *Notes : souligner que la cible est construite sur l'occupation réelle à t+30 min, et
> que les features n'utilisent que le passé (pas de fuite).*

---

## Slide 4 — Sources, volumes et accès

| Source | Mode | Volume |
|---|---|---|
| Exports de sessions | batch CSV | **673 626 sessions** (18 mois, 90 Mo) |
| Référentiels (stations, bornes, tarifs) | batch | 100 / 400 / 4 |
| Statut des bornes (OCPP) | **flux Kafka** | ~1 200 évts/h, 5 topics |
| Référentiels et maintenance | **CDC Debezium** | à chaque écriture |
| Abonnés | base `ops` | **jamais ingéré** (RGPD) |

**Pourquoi distribuer ?** 673 k sessions, ~10 M d'observations de créneaux, ~11,8 M
événements sur 18 mois → agrégations et fenêtres glissantes au-delà d'un SGBD unique.

> *Notes : montrer qu'il y a bien au moins un flux et un CDC, exigence du cahier des
> charges.*

---

## Slide 5 — Architecture Lambda (justifiée)

![Architecture](figures/architecture.png)

Batch pour l'historique et la reproductibilité · Speed pour la fraîcheur ·
**Réconciliation sur 3 heures** comme contre-vérification.

> *Notes : Kappa rejeté — rejeu de 18 mois inutile, features fenêtrées coûteuses en
> streaming, et surtout aucune mesure indépendante pour détecter une dérive.*

---

## Slide 6 — Ingestion et lakehouse médaillon

![Flux](figures/flux_lambda.png)

- **Bronze** : copie brute + métadonnées (`_batch_id`, `_ingested_at`), texte
- **Silver** : typage, déduplication, **quarantaine** (2 020 lignes rejetées), dimensions en `MERGE`
- **Gold** : étoile, cube, KPI, dataset ML, prédictions, agrégats temps réel
- Delta Lake : ACID, time travel, `MERGE` idempotent

> *Notes : expliquer pourquoi Delta et pas Parquet — deux écrivains concurrents (batch et
> streaming) sur le même lakehouse.*

---

## Slide 7 — Qualité : bloquante, pas décorative

**Great Expectations 0.18 — 14 suites, exécutées à l'entrée de Silver et sur Gold**

- Complétude, unicité, formats (`^CP-\d{4}$`), plages physiques, cohérence temporelle
- Une suite **critique** en échec → job en erreur → pipeline arrêté
- Tables temps réel vides au premier run → `allow_empty` (non bloquant)
- Résultats dans `serving.quality_results`, `quality_report.json`, Superset et Grafana

> *Notes : si le temps le permet, casser une attente en direct et montrer la tâche
> Airflow passer au rouge.*

---

## Slide 8 — Analytique : cube Spark SQL et KPI

- Modèle en étoile : `fact_sessions`, `dim_charge_point`, `kpi_station_daily`,
  `station_hourly_usage`
- **Cube `GROUPING SETS`** : ville × station × classe de puissance × tranche horaire ×
  type de jour, en une seule table
- KPI : utilisation, disponibilité estimée, minutes de panne, revenu
- Une table sert plusieurs questions métier (villes, heures, week-end, bornes rapides)

> *Notes : montrer qu'aucune table d'agrégats n'est dupliquée : les NULL de GROUPING SETS
> portent les totaux partiels.*

---

## Slide 9 — Machine learning

**27 features sans fuite · découpage temporel 70/15/15 · 2 modèles légers**

| Modèle | AUC ROC (test) | AUC PR | Accuracy | F1 (indispo.) |
|---|---|---|---|---|
| Régression logistique | 0,846 | 0,949 | 0,884 | 0,661 |
| GBTClassifier (champion) | **0,867** | **0,956** | **0,893** | **0,686** |

- Features clés : profil historique de la borne (`point_avg_duration_min`), sessions de la
  station sur 24 h, type de station, taux d'occupation ; l'heure pèse peu
- Champion promu par l'alias MLflow `champion`, scoring toutes les 15 minutes
- Sortie : `serving.predictions_latest` (400 bornes, probabilité + niveau de risque)

> *Notes : assumer la simplicité — l'objectif est un modèle réentraînable à chaque run,
> pas un concours Kaggle. Point à discuter : la feature dominante est le profil
> historique de la borne (signature par borne), donc vigilance sur les nouvelles bornes.

---

## Slide 10 — Orchestration, MLOps et réconciliation

```
ingest → silver → gx_silver → gold → features → train → score
       → gx_gold → reconcile → export_serving → catalog      (02:00)
```

- Airflow LocalExecutor, `retries`, reprise idempotente par `_batch_id`
- Watchdog streaming toutes les 5 minutes (fraîcheur)
- MLflow : 2 runs, métriques, artefacts, registre, alias `champion`
- **Réconciliation** : sessions et énergie batch vs speed sur 3 h → `OK` / `WARN` / `ALERT`

> *Notes : c'est le point qui justifie Lambda ; montrer la table `serving.reconciliation`.*

---

## Slide 11 — Restitution : Superset et Grafana

![Superset (batch) et Grafana (temps réel) — captures d'écran réelles](figures/dashboard_collage.png)

**Superset (à gauche)** : 2 dashboards, 20 graphiques (pilotage batch et gouvernance). **Grafana (à droite)** : 2 dashboards, 22 panneaux (temps réel et santé du pipeline). Comptes `superset_ro` et `grafana_ro` en lecture seule.

> *Notes : expliquer pourquoi deux outils — la question posée n'est pas la même :
> « comment évolue l'usage ? » vs « que se passe-t-il maintenant ? ».*

---

## Slide 12 — Gouvernance et RGPD

- **Catalogue** : ~40 tables, couche, propriétaire, classification, rétention, volumes
  mesurés, lignage (~52 arêtes) → `governance.*` + `docs/CATALOG.md`
- **Minimisation** : identités dans `ops.subscribers` seulement ; `subscriber_key`
  pseudonymisé dans le lakehouse
- **5 traitements** documentés (finalités, bases légales, durées)
- **Art. 22** : le score est une aide à la décision, jamais un refus automatisé
- Comptes de service en lecture seule, cloisonnement des bases

> *Notes : insister sur la traçabilité « d'où vient ce chiffre ? » de bout en bout.*

---

## Slide 13 — Bilan, limites, perspectives

**Démontré** : ingestion batch + flux + CDC, médaillon Delta, qualité bloquante, ML réel
avec registre, orchestration, deux restitutions, catalogue et RGPD.

**Limites assumées** : données synthétiques, broker unique, `local[4]`, horizon unique,
scoring batch, purge de rétention non planifiée.

**Perspectives** : horizons 15/30/60 min, API d'inférence, détection de dérive,
maintenance prédictive, purge automatisée.

> *Notes : terminer par la démonstration live (Airflow → Grafana → Superset), 5 minutes,
> en suivant `docs/DEMO.md`.*
