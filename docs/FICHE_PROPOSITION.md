# Fiche proposition — VoltPredict

**Sujet B : Prédire la disponibilité d'une borne de recharge pour véhicules électriques**

> **Mazine CHATER** — G1 IADATA — EMSI Moulay Youssef — Décembre 2026

---

## 1. Titre et problème posé

**VoltPredict — Anticiper la disponibilité des bornes de recharge pour réduire l'attente et les sessions perdues.**

Un opérateur exploite **100 stations et 400 points de charge** dans 4 agglomérations.
La disponibilité d'une borne n'est connue qu'*a posteriori* : ni le conducteur ni
l'exploitant ne sait si elle sera libre dans 30 minutes. Résultat : files d'attente,
abandons de charge, énergie et revenu perdus, sans visibilité sur les pannes à venir.
Le problème est **décisionnel** : transformer un flux technique (OCPP) et 18 mois de
sessions en **probabilité de disponibilité à court terme par borne**, pour l'exploitation
et pour l'usager.

## 2. Sources, volumes et mode d'accès

| Source | Nature | Volume | Accès |
|---|---|---|---|
| Exports de sessions de recharge | Batch CSV | 18 mois, **673 626 sessions** (~90 Mo) | Dépôt fichier, ingestion Spark planifiée |
| Référentiels stations / points de charge / tarifs / jours fériés | Batch CSV | 100 stations, 400 bornes, 4 grilles tarifaires, 5 ans de fériés | Dépôt fichier |
| **Flux OCPP de statut des bornes** | **Temps réel** | 400 bornes, heartbeat 15 min + événements à changement d'état (≈ 1 200 évts/h) | **Kafka** `ev.charger_status` |
| **Flux d'événements de session** | **Temps réel** | démarrage/fin de charge (≈ 120 sessions/h) | **Kafka `ev.session_events`** |
| **PostgreSQL opérationnel** `ops` (bornes, tarifs, ordres de maintenance) | **CDC** | 400 lignes + mises à jour tarifaires et interventions | **Debezium** → Kafka `ops.public.*` |
| Abonnés (`ops.subscribers`) | Référentiel nominatif | 25 000 comptes | **Non ingéré** dans le lakehouse (minimisation RGPD) |

Le flux CDC Debezium est le point d'entrée retenu pour les référentiels : il garantit que
toute modification d'une borne (nouvelle puissance, mise hors service, nouveau tarif)
est propagée au lakehouse en quelques secondes, sans rechargement complet.

## 3. Architecture : Lambda (justifiée)

**Choix : architecture Lambda** — chemin *batch* pour l'historique 18 mois et chemin
*speed* pour le temps réel, réconciliés dans Gold.

- Le **batch** traite l'historique complet : entraînement du modèle, cube
  multi-dimensions, KPI consolidés et reprises sur incident (rejeu d'un mois = relance
  du DAG).
- Le **speed** sert la décision « partir maintenant ou attendre », incompatible avec
  une latence de 24 h.
- **Kappa rejeté** : les exports CSV sont la source de vérité du passé, rejouer 18 mois
  de Kafka n'apporterait rien ; la rétention devrait couvrir plusieurs mois et les
  fenêtres ML 24 h / 7 j coûteraient plus cher en streaming.
  **Lambda avec réconciliation horaire sur 3 h** offre la meilleure fiabilité pour un
  coût maîtrisé.
- La **distribution est justifiée** par le volume : 673 k sessions, ~10 M événements OCPP
  sur 18 mois, 400 bornes × 48 créneaux/jour pour le ML — hors de portée d'un tableur ou
  d'un SGBD unique en batch.

## 4. Question prédictive et KPI

**Question** : *pour chaque borne et chaque créneau de 30 minutes, quelle est la probabilité qu'elle soit disponible (ni en charge, ni en panne) au créneau suivant ?*

| Type | Indicateur |
|---|---|
| Prédictif | AUC ROC et AUC PR du modèle champion, accuracy, précision/rappel sur la classe « indisponible », matrice de confusion |
| Opérationnel | Nombre de bornes prédites indisponibles à t+30 min par station, taux de disponibilité moyen observé, minutes de panne |
| Métier | Taux d'utilisation des bornes, sessions et énergie par station/heure, revenu estimé, heures les plus chargées, top 10 stations |
| Confiance | Taux de succès des contrôles Great Expectations, écart de réconciliation batch/speed (%), fraîcheur du flux temps réel |

## 5. Données personnelles et RGPD

Le seul identifiant de personne physique est la **clé abonné**, pseudonymisée en
`subscriber_key` (`sub_xxxxx`) avant toute écriture dans le lakehouse. Nom, e-mail,
téléphone et plaque d'immatriculation restent dans la base opérationnelle `ops`, hors
périmètre analytique.

- **Minimisation** (art. 5.1.c) : aucun champ nominatif dans Bronze/Silver/Gold.
- **Finalité** (art. 6.1.f, intérêt légitime) : amélioration du service et information
  des usagers ; pas de prospection ni de transfert hors UE.
- **Durées** : sessions pseudonymisées 36 mois, événements 90 jours, dataset ML
  12 mois, prédictions écrasées à chaque scoring.
- **Droits** (art. 15–17) : exercés sur `ops.subscribers` via le service client.
- **Art. 22** : le score est une **aide à la décision** ; aucune décision automatisée
  opposable à un conducteur (pas de refus d'accès automatique).
- **Sécurité** : comptes de service `superset_ro` / `grafana_ro` en `SELECT` seul,
  lakehouse non exposé, registre des traitements et catalogue publiés dans
  `governance.*`.

## 6. Répartition des rôles et stack

| Rôle | Périmètre | Livrables principaux |
|---|---|---|
| **A — Ingestion & lakehouse & qualité** | Kafka/Connect/Debezium, Bronze/Silver, Delta, Great Expectations | `data-generator/`, `jobs/batch/ingest_to_bronze.py`, `build_silver.py`, `jobs/streaming/`, `jobs/quality/` |
| **B — Analytique & ML** | Cube Spark SQL, KPI, feature engineering, MLlib, MLflow | `jobs/batch/build_gold.py`, `jobs/ml/`, registre MLflow, métriques |
| **C — Orchestration, restitution & gouvernance** | Airflow, Superset, Grafana, catalogue, RGPD, rapport | `airflow/dags/`, `superset/`, `grafana/`, `governance/`, `docs/` |

**Stack** : Docker Compose · PostgreSQL 16 · MinIO (S3) · Apache Kafka 3.8 (KRaft) ·
Debezium 2.5 · Spark 3.5 / Delta Lake 3.2 · Great Expectations 0.18 · Spark MLlib ·
MLflow 2.14 · Apache Airflow 2.9 · Apache Superset 3.1 · Grafana 11.1.

**Livrables** : dépôt Git (`docker compose up` reproductible), rapport 15–20 pages, soutenance 12–13 slides, démo live (batch + temps réel), fiche de contribution.
