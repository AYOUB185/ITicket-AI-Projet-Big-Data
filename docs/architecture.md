# Architecture et choix techniques

## 1. Lambda + Medallion

| Chemin | Déclencheur | Traitement | Sortie |
|---|---|---|---|
| Batch | Airflow (`iticket_batch_pipeline`, 2h UTC) | UCI #498 → Bronze → candidats → GX → Silver → ML → Gold | Gold **recalculé** sur l'état consolidé, publié atomiquement |
| Speed | Service continu (`spark-streaming`) | PostgreSQL → Debezium → Kafka → Bronze → candidats → GX → Silver → prédiction | Gold **provisoire** (MERGE par clé métier) |

Les deux chemins partagent : le schéma unifié d'événement (`Cleaning.EventColumns`), les règles de nettoyage
(`Cleaning.scala`), la suite Great Expectations et l'admission Silver (`SilverAdmission.scala`).

## 2. Clés et idempotence

| Élément | Clé | Garantie |
|---|---|---|
| Clé métier | `(source, incident_id)` | Un ticket = une ligne en `tickets_current` et en `fact_tickets` |
| Clé événement UCI | `sha256(source, number, sys_mod_count, sys_updated_at, incident_state)` | Unicité contrôlée par GX |
| Clé événement CDC | `sha256(source, id, row_version, suppression)` | Un snapshot `r` et une création `c` de même version ne font qu'un |
| Lot | `batch_id` (`uci-<sha12>`, `cdc-<époque>`, `replay-<horodatage>`) | `replaceWhere` : rejouer un lot remplace ce lot |

- `silver/ticket_events` : insertion des seules clés absentes (MERGE `whenNotMatched`).
- `silver/tickets_current` : MERGE **ordonné** par `(event_version, event_ts, is_deleted)` — un événement en retard
  n'écrase jamais une version plus récente (gestion des événements tardifs par version, pas par heure d'arrivée).
- `gold/fact_tickets` : MERGE provisoire par `ticket_key` en streaming, puis **overwrite Delta** (transaction
  atomique) par le batch ; contrôle `require(dup == 0)` avant publication.
- PostgreSQL `gold.*` : écriture dans `<table>__new` puis `DROP` + `RENAME` dans une transaction.

## 3. Éviter les boucles CDC

Les prédictions sont écrites dans `ticket_predictions`, table **absente de la publication** `iticket_pub`.
Le seul retour vers `tickets` est le passage `CREE/EN_ATTENTE_CLASSIFICATION → CLASSIFIE` : il produit un unique
événement supplémentaire, après lequel la condition n'est plus vraie (point fixe, pas de boucle).

## 4. Fiabilité et reprise

- Checkpoints persistants (volume `lakehouse/_checkpoints`) pour les trois requêtes streaming.
- `failOnDataLoss=false`, `maxOffsetsPerTrigger` pour lisser les pics.
- Conflits Delta entre recalcul batch et MERGE streaming : micro-lot rejoué (3 essais) — sans effet de bord
  grâce à l'idempotence.
- Service GX : un lot n'est marqué traité (`gx_runs`) qu'**après** écriture des admis et des rejets ; un crash
  entraîne une revalidation, absorbée par l'admission idempotente.
- Airflow : retries exponentiels, `on_failure_callback` → journal + métrique `iticket_airflow_task_failed`.

## 5. Machine Learning

- Deux jeux de variables : `common` (contact, impact, urgence, jour et heure d'ouverture), présentes aussi dans les
  tickets de l'application → modèle **servi** ; `full` (toutes les variables historiques) → comparaison seulement.
- Catégorie des tickets de l'application : proposition par mots-clés (`CategoryRules`), confiance = part des
  occurrences de la catégorie retenue ; faible confiance si < 0,6 ou un seul mot-clé.
- Grain : un incident ; variables **connues à l'ouverture** (premier événement) ; cibles issues du dernier
  événement (`made_sla`) ou de la priorité à l'ouverture. Champs postérieurs interdits.
- Séparation 70/15/15 **chronologique par incident** (aucun incident commun, vérifié par `require`).
- Modalités rares regroupées (`__RARE__`, seuils calculés sur l'entraînement et intégrés au `PipelineModel`) ;
  pondération inverse des fréquences calculée sur l'entraînement.
- Sélection sur la validation (F1 macro puis rappel de la classe critique) ; évaluation finale sur le test
  indépendant ; baseline : règle impact × urgence (priorité) ou classe majoritaire (risque SLA).
- Seuil de confiance choisi en validation (précision ≥ 0,90 avec ≥ 50 % de couverture) ; en dessous, la
  prédiction est signalée « faible confiance » au technicien.
- Promotion (`mlops/track_and_promote.py`) : F1 macro test > baseline ET pas de régression vs champion
  (F1 macro, rappel critique). Le champion est copié atomiquement dans `models/<nom>/champion`, rechargé à
  chaud par le streaming (horodatage de `champion.properties`). Retour arrière : `--rollback`.

## 6. Supervision (Grafana, distinct du dashboard métier)

| Domaine | Source des métriques |
|---|---|
| Kafka / CDC | kafka-exporter (débit, retard consommateur) ; iticket-exporter (état Debezium) |
| Spark Streaming | `PrometheusServlet` natif (`spark.metrics.namespace=iticket`) : latence, débits |
| Airflow / GX | statsd-exporter ; Pushgateway (`gx_*`, `iticket_airflow_task_failed`) |
| Infrastructure | node-exporter, cAdvisor ; disponibilité HTTP via iticket-exporter |
