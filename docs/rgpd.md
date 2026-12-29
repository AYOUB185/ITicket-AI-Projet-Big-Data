# Protection des données et RGPD

> Document de travail à valider avec l'encadrant. Au Maroc, la loi 09-08 (CNDP) s'applique également.

## Données personnelles identifiées

| Donnée | Où | Traitement |
|---|---|---|
| Nom, e-mail du compte | PostgreSQL `app_users` | Minimisée (nom + e-mail seulement), effaçable |
| Mot de passe | `app_users.password_hash` | **bcrypt** (12 tours), jamais stocké en clair |
| Identifiants (client, technicien, UCI `caller_id`…) | Bronze (brut) | **Pseudonymisés** dès Silver : SHA-256 salé par `PSEUDO_SECRET`, 16 caractères |
| Texte libre (titre, description, commentaires) | PostgreSQL, Bronze CDC | Silver : HTML retiré, e-mails/IP/téléphones/mots de passe masqués |
| Informations techniques sensibles | texte libre | Masquage `[IP]`, `[SECRET]` ; message d'avertissement dans le formulaire |

## Finalités et base de traitement (proposition)

- Finalité : gestion et priorisation des incidents informatiques, pilotage du support, amélioration des modèles.
- Base : exécution d'une mission / intérêt légitime de l'organisation (à confirmer) ; consentement recueilli à
  l'inscription des clients dans le prototype.

## Durées de conservation (proposition)

| Couche | Durée |
|---|---|
| Kafka | 7 jours (`KAFKA_LOG_RETENTION_HOURS=168`) |
| Bronze (brut, accès restreint) | 90 jours puis `VACUUM` |
| Silver / Gold (pseudonymisés) | durée du projet |
| Comptes inactifs | 12 mois |

## Contrôle d'accès

RBAC client / technicien / administrateur dans l'application ; rôles PostgreSQL à moindre privilège
(`debezium` : réplication + SELECT sur les 2 tables publiées ; `iticket_reader` : lecture seule) ; Bronze et
journaux réservés aux administrateurs ; secrets hors Git (`.env`, `secrets.properties`, `FileConfigProvider`).

## Procédure d'effacement (droit à l'effacement)

1. **PostgreSQL** — écran *Administration → RGPD* : le compte est anonymisé (`efface-<id>@invalid`), titres,
   descriptions et commentaires remplacés. L'UPDATE est capté par Debezium.
2. **Silver / Gold** — ne contiennent que des identifiants pseudonymisés ; la nouvelle version anonymisée du ticket
   remplace l'ancienne dans `tickets_current` (MERGE ordonné) puis dans Gold au recalcul.
3. **Bronze / Silver events (historique)** — exécuter dans un `spark-sql` :
   ```sql
   DELETE FROM delta.`/lakehouse/bronze/cdc_events` WHERE value LIKE '%"client_id":<id>,%';
   UPDATE delta.`/lakehouse/silver/ticket_events` SET title_clean = NULL, description_clean = NULL
     WHERE source = 'STREAMLIT' AND caller_pid = '<pseudonyme>';
   VACUUM delta.`/lakehouse/bronze/cdc_events` RETAIN 168 HOURS;
   ```
4. **Kafka** — expiration par rétention (7 jours) ; pour un effacement immédiat, supprimer/recréer le topic hors
   production.
5. **Sauvegardes** — effacement appliqué à la restauration (registre des demandes conservé).
6. Tracer la demande (date, demandeur, actions) dans le registre des traitements.

## Exports et démonstration

L'export CSV de l'administration ne contient **ni texte libre ni contact** et pseudonymise tous les identifiants.
Les données de démonstration de charge sont marquées `is_simulated` et exclues des KPI.
