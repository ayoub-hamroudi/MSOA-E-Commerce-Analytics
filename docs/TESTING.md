> **État courant ANA02 :** runtime MySQL 8.4.13 uniquement, candidat local 2.0.0. Voir [ANA02](ANA02.md) et le README pour les commandes actuelles, la sécurité JWT obligatoire et les preuves. Les passages SQLite et résultats datés ci-dessous sont historiques et ne décrivent pas le runtime actif.

# Validation réelle — 25 novembre 2026

## Commandes et résultats

```powershell
.\mvnw.cmd --no-transfer-progress compile
.\mvnw.cmd --no-transfer-progress test -Danalytics.kafka.integration.bootstrap=localhost:9092
.\mvnw.cmd --no-transfer-progress -DskipTests package
```

Compilation : BUILD SUCCESS. Tests : **32, échecs 0, erreurs 0, ignorés 0**.
Packaging après les tests réussis : BUILD SUCCESS ; skipTests évite seulement de
répéter la suite, pas de masquer un échec. Java 17.0.17, release 17.
Résolution : starter Kafka 4.1.2, spring-kafka 4.1.2, kafka-clients 4.2.2.

Le premier testCompile avait échoué sur une référence de constructeur ambiguë dans
le helper ProcessingTestContext. Elle a été remplacée par un Supplier explicite ;
la suite complète a ensuite réussi. Aucun échec n'est laissé ignoré.

## Suites

| Suite | Exécutions | Preuves |
|---|---:|---|
| CatalogEventParserTest | 22 | Trois types, 16 contrats invalides, clé discordante, cinq IDs legacy, précision décimale |
| EventProcessingTest | 7 | Persistance, stats/prix, déduplication UUID/coordonnées, conflit, legacy/rejets, rollback SQL/reprise, redémarrage, prix inchangé |
| AnalyticsApiTest | 2 | Six routes GET, réponses, pagination invalide, ID invalide, refus POST |
| KafkaReplayIntegrationTest | 1 | Kafka Docker réel, redémarrages, erreur durable, offsets, replay isolé et absence de double comptage |

Rapports détaillés : target/surefire-reports/TEST-*.xml ; journal complet :
target/phase3-tests.log. Ces artefacts sont ignorés par Git.
Sans analytics.kafka.integration.bootstrap, le test Kafka réel est ignoré par
condition explicite ; ce n'est alors pas une validation complète de la phase.

## Isolation et erreurs simulées

Les tests de persistance/API utilisent @TempDir. Le test Kafka crée un topic
analytics-it-UUID (une partition, réplication 1, rétention des messages une heure)
et ses propres groupes. Aucun accès à SQLite Catalog, aucun message de test dans
catalog-events. Aucun reset de catalog-replay-01. Le topic de test reste présent ;
la rétention des messages ne supprime pas le topic.

Le test d'interruption pose un trigger uniquement dans sa base temporaire et le
retire avant reprise. Les logs ERROR de panne de persistance et d'arrêt du listener
sont attendus ; les assertions vérifient qu'aucun offset échoué n'est validé.
Pas de garantie exactly-once SQLite/Kafka, ni de test de panne électrique réelle.

## Vérification du service démarré sur 8087

Les six GET ont répondu 200 ; limit=0 a répondu 400. Résultat observé :
- receivedRecords.LEGACY_DEMO=5 ; ACCEPTED/DUPLICATE/REJECTED=0.
- acceptedEvents=created=updated=deleted=0 ; historique métier/prix vide.
- /analytics/invalid-events contient les cinq offsets 0..4 et leur payload ancien.
- /analytics/status : consumerRunning=true.
- catalog-analytics-v1 : current-offset 5, log-end 5, lag 0.

Ce zéro métier est correct : les cinq anciens messages ne respectent pas le contrat
V1. La réception de V1 a été validée dans le test isolé, sans enrichir artificiellement
le topic historique. Les fixtures Kafka de test ne dépendent pas des classes Java
Catalog. Le Producer Catalog reste couvert par ses propres 57 tests historiques
de phase 2, qui ne sont pas relancés/modifiés pendant cette phase.

## Limites de validation

Pas de frontend, Auth, TLS Kafka, partitionnement multi-broker, charge, panne disque
physique ou intégration bout en bout via le POST Catalog réel. Les tests utilisent
KafkaProducer indépendant et le contrat filaire ; aucun contrat REST Catalog changé.
Les 110 empreintes des fichiers Catalog/React/compose protégés sont contrôlées
avant/après, en excluant les dépendances et builds générés. Aucun commit ou push.

## Conservation finale et ressource de test observée

Le contrôle final SHA-256 des 110 fichiers protégés ne signale aucune modification
ni suppression. Les changements Catalog visibles dans Git préexistaient à cette
phase et sont conservés. Le seul nouveau dossier du dépôt est analytics-service/.

Topic créé par le test réel : analytics-it-1cae3b72-4361-4403-a13f-ca2bd9ac6d8f.
Il est conservé, avec rétention des messages d'une heure. catalog-events est resté
aux offsets début 0 / fin 5. catalog-replay-01 est toujours à l'offset 5 et n'a fait
l'objet d'aucune remise à zéro ; aucun de ses offsets n'a été modifié par les tests.
La base Analytics active a été vérifiée en mode lecture seule : integrity_check=ok,
cinq LEGACY_DEMO, zéro business_events et zéro price_history.
