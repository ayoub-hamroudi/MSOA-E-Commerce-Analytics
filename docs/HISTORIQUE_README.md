# Analytics Service — LAB 4, phase 3

Service indépendant de Catalog : consommation Kafka, historique durable, déduplication,
historique des prix et indicateurs de changements Catalog. Aucun accès à la base
Catalog, aucun lien de dépendance Java vers Catalog, aucun frontend.

## Technologies et architecture

Java 17, Spring Boot 4.1.2, Spring Kafka 4.1.2 et client Kafka 4.2.2 gérés par le BOM,
Spring JDBC, SQLite JDBC 3.54.1.0, Jackson 3. Broker existant : Kafka Docker 4.4.0.

```text
catalog-events → StringDeserializer → validation du contrat V1
 → transaction SQLite Analytics [réception + événement unique + prix]
 → retour du listener → commit de l'offset Kafka
 → API GET de consultation sur 127.0.0.1:8087
```

Le modèle événementiel local est une copie indépendante du contrat filaire,
pas une importation des classes de Catalog. Les informations du Producer restent
documentées dans ../catalog-service/docs/EVENTS.md, non modifié par cette phase.

## Démarrer

Pré requis : JDK 17 ou ultérieur et broker existant disponible sur localhost:9092.
Java 17 est utilisé par Maven sur le poste de validation. Kafka doit déjà posséder
catalog-events ; aucune création automatique du topic ou réparation du volume ici.

```powershell
# Depuis la racine MSOA-E-Commerce-Catalog-GitHub :
docker compose -f kafka/compose.yaml up -d
Set-Location analytics-service
.\mvnw.cmd spring-boot:run
```

Ou, après compilation :

```powershell
.\mvnw.cmd package
java -jar target/analytics-service-0.0.1-SNAPSHOT.jar
```

Sous Linux/macOS : sh ./mvnw package ; ne pas supposer que le mode exécutable est
positionné sur le wrapper copié. Aucun Maven global n'est requis ; le wrapper
utilise Maven 3.10.0, comme Catalog. Ne pas réinstaller les dépendances existantes.

Lancer depuis analytics-service : le chemin SQLite est relatif. Le dossier data/
est fourni, schema.sql crée uniquement les tables/vues Analytics IF NOT EXISTS.
Il n'efface rien et ne fait pas office de gestionnaire de migrations. Aucun secret
JWT n'est requis par Analytics ; la sécurité de Catalog n'est pas modifiée.

## Configuration

| Variable | Défaut | Rôle |
|---|---|---|
| ANALYTICS_PORT | 8087 | Port HTTP, vérifié libre avant premier lancement |
| ANALYTICS_DATABASE_URL | jdbc:sqlite:./data/analytics.db | Base propre à cette projection |
| ANALYTICS_GROUP_ID | catalog-analytics-v1 | Groupe de consommation principal |
| ANALYTICS_TOPIC | catalog-events | Topic existant |
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 | Adresse côté hôte |
| ANALYTICS_CONSUMER_ENABLED | true | Démarrage du listener |

Ne jamais pointer ANALYTICS_DATABASE_URL ou SPRING_DATASOURCE_URL vers une base
Catalog, frontend ou coéquipier. Un groupe différent et une base différente sont
nécessaires pour un replay isolé : voir [REPLAY](docs/REPLAY.md).

REST lié à 127.0.0.1, lecture locale sans authentification ni CORS ajouté. Cela ne
constitue pas une API prête à exposer publiquement. Aucun listener Kafka interne
Docker n'est ajouté ; localhost:9092 suppose un client sur l'hôte Windows.

## Traitement et garanties

- StringDeserializer conserve le JSON brut, y compris les données non conformes.
- Validation : version 1 entière, UUID, type reconnu, Instant ISO, source
  catalog-service, aggregateType Product, clé=aggregateId, snapshots cohérents.
- Les snapshots exigent les six champs, prix numérique >=0 et noms non blancs.
  Les décimales JSON sont lues en BigDecimal ; les champs supplémentaires sont
  tolérés pour les évolutions additives, les clés JSON dupliquées sont refusées.
- ProductCreated : before=null ; ProductUpdated : deux snapshots ; ProductDeleted :
  after=null. Les IDs des snapshots doivent correspondre à aggregateId.
- Les cinq anciens IDs evt-001 à evt-005, avec type/productId sans schemaVersion,
  sont enregistrés en LEGACY_DEMO ; ils ne sont pas convertis en événements métier.
- Un message invalide est enregistré en REJECTED avec sa cause ; un même eventId
  et contenu normalisé devient DUPLICATE. Un même UUID avec contenu contradictoire
  devient REJECTED/EVENT_ID_CONFLICT, sans écraser l'événement initial.
- Une réception déjà traitée au même topic/partition/offset ne produit aucun
  nouvel enregistrement, même si le message est relu avec un autre groupe.
- Une transaction unique enregistre réception, événement et prix. Les indicateurs
  sont des vues SQL sur les événements uniques : aucun compteur mémoire à restaurer.
- Le listener retourne uniquement après commit SQLite, puis Kafka valide l'offset.
  enable.auto.commit=false, ack-mode RECORD et commit synchrone.
- Une erreur de stockage arrête le conteneur consommateur, sans skip ni boucle de
  retry infinie. L'API reste disponible ; /analytics/status signale le listener arrêté.
  Corriger la cause puis redémarrer la même base avec le même groupe pour reprendre.
- Aucun payload brut n'est journalisé ; il est conservé dans la base et consultable
  via l'API des invalides. Les logs incluent topic/partition/offset/statut ou panne.

Voir [DATABASE](docs/DATABASE.md) et [API](docs/API.md).

## Limites assumées

Pas d'atomicité distribuée SQLite/Kafka : un arrêt après commit SQLite mais avant
commit de l'offset entraîne une relecture. Les contraintes de déduplication empêchent
de réappliquer les effets ; cela ne garantit pas une livraison exactly once.
Les messages jamais publiés par le Producer sans Outbox ne peuvent pas être récupérés.

Les indicateurs concernent uniquement les événements observés et acceptés. Ils ne
représentent ni la taille actuelle du catalogue, ni les stocks, ventes ou revenus.
Les produits antérieurs à Kafka n'ont pas tous un événement initial.

Une partition ordonne la réception, pas nécessairement les commits métier concurrents.
Le prix est sans devise ; aucune conversion monétaire. Les prix historiques sont
stockés en TEXT décimal pour ne pas ajouter d'arrondi SQLite REAL.
Une suppression produit conserve ses événements et inscrit un prix final null.

La rétention Kafka est de sept jours dans le compose existant, sauf surcharge topic.
Un nouveau groupe ne relit que les messages encore retenus. La base Analytics a sa
propre durée de conservation, sans purge automatique dans cette phase. Pas de HA,
de supervision externe, de migration versionnée ou de correction REST des quarantaines.
Ne pas réutiliser un groupe avancé avec une base vide : auto-offset-reset=earliest
ne réinitialise pas des offsets existants. Ne pas supprimer/recréer un topic sous
le même nom : les coordonnées déjà enregistrées pourraient alors être réutilisées.

## Tests et état vérifié le 25 novembre 2026

```powershell
.\mvnw.cmd --no-transfer-progress test -Danalytics.kafka.integration.bootstrap=localhost:9092
```

Résultat : **32 tests, zéro échec, zéro erreur, zéro ignoré**. Compilation et
packaging réussis. Les tests n'accèdent qu'à des bases temporaires et à un topic
unique analytics-it-UUID ; aucun message ajouté dans catalog-events. Sans la
propriété opt-in, le test Kafka réel est ignoré : ne pas revendiquer cette validation.
Voir [TESTING](docs/TESTING.md) pour les preuves et les ressources créées.

Vérification réelle sur 8087 : cinq réceptions LEGACY_DEMO, zéro événement accepté,
zéro erreur REJECTED ; groupe principal offset 5, log-end 5, lag 0. C'est le résultat
attendu puisque le topic historique ne contient actuellement que les cinq anciens
messages. Le service attend les futurs messages V1 émis par Catalog.

```powershell
Invoke-RestMethod http://127.0.0.1:8087/analytics/stats
Invoke-RestMethod http://127.0.0.1:8087/analytics/invalid-events
Invoke-RestMethod http://127.0.0.1:8087/analytics/status
```

Un processus de validation peut rester actif sur 8087 ; ne pas lancer une seconde
instance sur le même port. Son PID local est consigné dans target/runtime.pid.
Arrêter uniquement ce processus si nécessaire ; ne pas arrêter les services voisins.

## Dossiers

```text
src/main/java/com/msoa/analytics/
  AnalyticsApplication.java
  config/KafkaConsumerConfig.java
  consumer/CatalogEventConsumer.java
  controller/AnalyticsController.java
  event/{CatalogEvent,CatalogEventParser,EventValidationException}.java
  repository/AnalyticsRepository.java
  service/EventProcessingService.java
src/main/resources/{application.properties,schema.sql}
src/test/java/com/msoa/analytics/   # quatre suites et deux helpers
data/                            # base locale ignorée, .gitkeep suivi
docs/{API,DATABASE,REPLAY,TESTING}.md
```

Aucun changement Catalog, React, JWT, compose, topic historique, conteneur ou volume
préexistant. Aucune implémentation gRPC/RabbitMQ et aucun commit/push dans cette phase.


## Socle global B1/B2 — 9 décembre 2026

Cette copie collective conserve les contrats Catalog et les six endpoints ci-dessus.
Voir [GLOBAL_PIPELINE](docs/GLOBAL_PIPELINE.md) pour le pipeline commun, la migration
additive, les garde-fous, les tests et les variables nouvelles. Les résultats
historiques du LAB4 sont conservés ; nouvelle validation B1 :32 tests réussis,
validation finale B2 :72 tests (32 historiques+40 nouveaux), zéro échec/erreur/ignoré.
Seul Catalog est actif ; aucun Producer Auth/Orders/Shipping n'est intégré.
Une base historique non versionnée nécessite un opt-in de migration, d'abord sur
copie isolée ; aucune base active individuelle n'est importée dans ce dépôt.

## Domaine Authentication B3 — 9 décembre 2026

Les paragraphes B1/B2 ci-dessus restent la trace historique. B3 ajoute les trois
contrats Auth et leur projection à l’unique Analytics, avec domaine et rapport
Auth désactivés par défaut. Voir [AUTH_EVENTS](docs/AUTH_EVENTS.md) pour les modes,
la migration additiveV2 et la confidentialité. Validation finale :109 tests
réussis, dont72 existants et37 nouveaux, zéro échec/erreur/ignoré. Kafka réel
isolé avec Producer Java synthétique ; Producer Django NON INTÉGRÉ et parcours
Django→Kafka→Analytics NON VÉRIFIÉ faute d’accord du responsable Auth.

## Domaine Orders B4 — 9 décembre 2026

Les paragraphes des lots précédents restent la trace historique. B4 ajoute Orders
à l’unique Analytics, désactivé par défaut comme Auth. Voir [ORDERS_EVENTS](docs/ORDERS_EVENTS.md)
pour les trois contrats, la projectionV3 et les rapports locaux sur opt-in.
La migration runtime migrateToLatest cible désormaisV3 ; les tests AuthV2 gardent
une cible explicite2 via migrateToVersion. V1/V2 SQL et JSON Auth sont inchangés.
Validation confirmée :155 tests réussis (109 existants+46 B4), aucun ignoré.
Producer Java synthétique sur Kafka réel privé ; Orders Flask réel NON VÉRIFIÉ
faute d’accord explicite. Aucun workflow Inventory/Payments collectif revendiqué.

## Domaine Shipping B5 — 9 décembre 2026

Les paragraphes des lots précédents restent la trace historique. B5 ajoute
Shipping à l’unique Analytics, désactivé par défaut. Voir [SHIPPING_EVENTS](docs/SHIPPING_EVENTS.md)
pour les deux contrats, la projectionV4 et les rapports locaux sur opt-in.
La migration runtime migrateToLatest cible désormaisV4 ; les tests de migration
Orders conservent une cible expliciteV3. SQLV1/V2/V3 et JSON Catalog/Auth/Orders
conservés. Compilation et208 tests réussis (155 existants+53 B5), aucun ignoré.
Kafka réel privé avec Producer Java synthétique ; Producer Django Shipping NON
INTÉGRÉ faute d’accord du responsable. Payments→RabbitMQ→Shipping→Kafka→Analytics
NON VÉRIFIÉ. Rabbit et gRPC ne sont ni modifiés ni remplacés. Aucun travail B6.


## État avant ANA02 (archive, non opérationnel)

# Analytics Service — livraison 1.0.0

**État de publication :** code GitHub publié ; publication du tag Docker Hub final en attente du rétablissement de l’accès HTTPS au registre. Ne pas considérer le tag indiqué ci-dessous comme disponible avant vérification du digest distant.
Microservice indépendant d'Ayoub HAMROUDI — MSOA. Java17, Spring Boot4.1.2, Spring Kafka, Spring JDBC et **SQLite3.54.1.0**. Port8087. Aucune migration PostgreSQL ni accès direct aux bases des autres services.

Consomme des événements, conserve un journal durable, déduplique les réceptions et projette des statistiques Catalog, Auth, Orders et Shipping. Les migrationsSQL V1àV4 sont incluses et vérifiées au démarrage. Les rapports décrivent les événements **observés**, pas un étatcomplet des stocks, ventes ou revenus. Les preuves historiques sont conservées sousdocs ; les résultats de cette remise sont distingués dans `docs/RELEASE_VALIDATION.json`.

## Build et image

Sélectionner JDK17 : `mvn -U clean package` (Maven3.9.16 utilisé pour cette remise), ou le wrapper. Le Dockerfile multi-stage utilise un builderMaven/Java17 épinglé et un JRE17 épinglé, exécute sousUID10001 et ne copie aucune base historique. `docker build -t analytics-service:local .`. L'image de livraison prévue est `hamroudi/analytics-service:1.0.0`.

Le buildhorsligne précédent a échoué sur le cache du pluginMaven. La résolution en ligne `mvn -U clean package` a réussi sans effacer `.m2`, changer les versions de l'application ou modifier les sources historiques.

## Démarrage

Créer un `.env` privé à partir de `.env.example` et adapter Kafka, qui reste externe. Le topic doit exister. L'adressebootstrap et toutes les adresses annoncées par le broker doivent être accessibles **depuis le conteneur**. `localhost` dans le conteneur ne désigne pas l'hôte. SurDockerDesktop, utiliser par exemple `host.docker.internal:<port-externe>` si les listenersannoncés sont compatibles, ou un réseauDocker partagé avec le nomDNSannoncé du broker.

`docker compose up -d` utilise un volume nommé sur `/app/data`, des ports limités àlocalhost et512MiB. Le broker n'est pas créé ni reconfiguré. Ne pas utiliser `docker compose down -v` pour conserver l'historique. SiKafka annonce une autre adresse nonjoignable, la connexioninitiale seule ne suffit pas.

Alternative : `docker run -d --name analytics-service --env-file .env -p 127.0.0.1:8087:8087 -v analytics-data:/app/data hamroudi/analytics-service:1.0.0`.

Le volume neuf hérite du répertoireUID10001 ; pour un bindmount, préparer les droits de cetUID avant démarrage. SQLite est privéàAnalytics ; ne jamais monter une baseCatalog ou un volumehistorique pour une recette.

## API réellement implémentée

GET `/analytics/status`, `/analytics/stats`, `/analytics/event-types`, `/analytics/events`, `/analytics/invalid-events`, `/analytics/products/{id}/prices`. Collections : limit1..200/offset>=0. Les critèresinvalides donnent400. Aucun endpointREST d'écriture ni de reset n'est ajouté.

`/analytics/status` indique le cycle de vie du listener ; HTTP200 ou `consumerRunning=true` n'est pas une garantie de brokerjoignable, de lag nul ni d'absence de message rejeté. Le healthcheck de l'image vérifie la disponibilité HTTP seulement. Vérifier aussi les statistiques, logs et offsets.

## Domaines supplémentaires et sécurité

Catalog seul est actif par défaut. Les domainesAuth/Orders/Shipping sont opt-in ; leurs modes et gardes existants sont conservés. Les routes optionnelles sont GET `/analytics/auth/stats`, `/analytics/orders/stats`, `/analytics/orders/events`, `/analytics/orders/{uuid}/history`, et les équivalentsShipping. Les rapports optionnels nécessitent leur flag `*_REPORTS_ENABLED=true` et une écoute **loopback** ; le programme refuse leur expositionnoncoordonnée en0.0.0.0. Ne pas contourner ces gardes.

Pour une recetteDocker des quatre domaines, utiliser `SERVER_ADDRESS=127.0.0.1` et sonder avec `docker exec ... curl http://127.0.0.1:8087/...` dans le conteneur. Les portsDocker ne rendent pas un service lié au loopbackinterne joignable depuisl'hôte. Les modes `test` imposent les préfixesde topics/groupes isolés documentés dans les classesRuntimeSettings. Le mode `production` exige les confirmationsopérateur du producteur et du topic ; ces flags ne découvrent pas automatiquement les producteurs.

L'APIAnalytics n'a pas d'authentificationcoordonnée. Elle reste réservée au développementlocal ; les payloads métier stockés peuvent être sensibles. Ne pas exposer ce service surInternet. Les contratsAuth/Orders/Shipping ont des politiques de stockage/rédaction propres, voirdocs.

## Tests et garanties

`mvn -Danalytics.kafka.integration.bootstrap=localhost:19100 test` active les testsKafka réels sur des topics/groupes uniques et des bases temporaires ; adapter le bootstrap selon votre machine. Le test de copiehistorique n'est activé que par `ANALYTICS_LEGACY_TEST_COPY`, après sauvegardecohérente autorisée. Sans ces prérequis, ne pas présenter les testsignorés comme réussis.

Une transactionSQLite committe avant l'offsetKafka ; une panne entre ces deux étapes peut entraîner une relecture, gérée par déduplication. Pas de transactiondistribuée/exactly-once revendiquée, pas de HA, et aucun événementjamaispublié ne peut être reconstruit parAnalytics. Une basevide avec un groupe déjàavancé ne doit pas être interprétée comme un replaycomplet. Utiliser ensemble un **nouveau groupe et une nouvelle base** pour un replayisolé.

Les essaisinterdomaines utilisent des producteurs de tests synthétiques, pas une certification des vrais services partenaires. L'historique du README précédent est conservé séparément ; ses anciens chiffres et commandes ne constituent pas les résultats de cette remise.
# ANA01 — candidat en préparation

Voir [les changements, API sécurisées, MySQL et procédures de rejeu ANA01](docs/ANA01.md).
Cette branche n’est pas une publication2.0.0 et ne migre aucune base historique.
Les sections antérieures ci-dessous sont conservées comme preuves de la version1.0.
