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
