# Analytics Service — version 2.0.0

Java 17, Spring Boot 4.1.2, Spring Kafka, JDBC et **MySQL 8.4.13 uniquement dans le runtime**. Port 8087. Version finale préparée et validée pendant ANA01/ANA02 ; publication ANA03 dans les dépôts existants. Voir [le bilan de validation et les limites](docs/RELEASE_2_0_0.md).

Les preuves et commandes de la version SQLite 1.0 sont archivées dans [HISTORIQUE_README.md](docs/HISTORIQUE_README.md). Elles ne décrivent pas le démarrage actuel. Les garanties et API ANA01 sont conservées dans [ANA01.md](docs/ANA01.md), complétées par [ANA02.md](docs/ANA02.md).

## Construction et démarrage

Utiliser Java 17 et Maven (ou `mvnw.cmd` sous Windows). `mvn clean package` nécessite les prérequis de tests décrits ci-dessous. Après validation, `docker build -t hamroudi/analytics-service:2.0.0 .` utilise le JAR préconstruit `target/analytics-service-2.0.0.jar`. Ajouter `--build-arg VCS_REF=$(git rev-parse HEAD)` (PowerShell) pour enregistrer le commit source dans les labels OCI. Le JAR validé peut être réutilisé si son empreinte et les sources runtime sont inchangées.

Créer des fichiers privés pour les mots de passe root, migrateur, runtime et truststore. Créer un certificat serveur MySQL dont les SAN correspondent au DNS `analytics-mysql`, une CA et un truststore PKCS12. Ne jamais versionner ces valeurs. Le dossier de configuration runtime contient `ANALYTICS_MYSQL_PASSWORD`, `ANALYTICS_MYSQL_TRUSTSTORE_PASSWORD`, `ANALYTICS_JWT_SECRET_BASE64` (clé HS256 Base64 d'au moins 32 octets décodés).

Adapter les chemins privés de `.env.example` aux variables réellement utilisées par `compose.yaml`. Lancer `docker compose up -d analytics-mysql`, puis `docker compose run --rm analytics-migrate`, puis, après import historique contrôlé éventuel, `docker compose up -d analytics`. Le broker et les topics doivent exister et annoncer des adresses joignables depuis Analytics. Ne pas utiliser `down -v`.

Le runtime ne possède que SELECT/INSERT/UPDATE/DELETE ; le migrateur possède les droits DDL sur la seule base Analytics. L'application vérifie les migrations V1–V3 mais ne les applique pas implicitement. TLS MySQL utilise `VERIFY_IDENTITY`. Le port MySQL ne doit pas être publié publiquement.

## API et sécurité

Les API de consultation historiques et ANA01 sont conservées : [API](docs/API.md), [contrats et rapports ANA01](docs/ANA01.md). Les rapports nécessitent un JWT HS256 valide avec rôle ADMIN, sujet et expiration ; absence/invalidité 401, rôle non autorisé 403. `/analytics/health` et `/analytics/status` restent publics. Les rapports bruts invalides restent interdits par défaut. Aucun endpoint d'écriture métier n'est exposé.

Flux métier → Kafka → Analytics → MySQL ; consultation client → Gateway → Analytics → MySQL. Aucun accès aux bases partenaires. Les rapports sont des observations, pas une vérité financière ni une certification d'exhaustivité. Order reste bloqué sans producteur Kafka et Inventory sans contrat. Payment est consommé conformément au contrat identifié ; sa chaîne collective n'est pas certifiée.

## Tests

Pour la suite complète : `ANA01_TESTS_ISOLATED=true`, `ANA01_MYSQL_BASE_URL`, `ANA01_MYSQL_USER`, `ANA01_MYSQL_PASSWORD`, `ANA01_MYSQL_RUNTIME_USER`, `ANA01_MYSQL_RUNTIME_PASSWORD` doivent désigner exclusivement une instance de test. Le compte de test peut créer des bases préfixées `ana01_`, le runtime uniquement manipuler leurs données. Les fixtures de triggers sur MySQL avec binary logging nécessitent `log_bin_trust_function_creators=1` sur cette instance de test uniquement.

Activer Kafka réel avec `mvn -Danalytics.kafka.integration.bootstrap=localhost:<port-test> test`. Les tests créent leurs propres topics et groupes. `ANALYTICS_LEGACY_TEST_COPY` désigne une copie autorisée de la source SQLite, jamais une base active. Les scénarios de conversion historique conservent un pilote SQLite **test scope uniquement**, absent du JAR final. Sans ces prérequis certains tests sont ignorés : ne pas les présenter comme réussis.

Le commit SQL précède l'acquittement Kafka. Les relectures sont dédupliquées ; aucune transaction distribuée/exactly-once ni HA n'est revendiquée. Une panne persistante peut arrêter le listener : rétablir l'infrastructure, diagnostiquer, puis redémarrer sans réinitialiser le groupe.

## Architecture en couches et fonctionnalités

Contrôleurs REST → services de consultation → repositories JDBC → MySQL. L'ingestion suit Kafka → validation d'enveloppe/domaine → service transactionnel commun → journal, déduplication et projections. Les deux flux sont indépendants du Gateway pour la consommation.

Le journal conserve l'historique des événements acceptés. Les projections Catalog/Auth/Orders/Shipping/Payment alimentent les rapports multidomaines, filtres temporels à la nanoseconde, pagination et corrélations observationnelles. Les UUID et coordonnées Kafka assurent l'idempotence ; aucune garantie exactly-once distribuée n'est annoncée.

| Domaine | Validation de la version 2.0.0 |
|---|---|
| Catalog | Producteur réel 2.1.0, CRUD isolé et Kafka/MySQL |
| Auth | Producteur réel UserCreated et JWT ADMIN/CUSTOMER |
| Shipping | Contrat réel adapté et testé sur Kafka ; parcours collectif non certifié |
| Payment | Contrat testé sur Kafka ; Payment→Order limité par Authorization |
| Order | Projections historiques conservées ; producteur Kafka collectif absent |
| Inventory | BLOCKED : contrat événementiel indisponible |

Les **228 tests** de la suite consolidée ANA02 ont réussi, sans échec ni test ignoré. Compose et Kubernetes ont été réellement validés en isolation. Ces preuves historiques ne constituent pas une nouvelle recette collective ANA03. Le rejeu multi-topics d'un même domaine en une seule passe reste non pris en charge ; aucun offset historique n'est modifié.

Liens du professeur inchangés : [GitHub](https://github.com/ayoub-hamroudi/MSOA-E-Commerce-Analytics), [Docker Hub](https://hub.docker.com/r/hamroudi/analytics-service). Image finale `hamroudi/analytics-service:2.0.0`, alias `latest` ; 1.0.0 conservée. Aucun historique privé n'est inclus dans le dépôt ou l'image.
