> Archive de phase ANA01 : les mentions SQLite conservé, image locale et déploiement non exécuté décrivent cette phase uniquement. Elles sont remplacées opérationnellement par [ANA02](ANA02.md) et [la version 2.0.0](RELEASE_2_0_0.md).

# ANA01 — Candidat Analytics transversal (non publié)

Cette branche prépare MySQL sans basculer les bases historiques. La version publique reste 1.0.0. Le profil `mysql` fournit les nouvelles fonctionnalités ; l’ancien runtime SQLite est conservé temporairement pour non-régression jusqu’à ANA02. Les migrations SQLite V1–V4 sont inchangées. Ne pas utiliser cette branche pour ouvrir les anciens rapports sans authentification sur le réseau.

## Contrats et activation

- Catalog : contrat2.1.0/v1 conservé, mêmes six champs et empreinte catalog-v1.
- Auth : UserCreated `{before:null,after:{id,role,createdAt}}` ; rôles textuels ADMIN/CUSTOMER, UUID et Instant validés. UserRegistered/LoginSucceeded/LoginFailed historiques conservés. Le producteur actuel ne publie pas les deux événements de login. Empreinte nouvelle auth-producer-v1, ancienne auth-v1 inchangée.
- Shipping : ShipmentCreated/ShipmentUpdated, before/after réels, sans changeOrigin. Le champ n’est pas ajouté au JSON canonique ; sa valeur SQL est NULL et les statistiques l’étiquettent NOT_OBSERVED. Contrats historiques et leur empreinte shipping-v1 conservés ; nouvelle forme shipping-producer-v1. Pas de délai physique ou SLA inventé.
- Payment : source **payments-service**, topic **payments-events**, aggregateType Payment, clé et aggregateId=orderId. PaymentCompleted/SUCCESS et PaymentRefunded/REFUNDED ; data contient seulement after `{orderId,amount,status}`. Pas de currency, paymentId ou before ajoutés. Montant exact sous forme de texte, pas de total financier agrégé. Les événements d’échec n’existent pas : failedPayments=null.
- Order : projections/fixtures conservées, producteur réel absent, désactivé par défaut. Inventory : aucun consumer fictif ; couverture BLOCKED.

`ANALYTICS_ENABLED_DOMAINS` reste `catalog` par défaut. Auth/Shipping/Orders gardent leurs variables historiques. Payment : `ANALYTICS_PAYMENTS_TOPIC`, `ANALYTICS_PAYMENTS_GROUP_ID`, `ANALYTICS_PAYMENTS_MODE=disabled|test|production`, `ANALYTICS_PAYMENTS_PRODUCER_READY`, `ANALYTICS_PAYMENTS_TOPIC_CONFIRMED`, `ANALYTICS_PAYMENTS_REPORTS_ENABLED`. Le mode test exige des noms analytics-payments-it-*. Le mode production exige confirmation explicite ; les flags ne prouvent pas une recette E2E.

## MySQL de la nouvelle application

Profil `mysql`, Java17/Boot4.1.2, Connector/J géré par le BOM. Paramètres : ANALYTICS_MYSQL_URL/USER/PASSWORD, ANALYTICS_JWT_SECRET_BASE64 ; pool borné4 par défaut. La configuration réseau préparée exige VERIFY_IDENTITY, CA et truststore PKCS12 ; ANALYTICS_MYSQL_TRUSTSTORE_URL/PASSWORD. Les tests loopback isolés désactivent TLS uniquement sur leur propre endpoint, pas sur une infrastructure collective.

Le compte runtime ne reçoit que SELECT/INSERT/UPDATE/DELETE. `ANALYTICS_MYSQL_MIGRATE=false` par défaut : démarrage par vérification des versions, checksums, tables/FKs et métadonnées temporelles. Migration dédiée avec identité DDL distincte via :

```text
java -Dloader.main=com.msoa.analytics.persistence.MySqlMigrationMain -cp target/analytics-service-0.0.1-SNAPSHOT.jar org.springframework.boot.loader.launch.PropertiesLauncher
```

Le migrateur lit ANALYTICS_MYSQL_URL/USER et PASSWORD_FILE ou PASSWORD. Truststore optionnel : ANALYTICS_MYSQL_TRUSTSTORE_URL et TRUSTSTORE_PASSWORD_FILE/PASSWORD. Les secrets sont injectés hors ligne de commande. Jamais utiliser un compte root dans l’application.

Schéma neuf : V1 MySQL conserve les neuf tables historiques, ajoute payment_observations et **une garde technique d’ingestion**, pas un second historique. V2 ajoute secondes epoch/nanosecondes exactes et index de temps. Prix/montants/canons et Instant complets restent sans arrondi. Les CHECK/FKs/unicités sont appliqués. L’ingestion prend une ligne InnoDB FOR UPDATE en premier : politique initiale de sérialisation bornée des écritures entre listeners/instances. Ce n’est pas une garantie de débit multi-réplicas.

Le DDL MySQL n’est pas atomique pour un script entier. Schéma non versionné non vide, version future ou checksum inattendu : arrêt, pas de suppression/réparation automatique. Ne pas modifier des scripts livrés après leur publication. L’import d’une archive et le backfill temporel appartiennent à ANA02 et doivent précéder la reprise.

## API du profil MySQL

JWT utilisateur HS256 avec exp et sub requis ; seule une valeur textuelle ADMIN (casse indifférente) accorde ROLE_ADMIN. Clé standard Base64 des octets de signature Auth, au moins32octets. Aucun rôle par défaut, scope fictif, opaque OAuth2 ou bypass Gateway. Aucun JWT réel dans les tests/documents. La politique définitive et sa distribution de secrets doivent être approuvées avant exposition collective.

Tous les rapports GET /analytics/** requièrent ADMIN, même par accès direct. Exceptions non sensibles : /analytics/status et /analytics/health. `/analytics/invalid-events` est fermé même à ADMIN par défaut ; l’ouverture nécessite une revue et un réglage explicite. Toute mutation HTTP est refusée. Les anciennes routes et leurs structures de succès sont conservées ; la protection réseau du profil MySQL est un changement volontaire.

| GET | Réponse / paramètres |
|---|---|
| /analytics/overview | domains par service : state, configured, consumerRunning, producerE2eConfirmedByOperator, observedAcceptedEvents nullable, dataAvailability, lastReceivedAt, reason. Inventory/Order BLOCKED, 0 technique non présenté comme population métier |
| /analytics/platform/events | items `{eventId,source,eventType,aggregateId,occurredAt,event,receiptId}`, limit, nextBeforeReceiptId, orderingBasis |
| /analytics/platform/timeline | items `{source,eventType,utcDate,uniqueEventsObserved}`, from, toExclusive, scope ; dates requises, intervalle≤366jours |
| /analytics/platform/metrics | compteurs persistants par source/statut de reçu ; lagAvailable=false, pas de métrique de lag inventée |
| /analytics/correlations/orders/{id} | observations Orders/Shipping/Payments les plus récentes ou null ; aucun total financier/commande déclenchée |
| /analytics/payments/stats | uniqueEventsObserved, ordersWithPaymentObserved, eventsByDeclaredStatus, ordersByLastObservedStatus ; failedPayments/currency=null, financialSettlementVerified=false |
| /analytics/payments/events | items des colonnes d’observation, limit, nextBeforeReceiptId, amountMeaning ; limit1..100, curseur positif, status SUCCESS/REFUNDED facultatif |
| /analytics/payments/orders/{id}/history | même pagination, orderId non vide≤128 ; même filtre status |
| /analytics/health | ready, databaseAvailable, consumptionEnabled, listeners, scope ; 200 ou503 |

Filtres plateforme : domain=catalog|auth|orders|shipping|payments, eventType, aggregateId, from/to Instant, limit1..200 (50défaut), beforeReceiptId positif. Intervalle `[from,to)` à précision nanoseconde ; ordre de réception DESC, pas causalité métier. `status` nécessite orders/shipping/payments et une valeur réellement connue du domaine ; `category` nécessite catalog, compare la catégorie du snapshot after ou before d’une suppression. Pas de SQL de tri fourni par le client. Les erreurs d’entrée restent400, absence/désactivation404, JWT absent/invalide401, permission insuffisante403. Une disponibilité absente n’est pas un zéro métier.

Les API historiques Catalog, Auth, Orders et Shipping sont décrites dans API.md. Les sept rapports optionnels gardent leurs flags. Le profil legacy reste uniquement loopback ; le profil MySQL peut utiliser un bind réseau parce que la chaîne de sécurité ADMIN est obligatoire.

## Historique, rétention et deux replays

`domain_events` est conservé, append-only : aucune purge de journal ou de déduplication implémentée. Aucun événement historique disparu n’est restauré. Rétention Kafka des ressources existantes inchangée ; préparer l’accord sur une fenêtre compatible avec les démonstrations et des sauvegardes SQL testées. Les producteurs best effort peuvent perdre des événements avant Analytics.

1. **Kafka** : un nouveau groupe et une base MySQL neuve, seulement pour les messages encore disponibles. La recette ANA01 utilise un topic Payment privé, aucun reset d’un groupe historique. Après commit SQL, ack RECORD ; erreur SQL non transitoire arrête le listener sans sauter le message ; les erreurs transitoires sont réessayées au maximum3fois (50 puis100ms), via le proxy transactionnel. Reprise après correction et redémarrage.
2. **Journal local** : JournalRebuilder lit le canon accepté jusqu’à une borne de reçu explicite, vérifie SHA/fingerprint_version et reconstruit une **base MySQL physiquement distincte** ; refuse le même serveur+database même avec un autre hostname. Pas de reset ni de republication Kafka. Nouveau target vide ou reprise explicite d’un target de reconstruction, pas une revalidation forcée des rejets de production.

CLI offline :

```text
java -Dloader.main=com.msoa.analytics.replay.JournalReplayMain -cp target/analytics-service-0.0.1-SNAPSHOT.jar org.springframework.boot.loader.launch.PropertiesLauncher
```

Fournir hors Git les paramètres MySQL destination habituels, topics/domaines correspondant au journal et ANALYTICS_REPLAY_SOURCE_URL/USER/PASSWORD, ANALYTICS_REPLAY_THROUGH_RECEIPT. Source recommandée : copie sauvegardée et compte SELECT seul. Source TLS privée : ANALYTICS_REPLAY_SOURCE_TRUSTSTORE_URL/PASSWORD. `ANALYTICS_REPLAY_RESUME=true` seulement pour reprendre un target de reconstruction connu. La CLI force web NONE, listeners arrêtés et migrations runtime désactivées ; elle ferme son seul contexte à la fin. Conserver son digest d’identité et sa frontière dans un manifeste de run.

La reprojection ne migre pas tous les reçus/rejets d’origine : **ce n’est pas l’import direct de données**. Le traitement est atomique par événement, pas pour le run entier ; un arrêt reprend le même target dédié. Le journal est actuellement chargé en mémoire par cet outil administratif : pour de grosses archives, prévoir un parcours par lots avant exploitation. Aucun tel volume n’a été validé.

## Déploiement préparé, pas exécuté

Dockerfile.mysql, deploy/compose.ana01.yaml et deploy/kubernetes sont des candidats locaux **non publiés**, image analytics-service:ana01-local/pull never. Aucun Gateway ou service partenaire modifié, aucun namespace déployé. CA/certificats et noms de Secrets obligatoires, pas de valeurs fournies. Le serveur doit avoir un certificat SAN analytics-mysql, le truststore sa CA, et les mots de passe de fichiers doivent correspondre exactement (sans newline ajoutée).

Compose : fournir ANALYTICS_SECRETS_DIR (root-password, migrator-password, runtime-password, trust-password), ANALYTICS_RUNTIME_CONFIG_DIR (fichiers ANALYTICS_MYSQL_PASSWORD, ANALYTICS_JWT_SECRET_BASE64, ANALYTICS_MYSQL_TRUSTSTORE_PASSWORD), ANALYTICS_MYSQL_TLS_DIR, ANALYTICS_MYSQL_TRUST_DIR, ANALYTICS_EVENTS_NETWORK, KAFKA_BOOTSTRAP_SERVERS. Volume MySQL neuf analytics_mysql_v2, réseau DB privé, port Analytics loopback, pas de port MySQL hôte. Le script d’initialisation officiel provisionne le runtime CRUD ; la migration utilise analytics_migrator, pas root. Le ping serveur n’atteste pas les permissions : la readiness Analytics fait SELECT1 authentifié.

Kubernetes : namespace proposé dsbd-analytics-ana02, MySQL privé/PVC2Gi, Job de migration, Deployment Analytics1réplica, pas de HPA, ConfigMap/Secrets, alias Kafka local vers default pour les métadonnées annoncées. Secrets à provisionner : analytics-mysql-bootstrap (root-password,migrator-password), analytics-runtime-config (trois fichiers de configtree ci-dessus), analytics-mysql-server-tls, analytics-mysql-trust (truststore.p12,trust-password). Exécuter/valider la migration avant de déclarer l’application prête ; aucun accès public aux rapports. Les probes MySQL TCP ne promettent pas une connexion applicative réussie.

## Reproduire les tests ciblés

Sur un MySQL8.4 **de test dédié**, provisionner un compte de migration autorisé à créer
des bases `ana01_*` et un compte runtime limité à SELECT/INSERT/UPDATE/DELETE sur ces
seules bases. Aucune connexion à une base métier. Fournir hors Git :
`ANA01_TESTS_ISOLATED=true`, `ANA01_MYSQL_BASE_URL` (endpoint loopback et base initiale
de test avec query string JDBC), `ANA01_MYSQL_USER/PASSWORD`,
`ANA01_MYSQL_RUNTIME_USER/PASSWORD`. Les tests créent des schémas ana01_it_UUID et les
conservent comme preuves ; ils ne suppriment pas de base. Les contextes refusent
un endpoint autre que jdbc:mysql://127.0.0.1:... . Pour un conteneur loopback de
recette exclusivement, sslMode=DISABLED&allowPublicKeyRetrieval=true est utilisé ;
ces réglages ne sont pas ceux du déploiement collectif préparé en TLS.

```text
.\mvnw.cmd --batch-mode --no-transfer-progress -Dtest=ProducerCompatibilityTest,MySqlAnalyticsIntegrationTest,AnalyticsReportsSecurityTest,IngestionRetryTest,MySqlKafkaIntegrationTest -Danalytics.kafka.integration.bootstrap=<broker-de-test-joignable> test
```

Sans les variables/propriété de recette, les intégrations conditionnelles sont
ignorées : ne pas annoncer leur validation. Les tests Kafka créent uniquement des
topics/groupes privés avec rétention1h ; ils ne font aucun reset historique.

## Réserves pour ANA02

Payment→Order manque Authorization dans OrdersClient alors qu’Order exige JWT/ADMIN. Analytics ne résout ni ne contourne ce problème. Pas de producteur Kafka Order, Inventory sans contrat, pas de recette avec les producteurs Django/WildFly réels pendant ANA01. Les confirmations E2E de la couverture sont des déclarations opérateur, pas une détection automatique.

ANA02 : approuver la source SQLite ; sauvegarde cohérente/WAL/intégrité/manifestes ; import direct de tous les journaux/reçus/projections sans écrasement ; types exacts et backfill secondes/nanos ; séquences/FKs/hashes et frontière offsets ; validation de restauration/rollback ; retirer complètement Xerial/SQL/migrateur/volume/profil SQLite du runtime final ; qualifier TLS/Secrets/Compose/Kube et vrais flux partenaires disponibles ; recette globale finale. Aucun commit/push/image publiée sans la phase autorisée.
