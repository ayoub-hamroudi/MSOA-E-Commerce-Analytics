# Analytics — socle global B1/B2

Validation du 9 décembre 2026 : import fidèle puis généralisation du pipeline.
Java17 / Boot4.1.2, dépendances inchangées. Aucun Producer Auth/Orders/Shipping,
nouvelle API globale, activité HTTP ou Dockerfile introduit.

## Traitement

Le listener `catalogAnalytics`, son groupe et son handler d'erreurs restent
inchangés. `EventProcessingService.process` réalise dans une transaction JDBC :
contrôle des coordonnées, déduplication des coordonnées déjà reçues, JSON strict,
enveloppe V1, résolution explicite source/topic/type/aggregateType, validation
métier Catalog historique, déduplication globale UUID/fingerprint, réception,
journal global et projection Catalog. Le retour au listener vient après commit.
Une erreur de stockage/projection annule tout et arrête la consommation ; un
message invalide est quarantiné puis son offset peut avancer après commit.

`EventDomainHandler` est le point d'extension validateur/projection. Le registre
accepte plusieurs types d'agrégats d'une même source/topic mais refuse les bindings
ambigus. Seul `CatalogEventHandler` est un bean applicatif. Les handlers synthétiques
figurent seulement sous src/test : aucune intégration métier Python n'est validée.

L'identité d'agrégat est `(source,aggregateType,aggregateId)`. L'UUID d'occurrence
reste global ; contenu contradictoire avec le même UUID => EVENT_ID_CONFLICT.
La canonisation Catalog et ses fingerprints ne changent pas. Une nouvelle
canonisation de domaine devra inclure toute l'enveloppe et être versionnée.

## Tables et compatibilité

`schema.sql` reste la baseline historique inchangée : received_records,
business_events, price_history, vues et index. La migration additive V1 crée :

- domain_events : journal accepté global, UUID PK, FK réception UNIQUE,
  source/type/version/aggregateType/aggregateId, JSON canonique et fingerprint/version.
- receipt_domains : rattachement de chaque réception au domaine de son topic.
- analytics_schema_history : version1, checksum des deux ressources SQL, date UTC.
- Un index composite `(source,aggregate_type,aggregate_id)`.

Le backfill ne modifie aucune ligne historique et ne recrée aucun point de prix.
Les anciennes réceptions sont rattachées à Catalog, seul domaine consommé avant B2.
Les six GET et leurs champs sont conservés. `acceptedEvents` et les distributions
restent Catalog. Les compteurs de réceptions et `/invalid-events` sont explicitement
limités au domaine Catalog, pour isoler de futurs domaines. Les rejets d'autres
topics restent dans received_records, consultables techniquement sans nouvelle API publique.

## Migration : garde-fous et récupération

L'initialisation automatique SQL Boot est désactivée. Le migrateur transactionnel
s'exécute via SmartInitializingSingleton, avant le démarrage des listeners Kafka.
Une DB neuve est initialisée ; une DB déjà versionnée est vérifiée sans backfill.
Schéma inattendu, checksum changé ou version non prise en charge : refus de démarrage.
Une DB historique non versionnée est refusée par défaut, sans ajout de tables.

Pour migrer, **utiliser d'abord une copie SQLite cohérente isolée** ; ne pas copier
brutalement un fichier actif sans ses journaux. Utiliser l'API backup avec la source
ouverte mode=ro ou une sauvegarde approuvée. Choisir ensuite un groupe neuf et un
port libre pour une projection isolée ; ne pas réutiliser le groupe principal avec
une base différente pendant qu'une autre instance le consomme.

Variables de la seule instance isolée :

```text
ANALYTICS_DATABASE_URL=jdbc:sqlite:<chemin-copie-isolee>
ANALYTICS_MIGRATION_ALLOW_LEGACY=true
ANALYTICS_GROUP_ID=<groupe-isole-neuf>
ANALYTICS_PORT=<port-libre>
ANALYTICS_CONSUMER_ENABLED=false
```

Retirer l'opt-in après migration. Le migrateur vérifie exactement les objets SQL
attendus ; un index ou une table manuelle supplémentaire sera refusé, à examiner
sans suppression automatique. La migration n'est pas un outil de réparation.
Son DDL, backfill et ledger sont atomiques dans SQLite. Si une exception interrompt
le backfill, rien n'est validé ; corriger la cause sur copie puis relancer. Pour
un incident réel, conserver la base et ses journaux, vérifier l'intégrité et restaurer
une sauvegarde cohérente si nécessaire ; ne pas effacer le ledger pour forcer le passage.
Un arrêt brutal du système pendant migration n'a pas été testé.

## Configuration

Les variables historiques sont conservées : ANALYTICS_PORT, ANALYTICS_DATABASE_URL,
KAFKA_BOOTSTRAP_SERVERS, ANALYTICS_GROUP_ID, ANALYTICS_TOPIC, ANALYTICS_CONSUMER_ENABLED.
Nouvelles variables : ANALYTICS_MIGRATION_ALLOW_LEGACY=false,
ANALYTICS_ENABLED_DOMAINS=catalog. Toute activation d'un autre domaine échoue explicitement.
Les noms futurs de topics/groupes sont réservés et documentés, sans subscription :
ANALYTICS_AUTH_TOPIC/GROUP_ID, ANALYTICS_ORDER_TOPIC/GROUP_ID,
ANALYTICS_SHIPPING_TOPIC/GROUP_ID. Aucun topic absent n'est créé automatiquement.

## Validation reproductible

Avec JDK17 et **un broker de test isolé déjà disponible** :

```powershell
.\mvnw.cmd --no-transfer-progress clean test -Danalytics.kafka.integration.bootstrap=<broker-test>
```

Le test Kafka historique crée un topic analytics-it-UUID avec rétention1h, ses
groupes et bases temporaires. Ne jamais utiliser une projection principale.
Sans propriété bootstrap, ce test est ignoré. Le test de migration sur copie
historique est opt-in via ANALYTICS_LEGACY_TEST_COPY, qui doit pointer uniquement
sur une sauvegarde isolée fermée ; il recopie encore ce fichier sous @TempDir.
Sans cette variable, ce test est ignoré : ne pas annoncer la suite complète validée.

Exécution réelle B1 :32 tests réussis. Exécution finale B2 :72 tests, dont32
historiques et40 nouveaux, zéro échec/erreur/ignoré. Tests HTTP par MockMvc, sans
exposition réseau d'Analytics. Kafka réel sur localhost19092 dans un conteneur de
test éphémère sans volume historique ; pas sur catalog-events ni sur msoa-kafka.

## Limites et sécurité

Toujours pas d'exactly-once distribué ; commitDB puis offset peut provoquer une
relecture idempotente. La clé Kafka de réception n'inclut pas l'UUID du cluster/topic :
ne pas recréer les topics sous les mêmes noms avec la même projection sans migration
d'identité de flux. Un record déjà REJECTED reste dédupliqué : une évolution de
validateur nécessitera un retraitement explicite, pas un reset silencieux.

Le service reste lié à127.0.0.1, sans authentification des six rapports historiques.
Les messages bruts/invalides et futurs UUID/IP sont sensibles. Garder le backend
local/non publié ; protection Auth/Gateway à coordonner ultérieurement. Aucun token,
mot de passe ou corps HTTP n'est ajouté aux événements. Les sujets d'activité HTTP,
Auth, Producers et conteneurisation sont hors B1/B2.

## Domaine Authentication B3 — 9 décembre 2026

Les paragraphes B1/B2 ci-dessus restent la trace historique. B3 ajoute les trois
contrats Auth et leur projection à l’unique Analytics, avec domaine et rapport
Auth désactivés par défaut. Voir [AUTH_EVENTS](AUTH_EVENTS.md) pour les modes,
la migration additiveV2 et la confidentialité. Validation finale :109 tests
réussis, dont72 existants et37 nouveaux, zéro échec/erreur/ignoré. Kafka réel
isolé avec Producer Java synthétique ; Producer Django NON INTÉGRÉ et parcours
Django→Kafka→Analytics NON VÉRIFIÉ faute d’accord du responsable Auth.

## Domaine Orders B4 — 9 décembre 2026

Les paragraphes des lots précédents restent la trace historique. B4 ajoute Orders
à l’unique Analytics, désactivé par défaut comme Auth. Voir [ORDERS_EVENTS](ORDERS_EVENTS.md)
pour les trois contrats, la projectionV3 et les rapports locaux sur opt-in.
La migration runtime migrateToLatest cible désormaisV3 ; les tests AuthV2 gardent
une cible explicite2 via migrateToVersion. V1/V2 SQL et JSON Auth sont inchangés.
Validation confirmée :155 tests réussis (109 existants+46 B4), aucun ignoré.
Producer Java synthétique sur Kafka réel privé ; Orders Flask réel NON VÉRIFIÉ
faute d’accord explicite. Aucun workflow Inventory/Payments collectif revendiqué.

## Domaine Shipping B5 — 9 décembre 2026

Les paragraphes des lots précédents restent la trace historique. B5 ajoute
Shipping à l’unique Analytics, désactivé par défaut. Voir [SHIPPING_EVENTS](SHIPPING_EVENTS.md)
pour les deux contrats, la projectionV4 et les rapports locaux sur opt-in.
La migration runtime migrateToLatest cible désormaisV4 ; les tests de migration
Orders conservent une cible expliciteV3. SQLV1/V2/V3 et JSON Catalog/Auth/Orders
conservés. Compilation et208 tests réussis (155 existants+53 B5), aucun ignoré.
Kafka réel privé avec Producer Java synthétique ; Producer Django Shipping NON
INTÉGRÉ faute d’accord du responsable. Payments→RabbitMQ→Shipping→Kafka→Analytics
NON VÉRIFIÉ. Rabbit et gRPC ne sont ni modifiés ni remplacés. Aucun travail B6.
