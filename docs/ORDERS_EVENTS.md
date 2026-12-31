# Orders dans Analytics — B4

État du 9 décembre2026 : Analytics Orders implémenté et validé sur SQLite temporaire
et Kafka privé. **Producer Flask réel non intégré, accord du responsable Orders absent
dans cette session ; parcours Orders→Kafka→Analytics NON VÉRIFIÉ.**

## Contrat de développement

EnveloppeV1 : schemaVersion,eventId,eventType,occurredAt,source,aggregateType,
aggregateId,data. Source orders-service (nom logique Gateway), agrégat Order,
topic configurable order-events, clé UUID aggregateId. data exact : before,
after,changeOrigin. Snapshot exact : id UUID cohérent,status,total numérique>=0,
standalone booléen. Pas d'autre champ, de devise ni donnée client.

| Type | before→after | Origine |
|---|---|---|
| OrderCreated | null→PENDING_PAYMENT | CREATE |
| OrderCancelled | PENDING_PAYMENT/PAID→CANCELLED | CANCEL_ROUTE ou STATUS_PATCH |
| OrderStatusChanged | PENDING_PAYMENT→PAID, PAID→SHIPPED, SHIPPED→DELIVERED | STATUS_PATCH |

Une annulation ne produit jamais aussi OrderStatusChanged. Les transitions ne
changent ni total ni mode. UUID d'occurrence stable lors des retries du même
événement ; pas d'idempotence HTTP ajoutée. Total REAL amont, décimal conservé
comme TEXT par Analytics ; aucune somme ni chiffre d'affaires calculé.

## Projection et ordre

OrderEventHandler réutilise EventProcessingService, son registre, transaction et
dédup UUID/coordonnées. OrderEventConsumer utilise RECORD/fail-stop. MigrationV3
order_observations append-only, PK eventId, FK journal/réception ; conserve V1/V2,
journaux, fingerprints, Catalog/Auth. migrateToLatest cible V3 ; migrateToVersion
permet les testsV2 explicites sans rétrograder V3. Aucune base active migrée.

Statistiques : createdOrdersObserved/cancelledOrdersObserved/distinctOrdersObserved
comptent les UUID distincts correspondants ; statusChangesObserved compte les
OrderStatusChanged seuls. createdEventsObserved/cancellationEventsObserved comptent
les occurrences ; standaloneEventsObserved/nonStandaloneEventsObserved décrivent
le mode déclaré, pas la réussite collective. ordersByLastObservedStatus utilise
la dernière réception, jamais occurredAt comme révision métier. Historique incomplet,
création tardive, chaîne incohérente, horloge égale/inversée, mode/flux changés sont
signalés ; ordersWithQualityWarnings compte les commandes concernées. Aucun flag
ne permet de certifier une chaîne complète. scope/orderingBasis restent explicites.

## Configuration et rapports locaux

Défaut catalog seul, ANALYTICS_ORDERS_MODE=disabled, confirmations et rapports false.
Nouveaux flags ANALYTICS_ORDERS_PRODUCER_READY, ANALYTICS_ORDERS_TOPIC_CONFIRMED,
ANALYTICS_ORDERS_REPORTS_ENABLED. Variables réservées ANALYTICS_ORDER_TOPIC et
ANALYTICS_ORDER_GROUP_ID conservées. Aucun topic normal créé automatiquement.
Test : domaines catalog,orders (ou catalog,auth,orders), mode test, topic et groupe
analytics-orders-it-*, bind loopback. Production : deux confirmations opérateur
requises, sans détection automatique du Producer, non confirmées ici.

Rapports sur opt-in local : GET /analytics/orders/stats, /analytics/orders/events,
/analytics/orders/{uuid}/history. Bind public refusé si rapport activé ; aucune
authentification collective simulée, ne pas exposer via reverse proxy/Gateway.
Listes de projection sûre sans rawPayload : {items,limit,nextBeforeReceiptId,
orderingBasis}, ordre décroissant reçu, limit défaut50/1..100, curseur positif
beforeReceiptId exclusif. UUID invalide/paramètres invalides400 ; historique absent
200/items vide. total textuel, standalone0/1 dans les items SQL ; pas de données client.

Ordres REJECTED reconnaissables expurgés avant stockage brut par
OrderReceiptPayloadPolicy, y compris mauvais topic/JSON malformé sur topic Orders.
Politique ciblée, pas DLP universelle ; accès/rétention des métadonnées à coordonner.
Les six GET Catalog et le JSON Auth ne changent pas.

## Validation et limites

155 tests réussis :109 existants +46 B4, aucun échec/erreur/ignoré. Kafka4.4 privé,
Producer Java synthétique : six occurrences Orders acceptées, deux commandes
distinctes, deux créées/deux annulées/deux transitions, qualité signalée pour une.
Rollback sans offset avancé puis reprise7→8 et replays validés ; Catalog1, Auth1/1/1.
HTTP vérifié par MockMvc, pas navigateur. Source Orders inchangée : standalone par
défaut, PATCH annulation sans contrôles dédiés, concurrence/compensations non réparées.
Sans Producer réel/Outbox, aucune garantie distribuée ni paiement encaissé attesté.

```powershell
# JDK17, broker de test privé et copie historique isolée préparés.
$env:ANALYTICS_ENABLED_DOMAINS='catalog'
$env:ANALYTICS_AUTH_MODE='disabled'
$env:ANALYTICS_ORDERS_MODE='disabled'
$env:ANALYTICS_AUTH_REPORTS_ENABLED='false'
$env:ANALYTICS_ORDERS_REPORTS_ENABLED='false'
$env:ANALYTICS_LEGACY_TEST_COPY='<copie-historique-isolee>'
.\mvnw.cmd --no-transfer-progress clean test -Danalytics.kafka.integration.bootstrap=localhost:19096
```

Le brokerB4 est arrêté. Sans bootstrap, trois tests Kafka ignorés ; sans copie,
un test legacy ignoré. Ne pas annoncer155 réussites dans ces cas. Pas de commit,
push, modification des autres services ou implémentation Shipping dans B4.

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
