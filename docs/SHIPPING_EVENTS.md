# Shipping dans Analytics — B5

État du9 décembre2026 : domaine analytique implémenté et validé en environnement
isolé. **Accord du responsable Shipping absent : aucun Producer Django intégré.**
Shipping réel→Kafka→Analytics et Payments→RabbitMQ→Shipping→Kafka→Analytics NON VÉRIFIÉS.
Rabbit et gRPC ne sont ni remplacés ni modifiés. Producer de test Java synthétique.

## Contrat de développement

EnveloppeV1 exacte : schemaVersion,eventId,eventType,occurredAt,source,aggregateType,
aggregateId,data. Source shipping-service, agrégat Shipment, topic configurable
shipping-events, clé égale UUID expédition. eventId stable lors des retries.
data exact {before,after,changeOrigin}. Snapshot exact : id UUID cohérent,
orderId technique textuel non vide<=128 (pas forcément UUID), status enum,
createdAt/updatedAt ISO convertibles en Instant. Aucun autre champ facultatif.

| Type | Règle | Origine |
|---|---|---|
| ShipmentCreated | before=null, after=PREPARING | REST_CREATE/RABBITMQ_PAYMENT |
| ShipmentStatusChanged | PREPARING→SHIPPED/CANCELLED, SHIPPED→IN_TRANSIT, IN_TRANSIT→DELIVERED | REST_STATUS |

Pas de transition identique ou depuis état terminal ; orderId et createdAt
immuables dans une transition. Dates contradictoires syntaxiquement valides sont
signalées, pas traitées comme une version métier. Pas d'adresse, destinataire,
tracking, email/téléphone, JWT, credential, banque, secret ou corps Rabbit/HTTP.
L'origine déclarée ne prouve pas une exécution Rabbit réelle.

## Pipeline, migration et observations

ShippingEventHandler utilise le pipeline commun, dédup UUID/coordonnées et
transaction réception+domaine+journal+projection. Consumer shippingAnalytics sur
factory RECORD/fail-stop existante. V4 shipping_observations additive, PK eventId
et FK journal/réception, index shipmentId et orderId ; V1/V2/V3 inchangés. Runtime
migrateToLatest cibleV4 ; migrateToVersion conserve les testsV2/V3 explicites et
ne rétrograde pas une version supérieure connue. Backfill valide metadata et
fingerprint shipping-v1, erreur atomique/refus de version ou schéma inattendus.

Compteurs : createdShipmentsObserved/distinctShipmentsObserved comptent les
expéditions distinctes correspondantes ; createdEventsObserved et statusChangesObserved
comptent les occurrences. distinctOrdersObserved n'est pas une jointure Orders.
shipmentsByLastObservedStatus suit la réception, jamais le maximum occurredAt.
shipmentsWithQualityWarnings et ordersWithMultipleShipmentsObserved signalent les
incomplétudes/contradictions ; creationEventsByDeclaredOrigin reste déclaratif.
Une création répétée ne double pas le nombre d'expéditions distinctes. Aucun délai
de livraison physique, paiement ou moyenne exhaustive calculé dans B5.

## Activation et rapports

Catalog seul par défaut. ANALYTICS_SHIPPING_MODE=disabled ; nouveaux flags
ANALYTICS_SHIPPING_PRODUCER_READY, ANALYTICS_SHIPPING_TOPIC_CONFIRMED,
ANALYTICS_SHIPPING_REPORTS_ENABLED tous false. Variables réservées
ANALYTICS_SHIPPING_TOPIC/GROUP_ID réutilisées. Test : domaine explicite, mode test,
topic/groupe analytics-shipping-it-* et bind loopback. Production : confirmations
opérateur Producer/topic, non confirmées ici ; pas de détection automatique.
Ressources distinctes des autres domaines actifs ; pas de création automatique.

Rapports sur opt-in local uniquement : GET /analytics/shipping/stats,
/analytics/shipping/events et /analytics/shipping/{uuid}/history. Bind public
refusé avec rapport actif ; ne pas publier par reverse proxy sans politique
collective. Pages {items,limit,nextBeforeReceiptId,orderingBasis}, projection sûre
snake_case sans rawPayload. limit50 par défaut/1..100, beforeReceiptId positif
exclusif. Paramètre/UUID invalide400, historique valide absent200/items vide.

ShippingReceiptPayloadPolicy expurge les bruts REJECTED identifiables Shipping,
même sur mauvais topic/JSON malformé sur topicShipping. Politique ciblée, pas DLP
universelle ; gouverner également clés rejetées, références et rétention.
Les six GET Catalog et les réponses Auth/Orders conservent leur sémantique.

## Proposition source et limites

Shipping existant : create REST autocommit, create_shipment Rabbit atomic et
get_or_create(order_id), statut PATCH par save. Producer futur après accord :
on_commit avec snapshot minimal et worker borné ; ShipmentCreated seulement si
nouvelle création, jamais redelivery created=false. Garder ACK après succès DB et
DLQ confirmée pour invalides, sans attendre Kafka pour modifier rétroactivement
HTTP/ACK métier. Sans Outbox, crash post-commit avant envoi reste une perte ;
get_or_create(false) ne la répare pas. Aucun exactly-once distribué.

## Validation réelle

208 tests réussis :155 existants+53 B5, zéro échec/erreur/ignoré. Kafka4.4 privé :
Shipping2 créations distinctes,3 changements,2 expéditions,1 historique signalé ;
rollback offset6 puis reprise7, replay neuf/existant, Catalog1/Auth1-1-1/Orders1-1-1.
MockMvc, pas navigateur. Aucune DB active modifiée, DB Shipping absente du checkout.

```powershell
# JDK17, broker privé et copie historique isolée préparés.
$env:ANALYTICS_ENABLED_DOMAINS='catalog'
$env:ANALYTICS_AUTH_MODE='disabled'
$env:ANALYTICS_ORDERS_MODE='disabled'
$env:ANALYTICS_SHIPPING_MODE='disabled'
$env:ANALYTICS_AUTH_REPORTS_ENABLED='false'
$env:ANALYTICS_ORDERS_REPORTS_ENABLED='false'
$env:ANALYTICS_SHIPPING_REPORTS_ENABLED='false'
$env:ANALYTICS_LEGACY_TEST_COPY='<copie-historique-isolee>'
.\mvnw.cmd --no-transfer-progress clean test -Danalytics.kafka.integration.bootstrap=localhost:19098
```

BrokerB5 désormais arrêté. Sans bootstrap,4 cas Kafka ignorés ; sans copie,1 cas
legacy ignoré. Ne pas annoncer208 réussites dans ce cas. Aucun commit/push,
développement B6, Gateway, Dockerfile ou Compose dans B5.
# Complément ANA01

Le candidat MySQL accepte ShipmentUpdated et l’absence d’origine dans les événements
réels. Une origine non observée reste NULL, sans attribution REST/RabbitMQ inventée.
Les formats historiques ci-dessous restent pris en charge. Voir [ANA01](ANA01.md).
