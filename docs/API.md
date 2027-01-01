> **État courant ANA02 :** runtime MySQL 8.4.13 uniquement, version 2.0.0. Voir [ANA02](ANA02.md) et le README pour les commandes actuelles, la sécurité JWT obligatoire et les preuves. Les passages SQLite et résultats datés ci-dessous sont historiques et ne décrivent pas le runtime actif.

# API Analytics — lecture seule

Base locale : http://127.0.0.1:8087. Accept: application/json recommandé.
Tous les endpoints ci-dessous utilisent GET ; pas de corps de requête. Un JWT HS256 ADMIN valide est obligatoire pour les rapports, sauf /analytics/status et /analytics/health.
Aucune route d'écriture ou de remise à zéro des projections n'est exposée.

## Pagination et erreurs

events, invalid-events et prices acceptent limit (défaut 50, 1..200) et offset
(défaut 0, >=0). Types entiers. Valeurs non convertibles/hors plage : 400.
Pour prices, id est un Long ; ID non convertible : 400 ; produit absent de
l'historique : 200 avec items=[], pas 404.
Les méthodes non autorisées sont refusées par Spring Security (401/403 selon authentification) avant MVC. Une route de rapport GET inconnue peut rendre 404 après authentification.
Une erreur SQL non traduite peut produire 500. Aucun format d'erreur JSON métier
uniforme n'est défini : ne pas dépendre d'un champ message spécifique Spring Boot.

## GET /analytics/events

Historique des événements métier **uniques acceptés**, ordre de réception décroissant.
Les doublons/invalides ne sont pas mélangés aux événements métier.

Exemple fictif abrégé (event contient les huit champs du contrat Catalog V1) :

```json
{
  "items": [{
    "event": {
      "schemaVersion": 1,
      "eventId": "0ecfa217-99cc-4e12-8c18-1a8c449391c6",
      "eventType": "ProductCreated",
      "occurredAt": "2026-11-25T14:30:00Z",
      "source": "catalog-service",
      "aggregateType": "Product",
      "aggregateId": "42",
      "data": {"before": null, "after": {"id":42,"name":"Clavier","category":"Accessories","price":49.9,"image":"","description":""}}
    },
    "topic": "catalog-events", "partition": 0, "offset": 5,
    "receivedAt": "2026-11-25T14:30:01Z"
  }],
  "limit": 50, "offset": 0
}
```

eventId UUID et aggregateId chaîne ; prix nombre ; partition/offset entiers.
L'offset extérieur est celui du message Kafka ; offset de pagination appartient
à l'enveloppe. Aucun total global de pagination n'est annoncé.

## GET /analytics/stats

Nombre d'événements acceptés uniques par type, et réceptions par statut.
Réponse **réellement observée le 25 novembre 2026** :

```json
{
  "acceptedEvents": 0,
  "created": 0,
  "updated": 0,
  "deleted": 0,
  "receivedRecords": {"ACCEPTED":0,"DUPLICATE":0,"LEGACY_DEMO":5,"REJECTED":0},
  "scope": "Observed Catalog events only; not current catalog size, stock or revenue"
}
```

Les nombres sont entiers. Il n'existe aucun compteur « stock » ou « catalogue
actuel ». Les stats sont lues dans une transaction locale cohérente.

## GET /analytics/event-types

Distribution métier, mêmes événements uniques que stats :

```json
{"ProductCreated":0,"ProductUpdated":0,"ProductDeleted":0}
```

Les trois clés sont présentes même sans événement. Legacy/rejets/duplicates exclus.

## GET /analytics/products/{id}/prices

Historique en ordre de réception croissant, sans calculer de prix courant fiable.
Création : oldPrice=null ; suppression : newPrice=null ; UPDATE sans changement
numérique du prix : aucun point supplémentaire. Les prix REST sont numériques.

Exemple fictif :

```json
{"productId":"42","items":[{"eventId":"0ecfa217-99cc-4e12-8c18-1a8c449391c6","occurredAt":"2026-11-25T14:30:00Z","oldPrice":null,"newPrice":49.9}],"limit":50,"offset":0}
```

## GET /analytics/invalid-events

Réceptions LEGACY_DEMO et REJECTED, ordre décroissant ; statut, cause, coordonnées,
date de réception et texte brut conservés. DUPLICATE est traçable dans SQLite et
les compteurs, mais n'est pas une erreur exposée par cet endpoint.

Exemple représentatif :

```json
{"items":[{"topic":"catalog-events","partition":0,"offset":0,"receivedAt":"2026-11-25T14:30:01Z","status":"LEGACY_DEMO","reason":"LEGACY_DEMO_CONTRACT","rawPayload":"{\"eventId\":\"evt-001\",\"type\":\"ProductCreated\",\"productId\":101,\"name\":\"Laptop\",\"price\":8500}"}],"limit":50,"offset":0}
```

rawPayload est une chaîne, éventuellement null pour un tombstone Kafka. Les
messages ne sont ni supprimés ni corrigés automatiquement. Exemples de causes :
INVALID_JSON, NULL_PAYLOAD, UNSUPPORTED_SCHEMA_VERSION, UNSUPPORTED_EVENT_TYPE,
INVALID_EVENT_ID, KEY_AGGREGATE_MISMATCH, EVENT_ID_CONFLICT.

## GET /analytics/status

```json
{"consumerRunning":true,"meaning":"Container lifecycle only; not a guarantee of broker reachability or zero lag"}
```

Ce booléen indique le cycle de vie du conteneur listener, pas la connectivité ni
le lag. Après panne de persistance, il devient false. Confirmer le lag par
kafka-consumer-groups.sh --describe, corriger le stockage et redémarrer le service.
# Évolution ANA01 (branche, non publiée)

Le profil MySQL ajoute Payment, couverture, consultations transversales, filtres temporels
et santé ; il protège les rapports par JWT ADMIN. Inventaire et contrats détaillés :
[ANA01](ANA01.md#api-du-profil-mysql). Les structures historiques ci-dessous restent
conservées ; elles ne doivent pas être interprétées comme des rapports MySQL publics.

## API multidomaines et sécurité actuelles

Les routes Payment et plateforme, filtres from/to, category/status/domain, erreurs et types sont détaillés dans [ANA01, section API](ANA01.md#api-du-profil-mysql). Les instructions MySQL, sécurité et restauration actuelles sont dans [ANA02](ANA02.md). Le fichier invalid-events reste fermé même à ADMIN par défaut (403) ; pas de réponse sensible anonyme.
