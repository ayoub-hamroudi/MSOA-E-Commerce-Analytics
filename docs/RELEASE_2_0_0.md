# Analytics 2.0.0 — livraison ANA03

Java 17 / Spring Boot 4.1.2 / Kafka / MySQL 8.4.13 uniquement au runtime. Couche REST/service/repository, ingestion transactionnelle, journal, déduplication, projections et rapports multidomaines. L'image 2.0.0 conserve le JAR validé ANA02 ; son label OCI revision référence le commit final. Les tags de publication sont 2.0.0 et latest, avec maintien de 1.0.0. Les preuves de publication/digest seront fournies dans la PR collective et le rapport ANA03, sans inscrire le hash du commit dans son propre contenu.

## Validation réutilisée

228 tests consolidés, 0 échec, 0 erreur, 0 ignoré. Cinq suites Kafka et MySQL réels ; 25 tests de conversion d'archives utilisent SQLite uniquement en test scope. Compose réel : producteurs Catalog 2.1.0 et Auth, JWT ADMIN/CUSTOMER, Gateway isolé, TLS MySQL, persistance après recréation et reprise après pannes. Kubernetes réel : MySQL/PVC, migration, Secret/configtree, DNS/Kafka inter-namespaces, 200/401/403, remplacement des pods et persistance. Ces résultats sont ANA02, pas une nouvelle recette collective.

Données V4 approuvées migrées sans perte : 10 événements/13 réceptions, toutes projections Catalog/Auth/Orders/Shipping et déduplication. Aucune base/dump/donnée privée n'est publiée ; fournir une copie autorisée par canal privé uniquement. Payment initialisé vide. Les outils et les migrations MySQL sont publiables et documentés dans ANA02.md.

## Sécurité

Rapports GET protégés par JWT HS256 ADMIN, exp et sub requis, clé Base64 d'au moins 32 octets décodés. Aucun rôle par défaut. Status/health publics ; raw invalid-events refusé par défaut. Aucun scope Analytics OAuth2 ni accès fournisseur Catalog n'est implicitement accepté. Utilisateur MySQL runtime CRUD seulement, migration DDL séparée, TLS VERIFY_IDENTITY. Secrets privés fournis par fichiers et Kubernetes Secrets. Aucun accès direct aux bases partenaires.

## Limites et activation

Catalog/Auth : producteurs réels testés isolément. Shipping/Payment : contrats confirmés, consommation Kafka validée ; chaînes collectives non certifiées, Payment→Order limité par Authorization. Order sans producteur Kafka confirmé, Inventory sans contrat. Les modes production nécessitent confirmations explicites de leur responsable et ressources distinctes. Ne pas activer six producteurs par défaut.

Kafka best effort en amont, commit SQL avant ack, doublons dédupliqués ; pas d'exactly-once distribué ni HA. Pas de reconstruction complète depuis une rétention expirée. Rejeu journal avec borne et correspondances topics exactes ; multi-topics par domaine en une passe non géré. Aucun reset historique ni basculement opérationnel pendant ANA02/ANA03.

La route Gateway Analytics reste proposée seulement, en attente de politique collective ; le backend conserve ADMIN même par accès direct. Kubernetes : un réplica, pas d'Ingress/NodePort public, secrets et CA propres au namespace. Le Gateway collectif n'est pas modifié pour contourner une autorisation.

## Procédures

Voir README pour build/démarrage/tests, ANA02.md pour migration/restauration/TLS/Kubernetes et ANA01.md pour les contrats/API multidomaines (l'état opérationnel ANA02 prévaut sur ses anciennes sections de préparation). Les rapports 1.0 restent des archives historiques. Publication et intégration collective sur branche/PR sans fusion automatique.
