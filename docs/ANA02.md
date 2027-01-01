# ANA02 — exploitation du candidat MySQL 2.0.0

## État et provenance

Cette version locale utilise exclusivement MySQL 8.4.13 (InnoDB, utf8mb4, comparaisons binaires). Aucun basculement historique ni publication distante n'a été réalisé. La source définitive approuvée est Livraison V4 : 10 événements uniques et 13 réceptions, avec Catalog/Auth/Orders/Shipping. Payment est créé vide à l'import.

Empreinte SHA-256 du fichier source et du volume historique : `1218c283d36759ab7b9067af6444639766fddd5010f619f88dded5dc690a54f1`. Sauvegarde SQLite Backup API : `be4200fe7017d3f7d989421e662690321ff2bd3a160fea792ac4882ae9215ae9`. Les images binaires diffèrent mais les neuf tables sont logiquement identiques ; digest normalisé `fb98bab44d7713691bb6a9f48156f8eba8312a5a34863cc206757e8026b8eb2b`. La sauvegarde et les secrets restent hors dépôt. <!-- gitleaks:allow -- checksum de provenance public, aucune valeur d authentification -->

## Initialisation et transfert reproductibles

1. Préparer les fichiers privés décrits dans README et `.env.example`. Aucun secret par défaut. Le dossier de secrets Compose contient `root-password`, `migrator-password`, `runtime-password`, `trust-password`. Les dossiers TLS/trust contiennent respectivement `ca.crt`, `tls.crt`, `tls.key` et `truststore.p12`. Le certificat doit couvrir le DNS du serveur et sa CA doit être importée dans le truststore.
2. Construire le JAR validé puis l'image locale 2.0.0 ; vérifier que le JAR ne contient ni Xerial/SQLite, ni ancienne migration SQLite. Les outils et fixtures SQLite se trouvent hors runtime.
3. Démarrer uniquement `analytics-mysql`, puis `docker compose run --rm analytics-migrate`. Les migrations MySQL V1–V3 créent la structure ; le compte runtime ne peut pas exécuter de DDL.
4. Créer une copie cohérente autorisée de la source via SQLite Backup API en lecture seule, contrôler intégrité/foreign keys et SHA-256. Ne jamais copier à chaud seulement le fichier principal d'une base WAL.
5. Exécuter, sur une cible neuve :

```powershell
python tools/migration/sqlite_to_mysql.py --source <copie-privee.db> --container <conteneur-mysql> --original-sha256 1218c283d36759ab7b9067af6444639766fddd5010f619f88dded5dc690a54f1 --report <preuve-privee.json>
```

Le client `mysql` est exécuté dans le conteneur. Le mot de passe est lu depuis `/run/analytics-bootstrap/runtime-password`, jamais affiché. Pour Kubernetes, ajouter `--namespace <namespace-test> --context <contexte>` et fournir le pod MySQL via `--container`. Le script ne crée pas le schéma et refuse les cibles préremplies non reconnues. Toutes les insertions et la provenance sont transactionnelles. `--fail-after 3` simule un échec uniquement sur une cible neuve ; l'annulation totale a été vérifiée. Réexécuter la même commande effectue une comparaison sans doublon ; `--verify-only` interdit un premier import.

L'import conserve chaque colonne d'origine, les identifiants et les empreintes événementielles. Les 4 lignes du registre SQLite sont archivées intégralement dans `analytics_import_history.source_schema_history` ; elles ne remplacent pas le registre MySQL V1–V3. Les instants restent en texte exact avec des colonnes epoch/nanosecondes dérivées pour filtrer sans perte. Les montants restent des chaînes décimales exactes. L'AUTO_INCREMENT des réceptions vaut 14 immédiatement après import.

## Kafka et basculement

Ne jamais associer une base vide à un groupe historique avancé en prétendant reconstruire son historique. Les offsets historiques observés sont Catalog 5, Auth 3, Orders 3, Shipping 2. Les rétentions avaient déjà retiré les messages historiques : les topics ne constituent pas une sauvegarde exhaustive.

Un basculement opérationnel futur exige : arrêt coordonné des anciens consommateurs, copie cohérente finale, contrôle des coordonnées/réceptions et des offsets de chaque groupe, configuration des mêmes contrats et de tous les topics réellement nécessaires, puis démarrage du nouveau consommateur et surveillance du lag. ANA02 ne réalise pas ce basculement.

Pour rejouer Kafka : base neuve + groupes neufs, auto-offset-reset earliest, aucun reset historique. La recette ANA02 ne rejoue que les messages de ses topics isolés (rétention 1 h). Une nouvelle lecture des mêmes coordonnées ne réapplique pas les projections ; un même UUID sur un nouvel offset conserve une réception DUPLICATE.

Pour reconstruire depuis le journal : `JournalReplayMain` utilise une copie MySQL figée comme source, une base MySQL distincte déjà migrée comme cible, une borne fixe de réception et les variables `ANALYTICS_REPLAY_SOURCE_URL`, `ANALYTICS_REPLAY_SOURCE_USER`, `ANALYTICS_REPLAY_SOURCE_PASSWORD`, `ANALYTICS_REPLAY_SOURCE_TRUSTSTORE_URL`, `ANALYTICS_REPLAY_SOURCE_TRUSTSTORE_PASSWORD`, `ANALYTICS_REPLAY_THROUGH_RECEIPT`, `ANALYTICS_REPLAY_RESUME`. Exécuter via PropertiesLauncher et `-Dloader.main=com.msoa.analytics.replay.JournalReplayMain`. Les listeners sont forcés à l'arrêt. Le rejeu V4 à la borne 13 reconstruit 10 événements ; il ne reconstitue pas les réceptions rejetées/doublons, qui sont préservées par l'import complet.

**Important :** les topics configurés doivent correspondre exactement aux coordonnées du journal. Un journal contenant plusieurs topics historiques pour le même domaine ne peut pas être rejoué en une passe avec une seule correspondance topic/source ; le garde refuse ce cas. Définir des lots/cibles contrôlés ou concevoir une évolution autorisée en ANA03. `ANALYTICS_ORDER_TOPIC` et `ANALYTICS_ORDER_GROUP_ID` sont au singulier, contrairement aux flags `ANALYTICS_ORDERS_*`.

## Kubernetes

Les manifests `deploy/kubernetes` sont des gabarits sans secrets. Adapter dans un overlay le namespace, le broker et les adresses annoncées, topics/groupes, image locale et Secrets. Le broker de test ANA02 est dans un autre namespace et annonce son FQDN complet. Son Service publie les endpoints non Ready pour éviter le blocage circulaire KRaft au premier démarrage. Cette option concerne ce broker de test seulement.

Créer `analytics-runtime-config` avec les trois clés du configtree, `analytics-mysql-bootstrap` avec root-password/migrator-password, `analytics-mysql-trust` avec truststore.p12/trust-password, `analytics-mysql-server-tls` avec ca.crt/tls.crt/tls.key. Les volumes Secrets sont montés en lecture seule ; l'application est UID 10001. La migration doit finir avant le démarrage d'Analytics. MySQL conserve son PVC ; ne jamais le supprimer pour un test de pod.

La recette réelle a vérifié Service/DNS, TLS, consommation inter-namespaces, ADMIN/401/403, readiness, remplacement du pod Analytics, remplacement du pod MySQL et persistance. La liveness est TCP ; elle ne certifie ni le lag Kafka ni une absence d'erreur métier. Un seul réplica est prévu, aucune HA MySQL n'est revendiquée.

## Pannes et limites

Le commit MySQL précède l'ack Kafka. Après erreur persistante, le listener s'arrête sans sauter le record. Réparer l'infrastructure puis redémarrer explicitement Analytics ; aucun reset requis. Le redémarrage Kafka permet la reconnexion. Le health HTTP ne mesure pas à lui seul la connectivité broker.

Catalog 2.1.0 et Auth ont été utilisés comme producteurs réels isolés. Shipping/Payment ont été validés avec des messages conformes aux contrats sur Kafka réel ; pas de certification de leur chaîne collective. Order reste sans producteur Kafka confirmé, Inventory sans contrat. Les rapports distinguent indisponible et zéro. Pas d'OAuth2 Analytics/scopes collectifs certifiés ; JWT HS256 ADMIN obligatoire. Le Gateway testé est une copie isolée, le Gateway collectif reste inchangé.

Les 228 tests consolidés ont réussi sans échec ni test ignoré. 25 scénarios de conversion SQLite restent en test scope pour préserver la couverture historique ; les pipelines/projections et intégrations utilisent MySQL réel. Aucun pilote SQLite n'est embarqué dans le JAR 2.0.0.
