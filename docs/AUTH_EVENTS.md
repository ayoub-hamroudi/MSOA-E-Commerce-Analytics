# Authentication dans Analytics — B3

État du 9 décembre 2026 : trois contrats de développement et leur traitement sont
implémentés dans Analytics. **Le responsable Auth n'a pas donné d'accord explicite
dans cette session : aucun fichier Django n'est modifié, aucun Producer Django
n'est intégré.** Les tests Kafka utilisent un Producer Java synthétique séparé.

## Contrats V1 retenus pour le développement

Enveloppe commune inchangée : schemaVersion,eventId,eventType,occurredAt,source,
aggregateType,aggregateId,data. Source auth-service, eventId UUID, occurredAt UTC,
clé Kafka égale à aggregateId. Champs supplémentaires refusés pour Auth, y compris
au niveau racine/data/after. Tous les before sont null.

| Type | Agrégat et clé | after exact |
|---|---|---|
| UserRegistered | User, UUID utilisateur | {id: même UUID, role: "CUSTOMER"} |
| LoginSucceeded | User, UUID utilisateur | {outcome:"SUCCEEDED"} |
| LoginFailed | AuthenticationAttempt, UUID technique de tentative | {outcome:"FAILED",reasonCode:"INVALID_CREDENTIALS"} |

CUSTOMER correspond à la valeur imposée par RegisterSerializer.create dans le code
actuel ; aucun rôle ADMIN n'est ajouté au JWT ou accordé par cet événement.
L'évolution vers d'autres rôles d'inscription demandera une revue de contrat.
Le refus ne contient ni UUID utilisateur supposé, ni email, login ou cause permettant
de distinguer compte absent et mauvais mot de passe. Aucun mot de passe, hash, JWT,
clé, profil personnel ou corps HTTP ne doit entrer dans un événement.

## Pipeline, projection et statistiques

AuthKafkaConfiguration installe deux bindings source/topic explicites : User et
AuthenticationAttempt. AuthEventValidator valide le contenu et construit un modèle
canonique typé, fingerprint auth-v1. AuthEventHandler appelle la projection dans
la transaction du pipeline B2 ; aucune nouvelle déduplication parallèle.
AuthEventConsumer utilise la factory RECORD/fail-stop existante et son groupe propre.

Migration additive V2 : auth_observations avec event_id PK/FK vers domain_events,
event_type, user_id ou attempt_id exclusifs, occurred_at et outcome. Aucun accès SQL
à la base Django. La migration peut reconstruire la projection depuis d'éventuels
AuthV1 valides déjà présents dans le journal ; elle vérifie métadonnées et fingerprint,
et refuse les incohérences sans les effacer. V1 et les tables/fingerprints Catalog
sont conservés. migrateToLatest est utilisé au démarrage ; migrate reste l'entrée
V1 de compatibilité, sans rétrograder une baseV2 déjà connue.

GET /analytics/auth/stats, **désactivé par défaut**, retourne :

- registeredUsersObserved : UUID utilisateurs distincts avec UserRegistered accepté.
- successfulLogins : occurrences LoginSucceeded uniques acceptées.
- failedLogins : occurrences LoginFailed uniques acceptées.
- scope : indique qu'il ne s'agit ni de la population de la DB Auth, ni de sessions actives.

Les six GET Catalog et leur acceptedEvents conservent leur portée. LoginSucceeded
sans UserRegistered ne crée pas artificiellement une inscription observée.

## Activation et protection

Par défaut : ANALYTICS_ENABLED_DOMAINS=catalog, ANALYTICS_AUTH_MODE=disabled,
ANALYTICS_AUTH_REPORTS_ENABLED=false. Aucun listener Auth ni rapport Auth public.
Le démarrage Catalog seul ne nécessite pas de topic auth-events présent.

Pour un test isolé explicite : activer catalog,auth ; mode test ; topic et groupe
commençant par analytics-auth-it- ; écoute serveur loopback. Les paramètres existants
ANALYTICS_AUTH_TOPIC et ANALYTICS_AUTH_GROUP_ID sont utilisés. Le topic/groupe ne
doivent jamais être ceux de Catalog. Aucun topic n'est auto-créé par Analytics.

Mode production : nécessite confirmation opérateur du vrai Producer et du topic
via ANALYTICS_AUTH_PRODUCER_READY=true et ANALYTICS_AUTH_TOPIC_CONFIRMED=true.
Ces confirmations ne sont pas une détection automatique du Producer et ne prouvent
pas son intégration ; elles restent fausses dans cette livraison.

Le rapport nécessite ANALYTICS_AUTH_REPORTS_ENABLED=true et un bind127.0.0.1/::1/
localhost. Toute tentative de bind public avec ce rapport activé fait échouer le
démarrage. Ce garde-fou local n'est pas une authentification de production ; ne pas
le publier via un reverse proxy avant la politique Auth/Gateway coordonnée.
La correction JWT Auth/Catalog est explicitement hors périmètre.

## Confidentialité des rejets

AuthReceiptPayloadPolicy remplace le brut REJECTED identifié comme Auth par
[REDACTED_AUTH_REJECTED_PAYLOAD] avant INSERT, même pour un conflit ou un mauvais
topic identifiable. Les coordonnées, motifs et eventId de conflit restent traçables.
Un JSON invalide sur le topic Auth est également expurgé. Les bruts Catalog ordinaires
conservent leur comportement historique. Ce filtrage ciblé n'est pas un outil DLP
universel ; sécuriser le stockage et la quarantaine reste nécessaire.

## Vérifications et limites

109 tests réussis (72 existants +37 B3), zéro échec/erreur/ignoré. Contrats, champs
sensibles, routage, doublons/conflits, rollback, migrationV1→V2, reprise/replay et
statistiques vérifiés. Kafka réel isolé : Producer synthétique→consumer→SQLite,
avec panne de projection simulée et offsets non avancés avant commit. Résultat
final de cette démonstration :1 inscription distincte observée,2 connexions réussies,
1 refus. **Ce n'est pas une validation Django→Kafka→Analytics.**

```powershell
# Broker de TEST et sauvegarde historique isolée préparés ; JDK17 configuré.
$env:ANALYTICS_LEGACY_TEST_COPY='<copie-historique-isolee>'
.\mvnw.cmd --no-transfer-progress clean test -Danalytics.kafka.integration.bootstrap=localhost:19094
```

Sans bootstrap, les deux tests Kafka sont ignorés ; sans copie, le test historique
de migration opt-in est ignoré. Ne pas annoncer109 réussites dans ce cas. Aucune
base active ni groupe historique n'est une cible de ces tests. L'intégration du
Producer Django et l'autorisation de reporting restent à coordonner.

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
# Complément ANA01

UserCreated réel et ses seuls champs id/role/createdAt sont pris en charge dans le
candidat MySQL, en plus des contrats historiques ci-dessous. Aucune donnée de profil
ni faux événement de login ajouté. Voir [ANA01](ANA01.md).
