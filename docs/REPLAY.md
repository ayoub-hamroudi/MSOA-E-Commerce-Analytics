> **État courant ANA02 :** runtime MySQL 8.4.13 uniquement, candidat local 2.0.0. Voir [ANA02](ANA02.md) et le README pour les commandes actuelles, la sécurité JWT obligatoire et les preuves. Les passages SQLite et résultats datés ci-dessous sont historiques et ne décrivent pas le runtime actif.

# Replay historique isolé

## Règles

- Ne jamais réinitialiser catalog-replay-01 ni le groupe principal catalog-analytics-v1.
- Choisir un **nouveau groupe** et un **nouveau fichier SQLite** pour chaque nouvelle projection.
- auto-offset-reset=earliest ne s'applique que si le groupe ne possède pas d'offset
  valide ; changer la base seule ne fait pas revenir un groupe existant au début.
- Une relecture ne retrouve que les messages encore retenus : sept jours configurés
  sur le broker existant, sauf surcharge topic et limites de segments/nettoyage.
- La projection principale et un replay sont des processus distincts ; ne pas les
  faire écrire simultanément dans la même base.

## Procédure Windows reproductible

Depuis analytics-service, le broker étant déjà actif :

```powershell
$runId = [Guid]::NewGuid().ToString()
$replayGroup = 'catalog-analytics-replay-' + $runId
$replayDb = Join-Path (Join-Path (Get-Location).Path 'data') ('replay-' + $runId + '.db')
if (Test-Path -LiteralPath $replayDb) { throw 'La projection de replay doit etre nouvelle' }
if (Get-NetTCPConnection -State Listen -LocalPort 18087 -ErrorAction SilentlyContinue) { throw 'Port replay 18087 occupe' }
Write-Host "Groupe : $replayGroup"
Write-Host "Base : $replayDb"
java -jar target/analytics-service-0.0.1-SNAPSHOT.jar --server.port=18087 "--spring.datasource.url=jdbc:sqlite:$replayDb" "--spring.kafka.consumer.group-id=$replayGroup" --analytics.topic=catalog-events --spring.kafka.bootstrap-servers=localhost:9092
```

Dans un autre terminal, lire http://127.0.0.1:18087/analytics/stats et
/analytics/invalid-events ; noter les compteurs et vérifier les offsets de ce seul
groupe avec kafka-consumer-groups.sh --describe --group <groupe-affiche>.
Arrêter seulement le processus de replay avec Ctrl+C.

## Démontrer l'absence de double comptage

Conserver la même base replay, arrêter son processus, puis relancer le JAR avec un
**second groupe neuf** et le même chemin de projection, toujours sur 18087. Ce
second groupe relira les messages retenus, sans réinitialiser aucun groupe existant.
La contrainte topic/partition/offset empêche une nouvelle réception des mêmes records.
Pour un message réémis à un autre offset, l'unicité eventId empêche de réappliquer
les effets et une réception DUPLICATE est conservée. Un contenu contradictoire avec
le même UUID est mis en quarantaine EVENT_ID_CONFLICT.

Si aucun nouvel événement n'est apparu entre les lectures, les compteurs métier et
l'historique des prix doivent rester identiques. Si le topic progresse, séparer les
nouveaux offsets des anciens avant comparaison. Ne pas supprimer la projection
principale ou le topic pour obtenir un résultat attendu.

## Reprise après interruption

Reprendre **la même base et le même groupe** après une interruption ordinaire ou
une panne de stockage corrigée. Le commit SQLite précède l'offset Kafka. Un arrêt
entre les deux provoque une relecture idempotente ; pas une transaction distribuée.
Le handler arrête le listener sur une erreur de persistance, sans commit du record
échoué. Après correction, redémarrer le service. Aucune route REST de reset/retry
n'est exposée. Vérifier logs et /analytics/status, puis le lag du groupe.

## Démonstration réellement exécutée

Le test KafkaReplayIntegrationTest du 25 novembre 2026 a utilisé un topic
analytics-it-UUID, deux bases temporaires et trois groupes de test distincts :
1. Consommation initiale de trois événements V1, un doublon, un invalide et un legacy.
2. Redémarrage de la même projection/groupe et traitement d'un nouveau message.
3. Trigger SQLite temporaire simulant une panne d'écriture : listener arrêté et
   offset conservé à 7 ; après retrait du trigger de test et redémarrage, offset 8.
4. Replay complet sur une projection neuve et un autre groupe : huit réceptions,
   cinq événements métier uniques et cinq points de prix.
5. Nouvelle lecture avec un troisième groupe sur cette base replay : toujours
   huit réceptions, cinq événements métier et cinq points de prix.

Ni catalog-events ni catalog-replay-01 ne sont utilisés par ces écritures de test.
Aucun topic/conteneur/volume existant n'a été supprimé. Les produits déjà présents
dans Catalog avant son Producer ne sont pas inventés lors du replay.
