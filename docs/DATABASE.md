> **État courant ANA02 :** runtime MySQL 8.4.13 uniquement, candidat local 2.0.0. Voir [ANA02](ANA02.md) et le README pour les commandes actuelles, la sécurité JWT obligatoire et les preuves. Les passages SQLite et résultats datés ci-dessous sont historiques et ne décrivent pas le runtime actif.

# Base SQLite indépendante Analytics

Fichier local par défaut : data/analytics.db, relatif à analytics-service.
Jamais data/catalog.db. Les bases locales et sidecars sont ignorés par Git.
schema.sql est la source exacte du schéma ; il n'effectue aucune suppression.

## Structures

| Structure | Rôle et contraintes |
|---|---|
| received_records | Chaque coordonnée Kafka une seule fois : UNIQUE(topic,partition_number,record_offset), clé id INTEGER PRIMARY KEY |
| business_events | Événement métier unique : event_id TEXT PRIMARY KEY, FK vers la réception acceptée, fingerprint SHA-256 |
| price_history | Un point maximum par event_id, FK business_events, product_id indexé |
| event_type_counts | Vue GROUP BY des événements métier, pas compteur incrémental séparé |
| receipt_status_counts | Vue des réceptions par statut |

received_records conserve clé, texte brut nullable, reçu UTC, statut, raison et
event_id éventuel. Les quatre statuts autorisés sont ACCEPTED/DUPLICATE/LEGACY_DEMO/REJECTED.
business_events conserve type (CHECK trois valeurs), date métier, aggregate_id,
payload canonique complet et empreinte. Un conflit UUID/contenu n'écrase jamais
l'événement initial. Les champs inconnus du contrat sont ignorés lors du calcul
normalisé ; les prix sont normalisés sans changer leur valeur numérique.

price_history conserve prix avant/après en TEXT décimal, nullable aux frontières
création/suppression. Cela évite l'arrondi SQLite REAL ; l'API sérialise BigDecimal
en nombre JSON. La précision déjà perdue dans Catalog REAL n'est pas restaurée.

La connexion principale active les clés étrangères et un pool maximum de 1.
Les opérations de traitement sont transactionnelles ; réception, événement et
prix sont annulés ensemble si l'un des INSERT échoue. Ce choix privilégie la
cohérence d'un service pédagogique local plutôt que le débit de nombreuses partitions.

## Vérifier sans modifier

Depuis analytics-service, Python est facultatif mais disponible sur le poste :

```powershell
@'
import sqlite3
db=sqlite3.connect('file:data/analytics.db?mode=ro',uri=True)
print(db.execute('PRAGMA integrity_check').fetchall())
print(db.execute('SELECT status,count(*) FROM received_records GROUP BY status').fetchall())
print(db.execute('SELECT * FROM event_type_counts').fetchall())
db.close()
'@ | python -
```

Au contrôle initial : intégrité ok, cinq LEGACY_DEMO et zéro business_events.
Ne pas exécuter INSERT/DELETE pour « corriger » les chiffres ; les projections
isolées de replay permettent de reconstruire sans altérer la projection principale.
