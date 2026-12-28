# SoukLive · Projet Big Data 3AINFO

Des paiements fictifs dans six villes tunisiennes. À quelle ville faut-il prêter attention quand le taux de refus grimpe ? Les montants JSON sont exprimés en millimes. Les heures sont en UTC.

## Voir le résultat immédiatement

Ouvrir **SoukLive.html** dans un navigateur. Cette page autonome contient les données de l’API au moment du test. Sélectionner **Flux**, puis **Refus (%)** et **Sfax**. Le pic de 14 h 36 correspond à 240 refus injectés. Le mode **Cumul** agrège novembre et la dernière heure observée. La page hors ligne ne se rafraîchit pas. Le rapport est dans le dossier docs.

## Lancer la plateforme

Utiliser Docker avec Compose v2 sur Linux x86-64 ou Docker Desktop en mode conteneurs Linux. Prévoir de préférence 4 cœurs, 12 Go de RAM alloués à Docker et 20 Go de disque libres. Internet est nécessaire au premier build (archives Apache, images, PyPI, Maven Central). Le dossier data contient déjà l’historique compressé. Aucune clé ni installation locale de Spark ne sont nécessaires.

Depuis le répertoire décompressé contenant compose.yaml, lancer

```bash
docker compose config -q
docker compose up -d --build
docker compose ps -a
docker compose logs -f batch stream
```

Laisser le premier build et les contrôles de santé se terminer. Le chargement initial peut prendre plusieurs minutes. Le service batch doit finir avec le code 0. Le producteur démarre ensuite. Attendre une ligne PUBLISHED live, puis quitter les journaux avec Ctrl+C. Ouvrir [le tableau de bord](http://localhost:8080). Les données sont accessibles dans [l’API](http://localhost:8080/api), [HDFS](http://localhost:9870) et [Spark Streaming](http://localhost:4040). L’interface peut indiquer une attente pendant la première publication.

### Démonstration et contrôle automatisé

Sur l’hôte, Python 3.10 ou plus récent suffit, sans paquet supplémentaire.

```bash
python3 tests/smoke.py
```

Cette commande vérifie les 180 groupes par lecture indépendante de l’archive, envoie un doublon et un rejet, puis provoque un incident à Sfax. Les messages de test restent dans le flux de démonstration. Pour provoquer seulement l’incident pendant la soutenance, lancer

```bash
docker compose exec -T producer python app/source.py incident
```

Afficher Flux et sélectionner Sfax. Une alerte apparaît dès qu’une minute compte au moins 30 tentatives dont au moins 20 % de refus. Attendre la publication du micro-lot. Les paiements ordinaires continuent, donc le pourcentage varie. Le débit nominal est de 12 événements/s hors temps d’acquittement. La cible de 15 s peut être dépassée.

### Inspection et reprise

```bash
docker compose exec -T namenode hdfs dfs -ls /raw
docker compose exec -T namenode hdfs dfs -ls /warehouse
docker compose exec -T namenode hdfs dfs -ls /checkpoints/payments/commits
docker compose exec -T cassandra cqlsh -e "SELECT scope FROM souk.views_kpi;"
docker compose exec -T postgres psql -U hive -d postgres -c 'SELECT "TBL_NAME" FROM "TBLS";'
docker compose restart stream
docker compose logs --tail 30 stream
```

Le prochain lot reprend les offsets du checkpoint HDFS. Le nombre de messages augmente sans compter à nouveau les anciens identifiants. Le journal Kafka, les blocs HDFS, les métadonnées et Cassandra sont persistants. Ne pas réinitialiser le topic séparément des offsets et des tables. Pour arrêter en conservant les volumes, utiliser `docker compose down`. Pour relancer, utiliser `docker compose up -d`. Le batch remplace ses tables et ne modifie pas les tables live.

### Vérifier sans Docker

```bash
python3 tests/audit.py docs/resultats.json
python3 tests/audit.py docs/reprise.json
python3 tests/export.py
```

Le premier test vérifie l’empreinte SHA-256 des 140 044 159 octets décompressés, les compteurs, les montants et les alertes. Pour recréer la source à côté de l’archive livrée, utiliser `python3 app/source.py batch --output novembre.jsonl`. La graine est 2026. Le flux utilise des UUID et change à chaque exécution.

## Organisation

- **app/source.py** simule le fichier et le producteur Kafka KRaft. Les espaces d’identifiants B- et L- sont disjoints.
- **app/pipeline.py** charge HDFS, construit les tables Iceberg via Hive Metastore et traite Kafka avec Structured Streaming. Le mode once sert à consommer le retard disponible puis à quitter.
- **app/store.py** publie deux lignes Cassandra. **app/server.py** sert le JSON et la page locale. Le navigateur interroge l’API toutes les cinq secondes.
- **infra/** configure HDFS, Hive et les connecteurs. Les images hadoop, hive et app sont des cibles du même Dockerfile.
- **docs/** regroupe rapport, scénario oral, réponses de l’API et extraits des journaux de mesure.

## Périmètre de validation et dépannage

Les services ont été lancés directement sous Linux, Java 11 et Python 3.12. Le fichier Compose a passé la validation de configuration v2.35.1. Le démon Docker était absent du banc de test. Le montage des volumes, les images et les conditions de démarrage conteneurisées restent à confirmer avec le test smoke sur la machine de soutenance. L’image applicative utilise Python 3.11.

En cas de blocage, inspecter `docker compose ps -a` et `docker compose logs --tail 80 nom-service`. Pour une sortie 137, augmenter la mémoire Docker. Si Hive attend, vérifier le DataNode avec `docker compose exec namenode hdfs dfsadmin -report`. Si un téléchargement échoue, vérifier l’accès aux dépôts puis relancer le build. Si le port 8080 est occupé, modifier uniquement le port hôte dans compose.yaml et l’URL du test.

Cette maquette s’utilise sur une machine de démonstration. Les accès internes sont en clair, les secrets sont fictifs et la réplication vaut 1. Spark travaille en mode local[3], sans YARN. Les rejeux sont idempotents pour les identifiants immuables. La refonte complète de Gold live et l’accumulation des instantanés Iceberg limitent la durée d’exploitation. Les écritures dans Iceberg et Cassandra ne constituent pas une transaction distribuée.
