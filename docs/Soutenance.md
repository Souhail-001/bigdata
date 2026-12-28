# Soutenance · déroulé de 6 minutes

Avant la séance, construire les images, lancer la pile et contrôler les deux publications. Garder la page autonome disponible en cas d’indisponibilité du cluster. Indiquer explicitement quand on présente une capture enregistrée.

**0:00 – 0:40 · Question.** « Sur notre boutique fictive, une baisse des encaissements peut provenir d’une baisse de fréquentation ou de paiements refusés. Comment distinguer les deux et repérer la ville touchée ? » Montrer les tentatives, les paiements réussis et le taux de refus.

**0:40 – 1:35 · Historique.** Sélectionner Historique. Montrer les 140 Mo bruts et la réconciliation des volumes. Comparer les taux de Sfax et Tunis. Préciser que la différence vient du simulateur. Choisir le graphique Refus (%) et filtrer une ville.

**1:35 – 2:40 · Architecture.** Utiliser la figure du rapport, page 2. Suivre un événement depuis le JSON brut jusqu’à Cassandra. Distinguer le contenu des fichiers HDFS et le catalogue de tables dont les métadonnées sont gérées via Hive et PostgreSQL.

**2:40 – 3:45 · Incident.** Ouvrir Flux et lancer dans le dossier du projet

```bash
docker compose exec -T producer python app/source.py incident
```

Pendant le calcul, expliquer les seuils. Après publication, lire le nombre de refus et le dénominateur sur la bannière. Vérifier Sfax et les autres villes avant d’alerter l’équipe paiement. Ne pas attribuer de cause technique à partir d’un seul taux.

**3:45 – 4:45 · Fiabilité.** Lancer `docker compose exec -T producer python tests/replay.py`. Montrer dans le bilan du flux que les rejets et doublons ont augmenté chacun d’une unité. Les événements ordinaires continuent. Sur la capture isolée, les trois entrées ajoutent exactement une vente de 12,500 TND.

**4:45 – 6:00 · Limites et suite.** Montrer Cumul et expliquer les deux périodes. Citer le redémarrage testé et les durées observées. Proposer de recalculer seulement les minutes affectées et de compacter les petits fichiers avant une exploitation prolongée.

## Questions du jury

- **Pourquoi Kafka ?** Le journal absorbe les événements pendant un arrêt du consommateur. Le checkpoint indique les offsets déjà traités.
- **Pourquoi Iceberg ?** Les tables ont des instantanés et prennent en charge MERGE. L’identifiant évite de compter une nouvelle livraison de la même tentative.
- **Pourquoi Cassandra et PostgreSQL ?** Cassandra fournit les deux résultats de lecture. PostgreSQL stocke les métadonnées du catalogue Hive. Les fichiers de paiement restent dans HDFS.
- **Pourquoi ne pas moyenner les taux ?** Une minute avec 1 refus sur 1 et une autre avec 0 sur 99 produisent 1 % au total. La moyenne des taux donnerait 50 %.
- **Est-ce du temps réel strict ?** Les micro-lots visent 15 s et l’interface vérifie toutes les 5 s. Le calcul peut dépasser la période. L’horodatage de publication est donc visible.
- **Comment éviter un recouvrement futur ?** Ici, les sources ont des clés disjointes. Avec une reprise nocturne du flux dans l’historique, il faudrait publier un point de coupure, exclure du flux les clés déjà consolidées et rejouer les événements tardifs.
