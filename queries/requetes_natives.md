# Catalogue des Requêtes Natives par Base (Sujet 8)

Ce fichier regroupe les **requêtes natives prêtes à exécuter** directement dans chaque outil (`mongosh`, **Neo4j Browser**, et `redis-cli`) pour illustrer les exigences du sujet lors de la soutenance.

---

## 1. MongoDB (`mongosh`)

Connexion au conteneur :
```bash
docker exec -it fraud_mongodb mongosh bank_fraud_db
```

### Requête MongoDB #1 — Agrégation des plus gros comptes émetteurs (`$group` + `$lookup` + `$sort`)
Identifie les comptes ayant émis le plus fort volume financier cumulé, enrichis avec le titulaire et la ville du client :
```javascript
db.transactions.aggregate([
  {
    $group: {
      _id: "$from_iban",
      nb_virements: { $sum: 1 },
      total_emis: { $sum: "$amount" },
      montant_max: { $max: "$amount" }
    }
  },
  { $sort: { total_emis: -1 } },
  { $limit: 10 },
  {
    $lookup: {
      from: "accounts",
      localField: "_id",
      foreignField: "iban",
      as: "compte"
    }
  },
  { $unwind: "$compte" },
  {
    $project: {
      _id: 0,
      iban: "$_id",
      titulaire: "$compte.holder_name",
      type_compte: "$compte.account_type",
      nb_virements: 1,
      total_emis: { $round: ["$total_emis", 2] },
      montant_max: 1,
      risk_score: "$compte.risk_score",
      risk_level: "$compte.risk_level"
    }
  }
]);
```

### Requête MongoDB #2 — Recherche indexée des virements suspects de montant élevé (`>= 5 000 €`)
```javascript
db.transactions.find(
  { amount: { $gte: 5000 } },
  { _id: 0, tx_id: 1, from_iban: 1, to_iban: 1, amount: 1, channel: 1, timestamp: 1 }
).sort({ amount: -1 }).limit(10);
```

### Requête MongoDB #3 — Répartition des comptes par niveau de risque (Fonctionnalité avancée)
```javascript
db.accounts.aggregate([
  {
    $group: {
      _id: "$risk_level",
      nombre_comptes: { $sum: 1 },
      score_moyen: { $avg: "$risk_score" }
    }
  },
  { $sort: { score_moyen: -1 } }
]);
```

---

## 2. Neo4j — Langage Cypher (`http://localhost:7474`)

Identifiants : `neo4j` / `fraudpassword123` (ou en ligne de commande : `docker exec -it fraud_neo4j cypher-shell -u neo4j -p fraudpassword123`).

### Requête Neo4j #1 — Retrouver les cycles de virements suspects (Carrousels de 3 à 4 comptes)
Détecte les boucles chronologiques `A -> B -> C -> A` (ou `A -> B -> C -> D -> A`) réalisées en moins de 24h avec des montants `>= 1 000 €` :
```cypher
MATCH path = (start:Account)-[rels:TRANSFERRED*3..4]->(start)
WHERE ALL(r IN rels WHERE r.amount >= 1000)
  AND ALL(k IN range(0, size(rels) - 2) WHERE rels[k].ts_epoch < rels[k + 1].ts_epoch)
  AND (rels[-1].ts_epoch - rels[0].ts_epoch) <= 86400
  AND ALL(i IN range(0, size(nodes(path)) - 2)
          WHERE ALL(j IN range(i + 1, size(nodes(path)) - 2)
                    WHERE nodes(path)[i].iban <> nodes(path)[j].iban))
RETURN
  start.iban AS initiateur_iban,
  start.holder_name AS titulaire,
  size(rels) AS taille_cycle,
  [n IN nodes(path) | n.iban] AS chaine_comptes,
  [r IN rels | r.amount] AS montants_successifs,
  round((rels[-1].ts_epoch - rels[0].ts_epoch) / 60.0, 1) AS duree_minutes
ORDER BY rels[0].amount DESC;
```

> **Astuce visuelle dans Neo4j Browser** : Pour afficher directement le graphe interactif des cycles sous forme de bulles et de flèches, remplacez le bloc `RETURN ...` par `RETURN path;` !

### Requête Neo4j #2 — Détecter les comptes « Mules financières » (transit rapide entrée ≈ sortie)
Repère les comptes intermédiaires qui reçoivent des sommes élevées (`>= 5 000 €`) et en réexpédient entre 75 % et 125 % :
```cypher
MATCH (src:Account)-[r_in:TRANSFERRED]->(m:Account)
WITH m, count(r_in) AS nb_entrees, sum(r_in.amount) AS total_recu
WHERE nb_entrees >= 2 AND total_recu >= 5000
MATCH (m)-[r_out:TRANSFERRED]->(dst:Account)
WITH m, nb_entrees, total_recu, count(r_out) AS nb_sorties, sum(r_out.amount) AS total_emis
WHERE nb_sorties >= 2
  AND (total_emis / total_recu) >= 0.75
  AND (total_emis / total_recu) <= 1.25
RETURN
  m.iban AS compte_mule,
  m.holder_name AS titulaire,
  nb_entrees,
  nb_sorties,
  round(total_recu, 2) AS total_recu,
  round(total_emis, 2) AS total_emis,
  round(total_emis / total_recu, 3) AS ratio_transit
ORDER BY total_emis DESC
LIMIT 10;
```

---

## 3. Redis (`redis-cli`)

Connexion au conteneur :
```bash
docker exec -it fraud_redis redis-cli
```

### Requête Redis #1 — Lister les comptes ayant dépassé le seuil d'opérations par minute (`> 5 op/min`)
```redis
SMEMBERS fraud:alerts:velocity
```
Puis inspecter le détail de l'alerte d'un compte signalé (ex. `FR7630004010071000000025982`) :
```redis
HGETALL fraud:alert_detail:FR7630004010071000000025982
```

### Requête Redis #2 — Compter et lister les opérations sur la fenêtre glissante de 60 secondes (`ZCARD` / `ZRANGE`)
```redis
ZREVRANGE fraud:velocity:last_min 0 9 WITHSCORES
ZCARD fraud:ops:FR7630004010071000000025982
ZRANGE fraud:ops:FR7630004010071000000025982 0 -1 WITHSCORES
```

### Requête Redis #3 — Consulter le Top 10 des scores de risque mis en cache (Bonus)
```redis
ZREVRANGE fraud:risk_scores 0 9 WITHSCORES
```
