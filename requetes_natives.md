# Requêtes natives à montrer au professeur (Optionnel)

Si le professeur demande d'exécuter une requête directement dans l'outil natif de chaque base (sans passer par Python), voici les commandes exactes à copier-coller.

---

## 1. MongoDB (`mongosh`)

Ouvrir le terminal MongoDB :
```powershell
docker exec -it fraud_mongodb mongosh banque_db
```

**Requête 1 — Voir les virements suspects de gros montant (`>= 5 000 €`) :**
```javascript
db.transactions.find({ montant: { $gte: 5000 } }, { _id: 0 }).sort({ montant: -1 });
```

**Requête 2 — Top 5 des comptes qui ont envoyé le plus d'argent :**
```javascript
db.transactions.aggregate([
  { $group: { _id: "$compte_source", nb_virements: { $sum: 1 }, total_envoye: { $sum: "$montant" } } },
  { $sort: { total_envoye: -1 } },
  { $limit: 5 }
]);
```

---

## 2. Neo4j — Interface visuelle (`http://localhost:7474`)

Connexion : utilisateur `neo4j`, mot de passe `password123`.

**Requête 1 — Afficher visuellement les cycles de virements suspects (bulles et flèches) :**
```cypher
MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
WHERE ALL(r IN v WHERE r.montant >= 3000)
  AND ALL(n IN nodes(cycle)[1..-1] WHERE a.compte_id < n.compte_id)
RETURN cycle;
```

**Requête 2 — Top 5 des comptes ayant le plus de relations de virement :**
```cypher
MATCH (c:Compte)-[v:VIREMENT]-()
RETURN c.compte_id AS compte, c.titulaire AS titulaire, count(v) AS nb_virements
ORDER BY nb_virements DESC
LIMIT 5;
```

---

## 3. Redis (`redis-cli`)

Ouvrir le terminal Redis :
```powershell
docker exec -it fraud_redis redis-cli
```

**Requête 1 — Voir les comptes signalés (> 5 opérations/minute) :**
```redis
SMEMBERS alertes_minute
```

**Requête 2 — Voir les compteurs de la minute en cours et le temps restant avant expiration (TTL) :**
```redis
KEYS ops_minute:*
GET ops_minute:CPT-001
TTL ops_minute:CPT-001
```

**Bonus — Voir le classement des comptes à risque :**
```redis
ZREVRANGE classement_risque 0 10 WITHSCORES
```
