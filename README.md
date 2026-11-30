# Sujet 8 : Détection de fraude bancaire (NoSQL Polyglotte)

Système simple et lisible combinant **MongoDB**, **Neo4j** et **Redis** avec **Docker Compose** pour repérer des virements suspects entre comptes bancaires.

---

## 1. Justification du choix des 3 bases & Théorème CAP

* **MongoDB (Orientée Documents — `CP` : Cohérence + Tolérance au partitionnement)**
  Stocke les fiches complètes `clients`, `comptes` et `transactions`. Le format document (JSON) est idéal pour regrouper toutes les informations d'un client ou d'un virement, et garantit une **forte cohérence (`C`)** sur les soldes bancaires.
* **Neo4j (Orientée Graphes — `CA` en nœud unique / `CP` en cluster)**
  Stocke uniquement les comptes `(:Compte)` et les flèches `[:VIREMENT]`. Contrairement aux jointures lourdes, Neo4j suit directement les flèches en mémoire et retrouve instantanément des **cycles de blanchiment** (`CPT-001 → CPT-002 → CPT-003 → CPT-001`) avec **Cypher**.
* **Redis (Clé-Valeur en mémoire RAM — `AP` : Disponibilité + Tolérance au partitionnement)**
  Compte en temps réel (`< 1 ms`) le nombre d'opérations de chaque compte sur les **60 dernières secondes** grâce à `INCR` et une expiration automatique `EXPIRE 60`. Privilégie la **rapidité et la disponibilité (`A`)** pour ne jamais bloquer le trafic bancaire.

---

## 2. Comment les bases communiquent entre elles ?

L'identifiant du compte (**`compte_id`**, ex. `CPT-001`) sert de **clé commune** entre les trois bases. Lorsqu'un virement a lieu dans [1_charger_donnees.py](1_charger_donnees.py) :

1. **MongoDB** reçoit tout le détail du virement (`tx_id`, `compte_source`, `compte_dest`, `montant`, `motif`, `date`) et met à jour les soldes.
2. **Neo4j** reçoit uniquement `(compte_source, compte_dest, montant)` pour tracer la flèche `[:VIREMENT]` dans le graphe.
3. **Redis** reçoit uniquement `compte_source` pour faire `+1` sur la clé `ops_minute:<compte_id>` (qui s'efface seule après 60s). Si le compteur dépasse **5 opérations/minute**, le compte est ajouté dans `alertes_minute`.
4. **Pour le Bonus ([3_score_risque_bonus.py](3_score_risque_bonus.py))** : le programme récupère les comptes suspects de **Neo4j** (`+50 pts`), de **Redis** (`+30 pts`) et de **MongoDB** (`+20 pts`), puis enregistre le **`score_risque` sur 100** dans MongoDB et le classement dans Redis.

---

## 3. Structure simplifiée du projet (3 scripts faciles à présenter)

```text
projet BD/
├── docker-compose.yml        # Lance MongoDB, Neo4j et Redis
├── requirements.txt          # 4 librairies : pymongo, neo4j, redis, faker
├── 1_charger_donnees.py      # Crée 200 clients, 300 comptes, +5 000 virements, 3 cycles & 2 rafales
├── 2_requetes_et_fraude.py   # Exécute 2 requêtes par base (MongoDB, Cypher, Redis)
├── 3_score_risque_bonus.py   # Calcule le score de risque simple par compte (Bonus)
├── requetes_natives.md       # Commandes à copier dans mongosh, Neo4j Browser et redis-cli
└── run.ps1                   # Lance tout d'un seul coup
```

---

## 4. Comment lancer la démonstration devant le professeur

1. Ouvrir **Docker Desktop**, puis lancer tout avec :
   ```powershell
   .\run.ps1
   ```
2. Ou exécuter étape par étape pour expliquer chaque partie au professeur :
   ```powershell
   docker compose up -d
   .\.venv\Scripts\python.exe 1_charger_donnees.py
   .\.venv\Scripts\python.exe 2_requetes_et_fraude.py
   .\.venv\Scripts\python.exe 3_score_risque_bonus.py
   ```
3. **Bonus visuel très apprécié en soutenance** : ouvrir `http://localhost:7474` (`neo4j` / `password123`) et coller la requête de [requetes_natives.md](requetes_natives.md) pour afficher les **3 cycles de fraude sous forme de graphe visuel** !
