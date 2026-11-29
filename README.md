# Projet NoSQL — Sujet 8 : Détection de fraude bancaire
**Persistance Polyglotte : MongoDB • Neo4j • Redis**

Ce projet met en œuvre un système complet de **détection de fraude bancaire** reposant sur une architecture de **persistance polyglotte** déployée avec **Docker Compose**. Il combine trois moteurs NoSQL complémentaires afin de stocker un référentiel bancaire réaliste à fort volume (+6 000 transactions), détecter des **cycles de blanchiment (carrousels)** par traversée de graphe, surveiller en **temps réel la cadence d'opérations par minute** et calculer un **score de risque global par compte** (fonctionnalité avancée).

---

## 1. Justification du choix de chaque base & Théorème CAP

Aucune base de données unique ne peut répondre efficacement à la fois au stockage de dossiers métiers riches, à la détection de cycles profonds dans un réseau de virements et au comptage glissant sous la milliseconde.

| Base de données | Modèle NoSQL | Rôle dans le Sujet 8 | Justification technique & Compromis CAP |
| :--- | :--- | :--- | :--- |
| **MongoDB 7** | **Orientée Documents** (BSON) | Référentiel des `clients`, `accounts` et historique complet des `transactions`. | **Pourquoi ce choix :** Les profils clients (KYC, coordonnées), les comptes et les métadonnées de transactions ont une structure riche et évolutive. Les index composés et le pipeline d'agrégation (`$group`, `$lookup`) permettent d'analyser rapidement les volumes financiers.<br>**Théorème CAP → `CP` (Cohérence + Tolérance au partitionnement) :** En configuration *Replica Set* standard, toutes les écritures passent par le nœud primaire. Dans un contexte bancaire, la **cohérence forte** des soldes et de l'historique transactionnel prime sur la disponibilité immédiate en cas de coupure réseau. |
| **Neo4j 5** | **Orientée Graphes** (Graphe de propriétés / Cypher) | Topologie orientée des virements `(:Account)-[:TRANSFERRED]->(:Account)`. | **Pourquoi ce choix :** Repérer un cycle de blanchiment (`A → B → C → D → A`) dans une base relationnelle ou documentaire exige des jointures récursives coûteuses dont la complexité explose avec la profondeur. Grâce à l'*adjacence sans index* (*index-free adjacency*), Neo4j parcourt des chemins de longueur variable (`*3..4`) en quelques millisecondes avec **Cypher**.<br>**Théorème CAP → `CA` (instance unique) / `CP` (en cluster Raft Causal Clustering) :** Garantit des transactions **ACID** sur la topologie du graphe afin d'éviter toute arête orpheline ou fausse boucle lors d'analyses anti-fraude. |
| **Redis 7** | **Clé-Valeur en mémoire** (Structures atomiques RAM) | Compteur glissant du nombre d'opérations par compte sur les **60 dernières secondes** + cache des scores de risque. | **Pourquoi ce choix :** À chaque virement initié, le système doit vérifier instantanément (`< 1 ms`) si le compte dépasse le seuil maximal d'opérations par minute. Les *Sorted Sets* (`ZADD`, `ZREMRANGEBYSCORE`, `ZCARD`) associés à une expiration automatique (`EXPIRE`) offrent une fenêtre glissante exacte sans balayer le disque.<br>**Théorème CAP → `AP` (Disponibilité + Tolérance au partitionnement en réplication asynchrone) :** Le contrôle de vélocité temps réel privilégie une **disponibilité maximale** et une latence minimale afin de ne jamais ralentir le flux de paiement tout en levant immédiatement les alertes. |

---

## 2. Architecture & Communication entre les bases

L'orchestration est assurée par la couche applicative Python ([src/fraud_service.py](src/fraud_service.py)) qui coordonne les échanges de données entre les trois bases lors de chaque virement et lors de l'évaluation du risque :

```mermaid
flowchart TD
    Client["Virement bancaire entrant<br/>(from_iban, to_iban, amount, channel)"] --> App["Service Python d'Orchestration<br/>(FraudDetectionService)"]

    App -->|"1. Persiste le document transaction<br/>& met à jour les soldes → génère tx_id"| Mongo[("MongoDB<br/>clients, accounts, transactions")]
    App -->|"2. Envoie (from_iban, tx_id, ts_epoch)<br/>Fenêtre glissante 60s (ZSET)"| Redis[("Redis<br/>fraud:ops:{iban}<br/>fraud:alerts:velocity")]
    App -->|"3. Envoie (from_iban, to_iban, tx_id, amount, ts_epoch)<br/>Crée l'arête [:TRANSFERRED]"| Neo4j[("Neo4j<br/>(:Account)-[:TRANSFERRED]->(:Account)")]

    Neo4j -->|"IBAN impliqués dans des cycles<br/>& comptes mules"| Risk["Calculateur de Score de Risque<br/>(Bonus : 0 à 100 pts)"]
    Redis -->|"IBAN ayant dépassé<br/>> 5 opérations / minute"| Risk
    Mongo -->|"IBAN ayant émis des<br/>virements >= 5 000 €"| Risk

    Risk -->|"Sauvegarde risk_score & risk_level"| Mongo
    Risk -->|"Cache le classement ZSET fraud:risk_scores"| Redis
```

### Quelles données passent d'une base à l'autre ?
1. **Transaction → MongoDB → Identifiant pivot `iban` & `tx_id`** :
   L'IBAN (`FR76...`) et le `tx_id` servent de **clés de corrélation communes** entre les trois bases. MongoDB enregistre d'abord le document complet de la transaction et met à jour les soldes des comptes.
2. **MongoDB / Application → Redis (Contrôle temps réel sur 60 secondes)** :
   Seules les métadonnées minimales nécessaires au calcul de cadence (`from_iban`, `tx_id`, `ts_epoch`, `amount`) sont transmises à Redis. Redis insère `tx_id` dans `fraud:ops:{from_iban}`, élimine les opérations vieilles de plus de 60 secondes et retourne le compteur instantané. Si `compteur > 5 op/min`, l'IBAN est inscrit dans `fraud:alerts:velocity`.
3. **MongoDB / Application → Neo4j (Construction du graphe)** :
   Les identifiants des deux comptes (`from_iban`, `to_iban`), le `tx_id`, le `amount` et l'horodatage `ts_epoch` sont envoyés à Neo4j pour créer la relation orientée `[:TRANSFERRED]`, sans alourdir le graphe avec les données KYC ou postales stockées dans MongoDB.
4. **Neo4j + Redis + MongoDB → MongoDB & Redis (Score de risque consolidé)** :
   Le moteur de scoring interroge **Neo4j** (liste des `iban` en cycle ou mules), **Redis** (liste des `iban` en dépassement de cadence/minute) et **MongoDB** (liste des `iban` à virements unitaires `>= 5 000 €`), calcule un `risk_score` sur 100, puis met à jour la fiche du compte dans **MongoDB** (`accounts.risk_score`) et publie le classement temps réel dans **Redis** (`fraud:risk_scores`).

---

## 3. Jeu de données réaliste à fort volume

Le générateur ([src/generator.py](src/generator.py)) crée automatiquement un environnement bancaire réaliste de plus de **7 300 enregistrements** :
- **500 clients** (`clients` dans MongoDB) : identité française réaliste, email, téléphone, ville, profession, statut KYC.
- **800 comptes bancaires** (`accounts` dans MongoDB + nœuds `:Account` dans Neo4j) : IBAN français à 27 caractères, type (`Courant`, `Épargne`, `Professionnel`), solde, devise.
- **+6 040 transactions** (`transactions` dans MongoDB + relations `:TRANSFERRED` dans Neo4j), comprenant :
  - **6 000 virements légitimes** répartis sur les 30 derniers jours (loyers, factures, virements familiaux, épargne).
  - **4 cycles de virements suspects (carrousels de blanchiment)** de longueurs 3 et 4 comptes (`9 800 €`, `14 500 €`, `22 000 €`, `6 800 €`), où chaque intermédiaire retient une légère commission avant de faire revenir les fonds vers l'initiateur en moins d'une heure.
  - **3 rafales d'opérations sur la dernière minute** (7, 8 et 9 virements en quelques secondes, au-dessus du seuil autorisé de **5 opérations/minute**), plus 5 comptes légitimes actifs sur la minute courante (1 à 3 opérations/min).

---

## 4. Requêtes implémentées par base (2+ requêtes par base)

Toutes les requêtes sont exécutées automatiquement par `python demo.py` et détaillées en version native dans [queries/requetes_natives.md](queries/requetes_natives.md).

### A. MongoDB
1. **Requête #1 — Pipeline d'agrégation des plus gros émetteurs** : regroupe les transactions par `from_iban` (`$group`), calcule le nombre d'opérations, la somme et le maximum émis, puis joint (`$lookup`) les collections `accounts` et `clients`.
2. **Requête #2 — Recherche indexée des virements à montant élevé** : extrait les transactions `amount >= 5000 €` triées par montant décroissant via l'index sur `amount`.
3. **Requête #3 — Consultation d'un dossier complet KYC + historique** : reconstitue la vue 360° d'un compte (`accounts` + `clients` + 8 dernières transactions entrantes/sortantes).

### B. Neo4j (Cypher)
1. **Requête #1 — Détection des cycles de virements suspects (Carrousels)** :
   ```cypher
   MATCH path = (start:Account)-[rels:TRANSFERRED*3..4]->(start)
   WHERE ALL(r IN rels WHERE r.amount >= 1000)
     AND ALL(k IN range(0, size(rels) - 2) WHERE rels[k].ts_epoch < rels[k + 1].ts_epoch)
     AND (rels[-1].ts_epoch - rels[0].ts_epoch) <= 86400
     AND ALL(i IN range(0, size(nodes(path)) - 2)
             WHERE ALL(j IN range(i + 1, size(nodes(path)) - 2)
                       WHERE nodes(path)[i].iban <> nodes(path)[j].iban))
   RETURN start.iban, [n IN nodes(path) | n.iban] AS cycle, [r IN rels | r.amount] AS montants
   ```
   *Note : la contrainte chronologique stricte `rels[k].ts_epoch < rels[k+1].ts_epoch` garantit à la fois la vraisemblance métier du blanchiment circulaire et l'absence de doublons par rotation du cycle, en désignant exactement le compte initiateur.*
2. **Requête #2 — Identification des comptes « Mules financières »** : repère les nœuds ayant de multiples virements entrants et sortants (`>= 5 000 €`) avec un ratio `total_sortant / total_entrant` compris entre `0.75` et `1.25` (fonds simplement rebondis).

### C. Redis
1. **Requête #1 — Fenêtre glissante de 60s et signalement des dépassements (`> 5 op/min`)** :
   - À l'écriture : pipeline atomique `ZADD fraud:ops:{iban} <timestamp> <tx_id>`, `ZREMRANGEBYSCORE fraud:ops:{iban} -inf <now-60>`, `ZCARD fraud:ops:{iban}`, `EXPIRE`.
   - À la lecture : `SMEMBERS fraud:alerts:velocity` + `HGETALL fraud:alert_detail:{iban}` pour lister les comptes signalés et leur pic d'opérations/minute.
2. **Requête #2 — Classement temps réel des comptes les plus actifs sur la dernière minute** :
   - `ZREVRANGE fraud:velocity:last_min 0 9 WITHSCORES` comparant en direct les comptes en alerte et les comptes à activité normale.

---

## 5. Fonctionnalité avancée (Bonus) : Score de risque par compte

Chaque compte reçoit un **score de risque explicable sur 100 points** calculé en croisant les trois bases :

| Signal de fraude détecté | Base source | Points attribués |
| :--- | :--- | :---: |
| Participation à un **cycle de virements suspect** | **Neo4j** | **+45 pts** |
| Dépassement du **nombre d'opérations par minute** (`> 5/min`) | **Redis** | **+30 pts** |
| Émission d'au moins un **virement unitaire élevé** (`>= 5 000 €`) | **MongoDB** | **+15 pts** |
| Comportement de transit rapide (**Mule financière**) | **Neo4j** | **+10 pts** |

Classification automatique :
- `0 – 19` : **FAIBLE**
- `20 – 44` : **MODÉRÉ**
- `45 – 74` : **ÉLEVÉ**
- `75 – 100` : **CRITIQUE** (ex. un compte cumulant carrousel Neo4j + rafale Redis + gros montant atteint **90 à 100/100**).

---

## 6. Installation et Exécution rapide

### Étape 1 — Lancer les 3 bases NoSQL avec Docker Compose
```powershell
docker compose up -d
```
Vérifier que les conteneurs `fraud_mongodb`, `fraud_neo4j` et `fraud_redis` sont actifs :
```powershell
docker compose ps
```

### Étape 2 — Installer l'environnement Python
```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
```

### Étape 3 — Lancer la démonstration complète (Chargement + Requêtes + Bonus)
```powershell
.\.venv\Scripts\python demo.py
```

### Étape 4 (Optionnel) — Menu interactif CLI ou Tableau de bord Web
- **Menu interactif en terminal** (simulation de rafales et de cycles en direct) :
  ```powershell
  .\.venv\Scripts\python cli.py
  ```
- **Tableau de bord Web interactif** (`http://127.0.0.1:8000`) :
  ```powershell
  .\.venv\Scripts\python app.py
  ```
- **Interface graphique Neo4j Browser** : `http://localhost:7474` (`neo4j` / `fraudpassword123`)

---

## 7. Structure du projet

```text
projet BD/
├── docker-compose.yml          # Déploiement MongoDB 7, Neo4j 5 et Redis 7
├── requirements.txt            # Dépendances Python (pymongo, neo4j, redis, faker, rich, fastapi)
├── demo.py                     # Script automatisé complet (chargement + requêtes + bonus)
├── cli.py                      # Menu interactif pour tester les fraudes en soutenance
├── app.py                      # Tableau de bord Web FastAPI (http://127.0.0.1:8000)
├── queries/
│   └── requetes_natives.md     # Requêtes prêtes à copier pour mongosh, Cypher et redis-cli
└── src/
    ├── config.py               # Paramètres de connexion, seuils et pondérations du score
    ├── db.py                   # Connexions, index MongoDB et contraintes Neo4j
    ├── generator.py            # Générateur réaliste (500 clients, 800 comptes, +6 000 tx)
    └── fraud_service.py        # Orchestration inter-bases, requêtes et calcul du score de risque
```
