"""
ÉTAPE 3 (BONUS) : Calcul d'un score de risque simple par compte.
Combine les résultats des 3 bases NoSQL :
  - +50 points PAR cycle de virements auquel le compte participe (Neo4j)
  - +30 points si le compte a dépassé 5 opérations/minute (Redis)
  - +20 points si le compte a émis un gros virement >= 5 000 € (MongoDB)
"""

from pymongo import MongoClient
from neo4j import GraphDatabase
import redis

mongo_client = MongoClient("mongodb://localhost:27017")
db = mongo_client["banque_db"]
neo4j_driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", "password123"))
r = redis.Redis(host="localhost", port=6379, decode_responses=True)

# 1. Compter depuis NEO4J le nombre de cycles suspects distincts par compte (+50 pts / cycle)
nb_cycles_par_compte = {}
with neo4j_driver.session() as session:
    res = session.run("""
        MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
        WHERE ALL(rel IN v WHERE rel.montant >= 3000)
          AND ALL(n IN nodes(cycle)[1..-1] WHERE a.compte_id < n.compte_id)
        RETURN [n IN nodes(cycle) | n.compte_id] AS circuit,
               [rel IN v | rel.tx_id] AS tx_ids
        ORDER BY tx_ids[0], tx_ids[1], tx_ids[2]
    """)
    tx_utilisees = set()
    for rec in res:
        tids = rec["tx_ids"]
        comptes_cycle = rec["circuit"][:-1]
        if not any(t in tx_utilisees for t in tids) and len(set(comptes_cycle)) == len(tids):
            tx_utilisees.update(tids)
            for cid in comptes_cycle:
                nb_cycles_par_compte[cid] = nb_cycles_par_compte.get(cid, 0) + 1

# 2. Récupérer depuis REDIS les comptes qui ont dépassé la cadence par minute (+30 pts)
comptes_rafale_redis = set(r.smembers("alertes_minute"))

# 3. Récupérer depuis MONGODB les comptes ayant fait un virement >= 5 000 € (+20 pts)
comptes_gros_montant = set(
    db.transactions.distinct("compte_source", {"montant": {"$gte": 5000}})
)

# 4. Calculer et enregistrer le score de chaque compte dans MongoDB et Redis
r.delete("classement_risque")
resultats = []

for compte in db.comptes.find():
    cid = compte["compte_id"]
    score = 0
    raisons = []

    nb_cyc = nb_cycles_par_compte.get(cid, 0)
    if nb_cyc > 0:
        pts_cyc = 50 * nb_cyc
        score += pts_cyc
        raisons.append(f"{nb_cyc} cycle(s) Neo4j (+{pts_cyc})")

    if cid in comptes_rafale_redis:
        score += 30
        raisons.append("Rafale >5 op/min (Redis +30)")

    if cid in comptes_gros_montant:
        score += 20
        raisons.append("Virement >=5000€ (MongoDB +20)")

    # Sauvegarde du score dans MongoDB
    db.comptes.update_one(
        {"compte_id": cid},
        {"$set": {"score_risque": score, "raisons_risque": raisons}}
    )

    # Mise en cache dans un Sorted Set Redis si le score > 0
    if score > 0:
        r.zadd("classement_risque", {cid: score})
        resultats.append((cid, compte["titulaire"], score, raisons))

# Affichage du classement des comptes à risque
resultats.sort(key=lambda x: x[2], reverse=True)

print("\n" + "=" * 82)
print("CLASSEMENT DES COMPTES À RISQUE (Croisement Neo4j + Redis + MongoDB)")
print("=" * 82)
for cid, titulaire, score, raisons in resultats:
    niveau = "CRITIQUE" if score >= 80 else ("ÉLEVÉ" if score >= 50 else "MODÉRÉ")
    detail = " + ".join(raisons)
    print(f"  {cid} | {titulaire:<22} | Score : {score:>3} pts [{niveau:<8}] | {detail}")

mongo_client.close()
neo4j_driver.close()
r.close()
