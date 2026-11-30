"""
ÉTAPE 3 (BONUS) : Calcul d'un score de risque simple par compte (sur 100 points).
Combine les résultats des 3 bases NoSQL :
  - +50 points si le compte participe à un cycle de virements (Neo4j)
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

# 1. Récupérer depuis NEO4J les comptes impliqués dans un cycle suspect (+50 pts)
comptes_en_cycle = set()
with neo4j_driver.session() as session:
    res = session.run("""
        MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
        WHERE ALL(r IN v WHERE r.montant >= 3000)
        UNWIND nodes(cycle) AS n
        RETURN DISTINCT n.compte_id AS compte_id
    """)
    for record in res:
        comptes_en_cycle.add(record["compte_id"])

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

    if cid in comptes_en_cycle:
        score += 50
        raisons.append("Cycle suspect (Neo4j +50)")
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

print("\n" + "=" * 78)
print("CLASSEMENT DES COMPTES À RISQUE (Croisement Neo4j + Redis + MongoDB)")
print("=" * 78)
for cid, titulaire, score, raisons in resultats:
    niveau = "CRITIQUE" if score >= 80 else ("ÉLEVÉ" if score >= 50 else "MODÉRÉ")
    detail = " + ".join(raisons)
    print(f"  {cid} | {titulaire:<22} | Score : {score:>3}/100 [{niveau:<8}] | {detail}")

mongo_client.close()
neo4j_driver.close()
r.close()
