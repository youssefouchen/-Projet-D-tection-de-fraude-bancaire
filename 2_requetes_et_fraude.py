"""
ÉTAPE 2 : Exécution d'au moins 2 requêtes par base (MongoDB, Neo4j, Redis)
et détection des fraudes (cycles de virements Cypher + dépassement par minute Redis).
"""

from pymongo import MongoClient
from neo4j import GraphDatabase
import redis

SEUIL_OPS_PAR_MINUTE = 5

mongo_client = MongoClient("mongodb://localhost:27017")
db = mongo_client["banque_db"]
neo4j_driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", "password123"))
r = redis.Redis(host="localhost", port=6379, decode_responses=True)


# =============================================================================
# 1. MONGODB — 2 REQUÊTES SUR LES DOCUMENTS
# =============================================================================
print("\n" + "=" * 70)
print("1. MONGODB (Clients, Comptes et Transactions)")
print("=" * 70)

# Requête MongoDB #1 : Rechercher les virements unitaires élevés (>= 5 000 €)
print("\n[Requête MongoDB #1] Virements de montant élevé (>= 5 000 €) :")
gros_virements = db.transactions.find({"montant": {"$gte": 5000}}).sort("montant", -1).limit(6)
for tx in gros_virements:
    print(f"  - {tx['tx_id']} : {tx['compte_source']} -> {tx['compte_dest']} | {tx['montant']:,.2f} € ({tx['motif']})")

# Requête MongoDB #2 : Agrégation des 5 comptes qui envoient le plus d'argent
print("\n[Requête MongoDB #2] Top 5 des plus gros comptes émetteurs ($group + $lookup) :")
pipeline = [
    {"$group": {"_id": "$compte_source", "nb_tx": {"$sum": 1}, "total_envoye": {"$sum": "$montant"}}},
    {"$sort": {"total_envoye": -1}},
    {"$limit": 5},
    {"$lookup": {"from": "comptes", "localField": "_id", "foreignField": "compte_id", "as": "infos"}},
    {"$unwind": "$infos"},
]
for ligne in db.transactions.aggregate(pipeline):
    print(
        f"  - {ligne['_id']} ({ligne['infos']['titulaire']}) : "
        f"{ligne['nb_tx']} virements | Total = {ligne['total_envoye']:,.2f} €"
    )


# =============================================================================
# 2. NEO4J (CYPHER) — 2 REQUÊTES SUR LE GRAPHE DES VIREMENTS
# =============================================================================
print("\n" + "=" * 70)
print("2. NEO4J / CYPHER (Graphe des virements entre comptes)")
print("=" * 70)

with neo4j_driver.session() as session:
    # Requête Neo4j #1 : Retrouver les cycles de virements suspects (A -> B -> C -> A)
    print("\n[Requête Neo4j #1] Détection des cycles de virements suspects (Cypher) :")
    cypher_cycles = """
    MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
    WHERE ALL(r IN v WHERE r.montant >= 3000)
      AND ALL(n IN nodes(cycle)[1..-1] WHERE a.compte_id < n.compte_id)
    RETURN [n IN nodes(cycle) | n.compte_id] AS circuit,
           [r IN v | r.montant] AS montants,
           [r IN v | r.tx_id] AS tx_ids
    ORDER BY tx_ids[0], tx_ids[1], tx_ids[2]
    """
    tx_utilisees = set()
    cycles = []
    for rec in session.run(cypher_cycles):
        tids = rec["tx_ids"]
        if not any(t in tx_utilisees for t in tids) and len(set(rec["circuit"][:-1])) == len(tids):
            tx_utilisees.update(tids)
            cycles.append(rec)

    for i, rec in enumerate(cycles, 1):
        chemin = " -> ".join(rec["circuit"])
        montants = " -> ".join(f"{m:,.0f}€" for m in rec["montants"])
        print(f"  Cycle #{i} détecté : {chemin}")
        print(f"             Montants : {montants}")

    # Requête Neo4j #2 : Top 5 des comptes les plus connectés dans le graphe
    print("\n[Requête Neo4j #2] Top 5 des comptes ayant le plus de relations de virement :")
    cypher_activite = """
    MATCH (c:Compte)-[v:VIREMENT]-()
    RETURN c.compte_id AS compte, c.titulaire AS titulaire, count(v) AS nb_virements
    ORDER BY nb_virements DESC
    LIMIT 5
    """
    for rec in session.run(cypher_activite):
        print(f"  - {rec['compte']} ({rec['titulaire']}) : {rec['nb_virements']} relations dans le graphe")


# =============================================================================
# 3. REDIS — 2 REQUÊTES TEMPS RÉEL SUR LA DERNIÈRE MINUTE
# =============================================================================
print("\n" + "=" * 70)
print(f"3. REDIS (Opérations par compte sur la dernière minute — Seuil : {SEUIL_OPS_PAR_MINUTE}/min)")
print("=" * 70)

# Requête Redis #1 : Lister les comptes signalés pour dépassement de cadence (SMEMBERS + HGET)
print("\n[Requête Redis #1] Comptes ayant dépassé la limite d'opérations par minute :")
comptes_suspects = sorted(r.smembers("alertes_minute"))
for cpt in comptes_suspects:
    pic = r.hget("pics_minute", cpt) or "?"
    nb_actuel = r.get(f"ops_minute:{cpt}")
    ttl = r.ttl(f"ops_minute:{cpt}")
    if nb_actuel:
        print(f"  - ALERTE {cpt} : pic = {pic} op/min | En cours : {nb_actuel} op (expire dans {ttl}s)")
    else:
        print(f"  - ALERTE {cpt} : pic enregistré = {pic} op/min (fenêtre de 60s terminée)")

# Requête Redis #2 : Consulter les compteurs actifs en mémoire (KEYS + GET + TTL)
print("\n[Requête Redis #2] État en direct des compteurs de la dernière minute :")
cles_actives = sorted(r.keys("ops_minute:*"))
if not cles_actives:
    print("  (Plus de 60 secondes se sont écoulées depuis le chargement : les clés ont expiré automatiquement !)")
else:
    for cle in cles_actives:
        cpt = cle.split(":")[1]
        nb = int(r.get(cle))
        ttl = r.ttl(cle)
        statut = "DÉPASSEMENT (> 5)" if nb > SEUIL_OPS_PAR_MINUTE else "Normal (<= 5)"
        print(f"  - {cpt} : {nb} op/min | TTL restant = {ttl}s -> {statut}")

mongo_client.close()
neo4j_driver.close()
r.close()
