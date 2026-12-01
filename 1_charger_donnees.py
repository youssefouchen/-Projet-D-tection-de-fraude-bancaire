"""
ÉTAPE 1 : Génération et chargement des données dans MongoDB, Neo4j et Redis.
Crée 200 clients, 300 comptes et plus de 5 000 transactions réalistes,
avec 3 cycles de virements suspects (Neo4j) et 2 rafales d'opérations/minute (Redis).
"""

from datetime import datetime, timedelta
import random
import time
from faker import Faker
from pymongo import MongoClient
from neo4j import GraphDatabase
from neo4j.exceptions import AuthError
import redis

fake = Faker("fr_FR")
random.seed(42)
Faker.seed(42)

SEUIL_OPS_PAR_MINUTE = 5

# =============================================================================
# 1. CONNEXION AUX 3 BASES NOSQL
# =============================================================================
print("1. Connexion à MongoDB, Neo4j et Redis...")
mongo_client = MongoClient("mongodb://localhost:27017")
db = mongo_client["banque_db"]

neo4j_driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", "password123"))
r = redis.Redis(host="localhost", port=6379, decode_responses=True)

# Attendre que Neo4j ait fini de démarrer (utile juste après `docker compose up -d`)
for tentative in range(45):
    try:
        mongo_client.admin.command("ping")
        neo4j_driver.verify_connectivity()
        r.ping()
        break
    except AuthError:
        raise
    except Exception:
        if tentative == 44:
            raise
        print("   En attente du démarrage des conteneurs Docker...")
        time.sleep(2)

# Nettoyage des bases avant rechargement
db.clients.drop()
db.comptes.drop()
db.transactions.drop()
with neo4j_driver.session() as session:
    session.run("MATCH (n) DETACH DELETE n")
r.flushdb()


# =============================================================================
# FONCTION CENTRALE : Comment un virement circule entre les 3 bases
# =============================================================================
def enregistrer_virement(tx_id, source_id, dest_id, montant, motif, en_direct=False):
    """Enregistre un virement et transmet l'information utile à chaque base."""
    maintenant = datetime.now()

    # A. MongoDB : garde tout le détail et met à jour les soldes
    db.transactions.insert_one({
        "tx_id": tx_id,
        "compte_source": source_id,
        "compte_dest": dest_id,
        "montant": round(montant, 2),
        "motif": motif,
        "date": maintenant,
    })
    db.comptes.update_one({"compte_id": source_id}, {"$inc": {"solde": -round(montant, 2)}})
    db.comptes.update_one({"compte_id": dest_id}, {"$inc": {"solde": round(montant, 2)}})

    # B. Neo4j : ajoute uniquement la flèche (source) -[:VIREMENT]-> (dest)
    with neo4j_driver.session() as s:
        s.run(
            """
            MATCH (a:Compte {compte_id: $src}), (b:Compte {compte_id: $dst})
            CREATE (a)-[:VIREMENT {tx_id: $tx_id, montant: $montant}]->(b)
            """,
            src=source_id, dst=dest_id, tx_id=tx_id, montant=round(montant, 2)
        )

    # C. Redis : compte les opérations du compte sur les 60 dernières secondes
    if en_direct:
        cle_compteur = f"ops_minute:{source_id}"
        nb_ops = r.incr(cle_compteur)
        if nb_ops == 1:
            r.expire(cle_compteur, 60)  # Expire automatiquement après 60 secondes

        if nb_ops > SEUIL_OPS_PAR_MINUTE:
            r.sadd("alertes_minute", source_id)
            # Sauvegarder le record d'opérations/min pour qu'il reste visible même après 60s
            ancien_pic = int(r.hget("pics_minute", source_id) or 0)
            if nb_ops > ancien_pic:
                r.hset("pics_minute", source_id, nb_ops)


# =============================================================================
# 2. CRÉATION DES CLIENTS (200) ET DES COMPTES (300)
# =============================================================================
print("2. Création de 200 clients et 300 comptes bancaires...")
clients = []
for i in range(1, 201):
    clients.append({
        "client_id": f"CLI-{i:03d}",
        "nom": fake.name(),
        "email": fake.email(),
        "ville": fake.city(),
        "profession": fake.job(),
    })
db.clients.insert_many(clients)

comptes = []
types_compte = ["Courant", "Courant", "Épargne", "Professionnel"]
for i in range(1, 301):
    proprietaire = clients[(i - 1) % len(clients)]
    comptes.append({
        "compte_id": f"CPT-{i:03d}",
        "iban": fake.iban(),
        "client_id": proprietaire["client_id"],
        "titulaire": proprietaire["nom"],
        "type": random.choice(types_compte),
        "solde": round(random.uniform(2000, 40000), 2),
        "score_risque": 0,
    })
db.comptes.insert_many(comptes)

# Création des index MongoDB et des nœuds (:Compte) dans Neo4j
db.comptes.create_index("compte_id", unique=True)
db.transactions.create_index("montant")
db.transactions.create_index("compte_source")

with neo4j_driver.session() as session:
    session.run("CREATE CONSTRAINT compte_unique IF NOT EXISTS FOR (c:Compte) REQUIRE c.compte_id IS UNIQUE")
    comptes_neo4j = [{"compte_id": c["compte_id"], "titulaire": c["titulaire"]} for c in comptes]
    session.run(
        "UNWIND $liste AS c CREATE (:Compte {compte_id: c.compte_id, titulaire: c.titulaire})",
        liste=comptes_neo4j
    )


# =============================================================================
# 3. CHARGEMENT DE 5 000 TRANSACTIONS NORMALES (Fort volume)
# =============================================================================
print("3. Génération de 5 000 transactions normales (historique 30 jours)...")
motifs = ["Loyer", "Courses", "Facture énergie", "Remboursement ami", "Épargne", "Salaire"]
ids_normaux = [f"CPT-{i:03d}" for i in range(15, 301)]  # On garde CPT-001 à CPT-014 pour les cas de fraude

virements_normaux = []
for i in range(1, 5001):
    src, dst = random.sample(ids_normaux, 2)
    virements_normaux.append({
        "tx_id": f"TX-{i:05d}",
        "compte_source": src,
        "compte_dest": dst,
        "montant": round(random.uniform(15, 1200), 2),
        "motif": random.choice(motifs),
        "date": datetime.now() - timedelta(days=random.randint(1, 30)),
    })

db.transactions.insert_many(virements_normaux)

with neo4j_driver.session() as session:
    virements_neo4j = [
        {
            "tx_id": t["tx_id"],
            "compte_source": t["compte_source"],
            "compte_dest": t["compte_dest"],
            "montant": t["montant"],
        }
        for t in virements_normaux
    ]
    session.run(
        """
        UNWIND $batch AS t
        MATCH (a:Compte {compte_id: t.compte_source}), (b:Compte {compte_id: t.compte_dest})
        CREATE (a)-[:VIREMENT {tx_id: t.tx_id, montant: t.montant}]->(b)
        """,
        batch=virements_neo4j
    )


# =============================================================================
# 4. INJECTION DE 3 CYCLES DE VIREMENTS SUSPECTS (Blanchiment circulaire)
# =============================================================================
print("4. Injection de 3 cycles de virements suspects...")

# Cycle 1 (3 comptes) : CPT-001 -> CPT-002 -> CPT-003 -> CPT-001
enregistrer_virement("TX-CYC1-1", "CPT-001", "CPT-002", 8500, "Virement suspect cycle 1")
enregistrer_virement("TX-CYC1-2", "CPT-002", "CPT-003", 8300, "Virement suspect cycle 1")
enregistrer_virement("TX-CYC1-3", "CPT-003", "CPT-001", 8100, "Virement suspect cycle 1")

# Cycle 2 (3 comptes) : CPT-004 -> CPT-005 -> CPT-006 -> CPT-004
enregistrer_virement("TX-CYC2-1", "CPT-004", "CPT-005", 12000, "Virement suspect cycle 2")
enregistrer_virement("TX-CYC2-2", "CPT-005", "CPT-006", 11800, "Virement suspect cycle 2")
enregistrer_virement("TX-CYC2-3", "CPT-006", "CPT-004", 11500, "Virement suspect cycle 2")

# Cycle 3 (4 comptes) : CPT-007 -> CPT-008 -> CPT-009 -> CPT-010 -> CPT-007
enregistrer_virement("TX-CYC3-1", "CPT-007", "CPT-008", 15000, "Virement suspect cycle 3")
enregistrer_virement("TX-CYC3-2", "CPT-008", "CPT-009", 14700, "Virement suspect cycle 3")
enregistrer_virement("TX-CYC3-3", "CPT-009", "CPT-010", 14400, "Virement suspect cycle 3")
enregistrer_virement("TX-CYC3-4", "CPT-010", "CPT-007", 14100, "Virement suspect cycle 3")


# =============================================================================
# 5. SIMULATION EN DIRECT SUR LA DERNIÈRE MINUTE (Pour Redis)
# =============================================================================
print(f"5. Simulation de virements en direct (Seuil Redis = {SEUIL_OPS_PAR_MINUTE} op/minute)...")

# CPT-001 fait 8 virements en moins d'une minute -> DÉPASSE LE SEUIL (cumule Cycle + Rafale !)
for i in range(1, 9):
    enregistrer_virement(f"TX-RAF1-{i}", "CPT-001", f"CPT-{20 + i:03d}", 450, "Rafale rapide", en_direct=True)

# CPT-011 fait 7 virements en moins d'une minute -> DÉPASSE LE SEUIL
for i in range(1, 8):
    enregistrer_virement(f"TX-RAF2-{i}", "CPT-011", f"CPT-{30 + i:03d}", 600, "Rafale rapide", en_direct=True)

# CPT-012 fait seulement 2 virements -> ACTIVITÉ NORMALE (pas d'alerte)
for i in range(1, 3):
    enregistrer_virement(f"TX-NORM-{i}", "CPT-012", f"CPT-{40 + i:03d}", 120, "Paiement courant", en_direct=True)

nb_total_tx = db.transactions.count_documents({})
print(f"\nTerminé ! 200 clients, 300 comptes et {nb_total_tx} transactions chargés avec succès.")

mongo_client.close()
neo4j_driver.close()
r.close()
