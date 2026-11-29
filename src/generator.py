"""Générateur d'un jeu de données bancaires réaliste à fort volume (+6 000 transactions) avec scénarios de fraude."""

from datetime import datetime, timedelta, timezone
import random
import uuid

from src import config
from src.db import DatabaseManager
from src.fraud_service import FraudDetectionService

try:
    from faker import Faker
    _faker = Faker("fr_FR")
except ImportError:
    _faker = None


PRENOMS = [
    "Lucas", "Emma", "Gabriel", "Jade", "Léo", "Louise", "Raphaël", "Ambre",
    "Arthur", "Alice", "Louis", "Chloé", "Jules", "Inès", "Adam", "Lina",
    "Maël", "Léa", "Paul", "Manon", "Hugo", "Sarah", "Nathan", "Camille",
    "Youssef", "Sofia", "Karim", "Nadia", "Antoine", "Claire", "Maxime", "Julie",
]

NOMS = [
    "Martin", "Bernard", "Thomas", "Petit", "Robert", "Richard", "Durand", "Dubois",
    "Moreau", "Laurent", "Simon", "Michel", "Lefebvre", "Leroy", "Roux", "David",
    "Bertrand", "Morel", "Fournier", "Girard", "Bonnet", "Dupont", "Lambert", "Fontaine",
    "Rousseau", "Vincent", "Muller", "Lefevre", "Faure", "Andre", "Mercier", "Blanc",
]

VILLES = [
    "Paris", "Lyon", "Marseille", "Toulouse", "Bordeaux", "Lille", "Nice",
    "Nantes", "Strasbourg", "Rennes", "Montpellier", "Grenoble",
]

PROFESSIONS = [
    "Ingénieur logiciel", "Médecin", "Architecte", "Comptable", "Commerçant",
    "Consultant IT", "Pharmacien", "Enseignant", "Chef de projet", "Entrepreneur",
    "Analyste financier", "Artisan", "Avocat", "Designer",
]

MOTIFS_NORMAUX = [
    "Virement loyer mensuel",
    "Remboursement frais partagés",
    "Règlement facture prestation",
    "Épargne mensuelle programmée",
    "Participation cadeau commun",
    "Achat équipement occasion",
    "Virement familial",
    "Régularisation charges",
    "Acompte commande fournisseur",
]

CHANNELS = ["MOBILE", "WEB", "SEPA_BATCH", "INSTANT_SEPA"]


def _make_iban(index: int) -> str:
    """Génère un IBAN français réaliste et déterministe de 27 caractères."""
    bank_code = "30004"
    branch_code = f"{1000 + (index % 900):05d}"
    acc_num = f"{10000000000 + index * 37:011d}"
    rib_key = f"{(97 - (index * 13) % 97):02d}"
    return f"FR76{bank_code}{branch_code}{acc_num}{rib_key}"


def _generate_person(rng: random.Random, idx: int) -> dict:
    if _faker is not None:
        first_name = _faker.first_name()
        last_name = _faker.last_name()
        city = _faker.city()
        phone = _faker.phone_number()
    else:
        first_name = rng.choice(PRENOMS)
        last_name = rng.choice(NOMS)
        city = rng.choice(VILLES)
        phone = f"+33 6 {rng.randint(10,99)} {rng.randint(10,99)} {rng.randint(10,99)} {rng.randint(10,99)}"

    email = f"{first_name.lower()}.{last_name.lower()}{idx}@banque-exemple.fr".replace(" ", "")
    return {
        "client_id": f"CLI-{idx:04d}",
        "first_name": first_name,
        "last_name": last_name,
        "full_name": f"{first_name} {last_name}",
        "email": email,
        "phone": phone,
        "city": city,
        "profession": rng.choice(PROFESSIONS),
        "kyc_status": "VERIFIED",
        "created_at": datetime.now(timezone.utc) - timedelta(days=rng.randint(90, 1500)),
    }


def seed_all_databases(
    db: DatabaseManager,
    num_clients: int = config.DEFAULT_NUM_CLIENTS,
    num_accounts: int = config.DEFAULT_NUM_ACCOUNTS,
    num_normal_tx: int = config.DEFAULT_NUM_NORMAL_TRANSACTIONS,
    seed: int = 42,
) -> dict:
    """
    Peuple MongoDB, Neo4j et Redis avec un jeu de données réaliste à fort volume :
      - `num_clients` clients (défaut : 500)
      - `num_accounts` comptes bancaires (défaut : 800)
      - `num_normal_tx` virements normaux sur 30 jours (défaut : 6 000)
      - 4 cycles de virements suspects (longueurs 3 et 4)
      - 3 rafales d'opérations sur la dernière minute (> 5 op/min) + activité normale temps réel
    """
    rng = random.Random(seed)
    if _faker is not None:
        Faker.seed(seed)

    db.reset_all()
    db.init_schemas_and_indexes()
    service = FraudDetectionService(db)

    now = datetime.now(timezone.utc)

    # -------------------------------------------------------------------------
    # 1. Génération des Clients (MongoDB)
    # -------------------------------------------------------------------------
    clients = [_generate_person(rng, i) for i in range(1, num_clients + 1)]
    db.mongo_db.clients.insert_many(clients)

    # -------------------------------------------------------------------------
    # 2. Génération des Comptes (MongoDB + Nœuds Neo4j)
    # -------------------------------------------------------------------------
    accounts = []
    account_types = ["Courant", "Courant", "Courant", "Épargne", "Professionnel"]

    for i in range(1, num_accounts + 1):
        # Les 500 premiers comptes garantissent au moins 1 compte par client
        owner = clients[(i - 1) % num_clients]
        iban = _make_iban(i)
        accounts.append(
            {
                "iban": iban,
                "client_id": owner["client_id"],
                "holder_name": owner["full_name"],
                "account_type": rng.choice(account_types),
                "balance": round(rng.uniform(2500.0, 65000.0), 2),
                "currency": "EUR",
                "risk_score": 0,
                "risk_level": "FAIBLE",
                "risk_reasons": [],
                "opened_at": owner["created_at"],
            }
        )

    db.mongo_db.accounts.insert_many(accounts)

    # Chargement groupé des nœuds (:Account) dans Neo4j
    neo4j_accounts_payload = [
        {
            "iban": a["iban"],
            "client_id": a["client_id"],
            "holder_name": a["holder_name"],
            "account_type": a["account_type"],
        }
        for a in accounts
    ]
    with db.neo4j_driver.session() as session:
        session.run(
            """
            UNWIND $accounts AS acc
            CREATE (:Account {
                iban: acc.iban,
                client_id: acc.client_id,
                holder_name: acc.holder_name,
                account_type: acc.account_type
            })
            """,
            accounts=neo4j_accounts_payload,
        )

    # -------------------------------------------------------------------------
    # 3. Génération de 6 000+ transactions légitimes (historique sur 30 jours)
    #    Les virements normaux restent < 950 € pour refléter l'usage courant,
    #    avec quelques virements ponctuels plus élevés sans former de carrousel.
    # -------------------------------------------------------------------------
    normal_accounts = accounts[30:]  # Réserver les 30 premiers comptes aux scénarios ciblés
    normal_tx_docs = []

    for i in range(num_normal_tx):
        src, dst = rng.sample(normal_accounts, 2)
        # Montants réalistes du quotidien (15 € à 900 €) + 1.5% de virements importants (loyer/voiture)
        if rng.random() < 0.015:
            amount = round(rng.uniform(1200.0, 5800.0), 2)
            label = "Achat véhicule / Apport personnel"
        else:
            amount = round(rng.uniform(15.0, 890.0), 2)
            label = rng.choice(MOTIFS_NORMAUX)

        tx_dt = now - timedelta(
            days=rng.randint(1, 29),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
            seconds=rng.randint(0, 59),
        )
        normal_tx_docs.append(
            {
                "tx_id": f"TX-N{i + 1:06d}",
                "from_iban": src["iban"],
                "to_iban": dst["iban"],
                "amount": amount,
                "currency": "EUR",
                "label": label,
                "channel": rng.choice(CHANNELS),
                "timestamp": tx_dt,
                "ts_epoch": tx_dt.timestamp(),
            }
        )

    # Insertion par lots dans MongoDB
    db.mongo_db.transactions.insert_many(normal_tx_docs, ordered=False)

    # Insertion par lots des relations [:TRANSFERRED] dans Neo4j (par tranches de 1 000)
    batch_size = 1000
    with db.neo4j_driver.session() as session:
        for start_idx in range(0, len(normal_tx_docs), batch_size):
            chunk = [
                {
                    "tx_id": t["tx_id"],
                    "from_iban": t["from_iban"],
                    "to_iban": t["to_iban"],
                    "amount": t["amount"],
                    "channel": t["channel"],
                    "timestamp": t["timestamp"].isoformat(),
                    "ts_epoch": t["ts_epoch"],
                }
                for t in normal_tx_docs[start_idx : start_idx + batch_size]
            ]
            session.run(
                """
                UNWIND $batch AS tx
                MATCH (src:Account {iban: tx.from_iban})
                MATCH (dst:Account {iban: tx.to_iban})
                CREATE (src)-[:TRANSFERRED {
                    tx_id: tx.tx_id,
                    amount: tx.amount,
                    channel: tx.channel,
                    timestamp: tx.timestamp,
                    ts_epoch: tx.ts_epoch
                }]->(dst)
                """,
                batch=chunk,
            )

    # -------------------------------------------------------------------------
    # 4. Injection des CYCLES DE VIREMENTS SUSPECTS (Carrousels de blanchiment)
    # -------------------------------------------------------------------------
    injected_cycles = [
        {
            "name": "Carrousel #1 (Triangulation rapide SEPA Instant)",
            "chain": [accounts[0]["iban"], accounts[1]["iban"], accounts[2]["iban"], accounts[0]["iban"]],
            "amounts": [9800.00, 9650.00, 9500.00],
            "base_time": now - timedelta(hours=5),
            "step_minutes": 6,
        },
        {
            "name": "Carrousel #2 (Boucle sociétés écrans - 3 comptes)",
            "chain": [accounts[3]["iban"], accounts[4]["iban"], accounts[5]["iban"], accounts[3]["iban"]],
            "amounts": [14500.00, 14250.00, 14000.00],
            "base_time": now - timedelta(hours=10),
            "step_minutes": 12,
        },
        {
            "name": "Carrousel #3 (Anneau de blanchiment à 4 comptes)",
            "chain": [
                accounts[6]["iban"],
                accounts[7]["iban"],
                accounts[8]["iban"],
                accounts[9]["iban"],
                accounts[6]["iban"],
            ],
            "amounts": [22000.00, 21600.00, 21200.00, 20900.00],
            "base_time": now - timedelta(hours=3),
            "step_minutes": 10,
        },
        {
            "name": "Carrousel #4 (Circuit nocturne - 4 comptes)",
            "chain": [
                accounts[10]["iban"],
                accounts[11]["iban"],
                accounts[12]["iban"],
                accounts[13]["iban"],
                accounts[10]["iban"],
            ],
            "amounts": [6800.00, 6650.00, 6520.00, 6400.00],
            "base_time": now - timedelta(hours=8),
            "step_minutes": 5,
        },
    ]

    cycle_tx_count = 0
    for cyc in injected_cycles:
        chain = cyc["chain"]
        for hop_idx, amt in enumerate(cyc["amounts"]):
            hop_dt = cyc["base_time"] + timedelta(minutes=hop_idx * cyc["step_minutes"])
            service.process_transfer(
                from_iban=chain[hop_idx],
                to_iban=chain[hop_idx + 1],
                amount=amt,
                label="Virement trésorerie inter-comptes",
                channel="INSTANT_SEPA",
                dt=hop_dt,
                track_velocity=False,  # Historique > 1 min, hors fenêtre temps réel Redis
            )
            cycle_tx_count += 1

    # -------------------------------------------------------------------------
    # 5. Injection TEMPS RÉEL sur la DERNIÈRE MINUTE (Redis Sliding Window)
    #    - 3 comptes suspects qui dépassent MAX_OPS_PER_MINUTE (> 5 op/min)
    #      dont `accounts[6]` qui cumule Carrousel #3 + Rafale Redis !
    #    - 5 comptes légitimes actifs sur la dernière minute (1 à 3 op/min)
    # -------------------------------------------------------------------------
    realtime_now = datetime.now(timezone.utc)
    burst_scenarios = [
        # Compte cumulant Cycle #3 + Rafale (9 virements en quelques secondes) -> Risque CRITIQUE maximal
        {"attacker": accounts[6]["iban"], "num_ops": 9, "base_amount": 890.0, "label": "Fractionnement rapide"},
        # Compte compromis subissant une exfiltration automatisée (8 virements/min)
        {"attacker": accounts[15]["iban"], "num_ops": 8, "base_amount": 495.0, "label": "Virement instantané externe"},
        # Compte effectuant du smurfing intensif (7 virements/min)
        {"attacker": accounts[16]["iban"], "num_ops": 7, "base_amount": 1150.0, "label": "Transfert express"},
    ]

    realtime_tx_count = 0
    for b_idx, burst in enumerate(burst_scenarios):
        for k in range(burst["num_ops"]):
            target_acc = accounts[20 + (b_idx * 3 + k) % 10]
            tx_time = realtime_now - timedelta(seconds=(burst["num_ops"] - k) * 2)
            service.process_transfer(
                from_iban=burst["attacker"],
                to_iban=target_acc["iban"],
                amount=round(burst["base_amount"] + k * 12.5, 2),
                label=burst["label"],
                channel="INSTANT_SEPA",
                dt=tx_time,
                track_velocity=True,
            )
            realtime_tx_count += 1

    # Quelques comptes normaux actifs sur la dernière minute (sous le seuil de 5 op/min)
    for idx_offset, normal_ops in enumerate([3, 2, 2, 1, 1]):
        normal_sender = accounts[35 + idx_offset]["iban"]
        for k in range(normal_ops):
            normal_receiver = accounts[50 + idx_offset + k]["iban"]
            service.process_transfer(
                from_iban=normal_sender,
                to_iban=normal_receiver,
                amount=round(rng.uniform(35.0, 240.0), 2),
                label="Paiement mobile courant",
                channel="MOBILE",
                dt=realtime_now - timedelta(seconds=15 - k * 3),
                track_velocity=True,
            )
            realtime_tx_count += 1

    # -------------------------------------------------------------------------
    # 6. Calcul initial des scores de risque (Bonus)
    # -------------------------------------------------------------------------
    scored = service.compute_all_risk_scores()

    total_tx = num_normal_tx + cycle_tx_count + realtime_tx_count
    return {
        "clients": num_clients,
        "accounts": num_accounts,
        "transactions_total": total_tx,
        "normal_transactions": num_normal_tx,
        "injected_cycles": len(injected_cycles),
        "velocity_attackers": len(burst_scenarios),
        "critical_accounts": sum(1 for s in scored if s["risk_level"] == "CRITIQUE"),
        "high_risk_accounts": sum(1 for s in scored if s["risk_level"] == "ÉLEVÉ"),
    }
