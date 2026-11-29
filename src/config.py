"""Configuration centrale des connexions NoSQL et des seuils métier de détection de fraude."""

import os
from dotenv import load_dotenv

load_dotenv()

# --- Connexions aux 3 bases NoSQL ---
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "bank_fraud_db")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "fraudpassword123")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# --- Paramètres de simulation de données ---
DEFAULT_NUM_CLIENTS = 500
DEFAULT_NUM_ACCOUNTS = 800
DEFAULT_NUM_NORMAL_TRANSACTIONS = 6000

# --- Règles métier de détection de fraude ---
# Redis : nombre maximal d'opérations autorisées par compte sur une fenêtre glissante de 60 secondes
MAX_OPS_PER_MINUTE = 5
VELOCITY_WINDOW_SECONDS = 60

# Neo4j : paramètres de détection des cycles de virements suspects (carrousels)
CYCLE_MIN_AMOUNT = 1000.0        # Montant minimal par saut (en EUR)
CYCLE_MAX_DURATION_SEC = 86400   # Durée maximale du cycle complet (24h)

# MongoDB : seuil de virement unitaire élevé
HIGH_AMOUNT_THRESHOLD = 5000.0

# Pondération du Score de Risque par compte (Fonctionnalité avancée - sur 100 points)
RISK_WEIGHTS = {
    "in_cycle": 45,          # Compte impliqué dans un cycle de virements (Neo4j)
    "velocity_alert": 30,    # Dépassement de la cadence d'opérations/min (Redis)
    "high_amount_tx": 15,    # Émission de virement(s) de montant élevé >= 5 000 € (MongoDB)
    "mule_behavior": 10,     # Comportement de compte rebond / mule financière (Neo4j)
}
