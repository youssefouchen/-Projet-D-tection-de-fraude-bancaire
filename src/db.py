"""Gestionnaire de connexions pour l'architecture de persistance polyglotte (MongoDB, Neo4j, Redis)."""

from pymongo import MongoClient, ASCENDING, DESCENDING
from neo4j import GraphDatabase
import redis

from src import config


class DatabaseManager:
    """Centralise l'accès et l'initialisation des 3 bases NoSQL du projet."""

    def __init__(self):
        # 1. MongoDB (Orientée Documents : clients, comptes, transactions)
        self.mongo_client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=5000)
        self.mongo_db = self.mongo_client[config.MONGO_DB_NAME]

        # 2. Neo4j (Orientée Graphes : topologie des virements entre comptes)
        self.neo4j_driver = GraphDatabase.driver(
            config.NEO4J_URI,
            auth=(config.NEO4J_USER, config.NEO4J_PASSWORD),
        )

        # 3. Redis (Clé-Valeur en mémoire : compteur temps réel sur la dernière minute & cache des scores)
        self.redis_client = redis.Redis(
            host=config.REDIS_HOST,
            port=config.REDIS_PORT,
            db=config.REDIS_DB,
            decode_responses=True,
            socket_connect_timeout=5,
        )

    def verify_connections(self) -> dict[str, bool]:
        """Vérifie la connectivité aux trois bases de données."""
        status = {"mongodb": False, "neo4j": False, "redis": False}

        self.mongo_client.admin.command("ping")
        status["mongodb"] = True

        self.neo4j_driver.verify_connectivity()
        status["neo4j"] = True

        status["redis"] = bool(self.redis_client.ping())
        return status

    def wait_until_ready(self, timeout_sec: int = 60) -> dict[str, bool]:
        """Attend que les 3 conteneurs (notamment Neo4j au 1er démarrage) soient prêts."""
        import time

        deadline = time.time() + timeout_sec
        last_err: Exception | None = None
        while time.time() < deadline:
            try:
                return self.verify_connections()
            except Exception as exc:
                last_err = exc
                time.sleep(2)
        if last_err is not None:
            raise last_err
        return self.verify_connections()

    def reset_all(self) -> None:
        """Réinitialise proprement les données des 3 bases avant un rechargement."""
        # MongoDB
        self.mongo_db.clients.drop()
        self.mongo_db.accounts.drop()
        self.mongo_db.transactions.drop()

        # Neo4j
        with self.neo4j_driver.session() as session:
            session.run("MATCH (n) DETACH DELETE n")

        # Redis
        self.redis_client.flushdb()

    def init_schemas_and_indexes(self) -> None:
        """Crée les index MongoDB et les contraintes/index Neo4j pour garantir les performances."""
        # Index MongoDB
        self.mongo_db.clients.create_index([("client_id", ASCENDING)], unique=True)
        self.mongo_db.accounts.create_index([("iban", ASCENDING)], unique=True)
        self.mongo_db.accounts.create_index([("client_id", ASCENDING)])
        self.mongo_db.accounts.create_index([("risk_score", DESCENDING)])

        self.mongo_db.transactions.create_index([("tx_id", ASCENDING)], unique=True)
        self.mongo_db.transactions.create_index([("from_iban", ASCENDING), ("timestamp", DESCENDING)])
        self.mongo_db.transactions.create_index([("to_iban", ASCENDING), ("timestamp", DESCENDING)])
        self.mongo_db.transactions.create_index([("amount", DESCENDING)])

        # Contraintes et index Neo4j
        with self.neo4j_driver.session() as session:
            session.run(
                "CREATE CONSTRAINT account_iban_unique IF NOT EXISTS "
                "FOR (a:Account) REQUIRE a.iban IS UNIQUE"
            )
            session.run(
                "CREATE INDEX transfer_ts_idx IF NOT EXISTS "
                "FOR ()-[r:TRANSFERRED]-() ON (r.ts_epoch)"
            )

    def close(self) -> None:
        """Ferme proprement les connexions."""
        self.mongo_client.close()
        self.neo4j_driver.close()
        self.redis_client.close()
