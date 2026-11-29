"""Moteur de détection de fraude bancaire et d'orchestration inter-bases (MongoDB, Neo4j, Redis)."""

from datetime import datetime, timezone
import uuid
from pymongo import UpdateOne

from src import config
from src.db import DatabaseManager


class FraudDetectionService:
    """Orchestre les flux entre MongoDB, Neo4j et Redis et exécute les détections de fraude."""

    def __init__(self, db: DatabaseManager):
        self.db = db

    # =========================================================================
    # 1. FLUX TEMPS RÉEL INTER-BASES : Traitement d'un virement bancaire
    # =========================================================================
    def process_transfer(
        self,
        from_iban: str,
        to_iban: str,
        amount: float,
        label: str = "Virement SEPA",
        channel: str = "WEB",
        dt: datetime | None = None,
        track_velocity: bool = True,
    ) -> dict:
        """
        Enregistre un virement et propage les données pertinentes dans les 3 bases :
          1. MongoDB : enregistre le document complet de la transaction et met à jour les soldes.
          2. Redis   : met à jour la fenêtre glissante de 60s du compte émetteur et vérifie le seuil/min.
          3. Neo4j   : ajoute l'arête orientée [:TRANSFERRED] entre les deux comptes.
        """
        now = dt or datetime.now(timezone.utc)
        ts_epoch = now.timestamp()
        tx_id = f"TX-{uuid.uuid4().hex[:10].upper()}"

        # --- Étape 1 : MongoDB (Source de vérité documentaire) ---
        tx_doc = {
            "tx_id": tx_id,
            "from_iban": from_iban,
            "to_iban": to_iban,
            "amount": round(float(amount), 2),
            "currency": "EUR",
            "label": label,
            "channel": channel,
            "timestamp": now,
            "ts_epoch": ts_epoch,
        }
        self.db.mongo_db.transactions.insert_one(tx_doc)
        self.db.mongo_db.accounts.update_one({"iban": from_iban}, {"$inc": {"balance": -round(float(amount), 2)}})
        self.db.mongo_db.accounts.update_one({"iban": to_iban}, {"$inc": {"balance": round(float(amount), 2)}})

        # --- Étape 2 : Redis (Compteur d'opérations sur la dernière minute) ---
        ops_last_minute = 0
        velocity_exceeded = False
        if track_velocity:
            ops_last_minute, velocity_exceeded = self._record_redis_velocity(
                iban=from_iban,
                tx_id=tx_id,
                ts_epoch=ts_epoch,
                amount=amount,
            )

        # --- Étape 3 : Neo4j (Graphe orienté des virements) ---
        with self.db.neo4j_driver.session() as session:
            session.run(
                """
                MERGE (src:Account {iban: $from_iban})
                MERGE (dst:Account {iban: $to_iban})
                CREATE (src)-[:TRANSFERRED {
                    tx_id: $tx_id,
                    amount: $amount,
                    channel: $channel,
                    timestamp: $iso_ts,
                    ts_epoch: $ts_epoch
                }]->(dst)
                """,
                from_iban=from_iban,
                to_iban=to_iban,
                tx_id=tx_id,
                amount=round(float(amount), 2),
                channel=channel,
                iso_ts=now.isoformat(),
                ts_epoch=ts_epoch,
            )

        return {
            "tx_id": tx_id,
            "from_iban": from_iban,
            "to_iban": to_iban,
            "amount": round(float(amount), 2),
            "ops_last_minute": ops_last_minute,
            "velocity_alert": velocity_exceeded,
        }

    def _record_redis_velocity(
        self, iban: str, tx_id: str, ts_epoch: float, amount: float
    ) -> tuple[int, bool]:
        """
        Implémente une fenêtre glissante exacte de 60 secondes dans Redis à l'aide d'un Sorted Set (ZSET).
        - Clé par compte : `fraud:ops:{iban}` (membre = tx_id, score = timestamp Unix)
        - Clé globale de suivi : `fraud:velocity:last_min` (score = nb d'opérations sur la dernière minute)
        - Clé d'alertes : `fraud:alerts:velocity` (Set des IBAN ayant dépassé le seuil)
        """
        r = self.db.redis_client
        key = f"fraud:ops:{iban}"
        window_start = ts_epoch - config.VELOCITY_WINDOW_SECONDS

        pipe = r.pipeline()
        pipe.zadd(key, {tx_id: ts_epoch})
        pipe.zremrangebyscore(key, "-inf", window_start)
        pipe.zcard(key)
        pipe.expire(key, config.VELOCITY_WINDOW_SECONDS + 30)
        _, _, ops_count, _ = pipe.execute()

        # Mise à jour du tableau de bord temps réel dans Redis
        r.zadd("fraud:velocity:last_min", {iban: ops_count})
        r.expire("fraud:velocity:last_min", 300)

        exceeded = ops_count > config.MAX_OPS_PER_MINUTE
        if exceeded:
            r.sadd("fraud:alerts:velocity", iban)
            # Conserver le pic maximal observé pour ce compte
            prev_peak = int(r.hget(f"fraud:alert_detail:{iban}", "peak_ops_per_min") or 0)
            peak = max(prev_peak, ops_count)
            r.hset(
                f"fraud:alert_detail:{iban}",
                mapping={
                    "iban": iban,
                    "peak_ops_per_min": str(peak),
                    "threshold": str(config.MAX_OPS_PER_MINUTE),
                    "last_tx_id": tx_id,
                    "last_amount": f"{amount:.2f}",
                    "detected_at": datetime.fromtimestamp(ts_epoch, tz=timezone.utc).isoformat(),
                },
            )
        return int(ops_count), exceeded

    # =========================================================================
    # 2. REQUÊTES NEO4J (Cypher) : Détection de cycles et de comptes mules
    # =========================================================================
    def detect_suspicious_cycles(self, min_hops: int = 3, max_hops: int = 4) -> list[dict]:
        """
        Requête Neo4j #1 : Retrouve les cycles chronologiques de virements suspects (carrousels A->B->C->A).
        L'ordre strictement croissant des timestamps sur chaque saut garantit l'unicité du cycle
        et identifie exactement le compte initiateur du blanchiment circulaire.
        """
        query = f"""
        MATCH path = (start:Account)-[rels:TRANSFERRED*{min_hops}..{max_hops}]->(start)
        WHERE ALL(r IN rels WHERE r.amount >= $min_amount)
          AND ALL(k IN range(0, size(rels) - 2) WHERE rels[k].ts_epoch < rels[k + 1].ts_epoch)
          AND (rels[-1].ts_epoch - rels[0].ts_epoch) <= $max_duration
          AND ALL(i IN range(0, size(nodes(path)) - 2)
                  WHERE ALL(j IN range(i + 1, size(nodes(path)) - 2)
                            WHERE nodes(path)[i].iban <> nodes(path)[j].iban))
        RETURN
            start.iban AS initiator_iban,
            start.holder_name AS initiator_name,
            size(rels) AS cycle_length,
            [n IN nodes(path) | n.iban] AS iban_chain,
            [n IN nodes(path) | coalesce(n.holder_name, n.iban)] AS holder_chain,
            [r IN rels | r.amount] AS amounts,
            [r IN rels | r.tx_id] AS tx_ids,
            rels[0].amount AS initial_amount,
            rels[-1].amount AS returned_amount,
            round((rels[-1].ts_epoch - rels[0].ts_epoch) / 60.0, 1) AS duration_minutes
        ORDER BY initial_amount DESC
        """
        with self.db.neo4j_driver.session() as session:
            records = session.run(
                query,
                min_amount=config.CYCLE_MIN_AMOUNT,
                max_duration=config.CYCLE_MAX_DURATION_SEC,
            )
            return [dict(record) for record in records]

    def detect_mule_accounts(self, limit: int = 10) -> list[dict]:
        """
        Requête Neo4j #2 : Identifie les comptes 'mules financières' (intermédiaires à fort transit)
        qui reçoivent et réexpédient presque intégralement des sommes importantes.
        """
        query = """
        MATCH (incoming_acc:Account)-[r_in:TRANSFERRED]->(m:Account)
        WITH m,
             count(r_in) AS in_tx_count,
             count(DISTINCT incoming_acc) AS distinct_senders,
             sum(r_in.amount) AS total_in
        WHERE in_tx_count >= 2 AND total_in >= 5000
        MATCH (m)-[r_out:TRANSFERRED]->(outgoing_acc:Account)
        WITH m, in_tx_count, distinct_senders, total_in,
             count(r_out) AS out_tx_count,
             count(DISTINCT outgoing_acc) AS distinct_receivers,
             sum(r_out.amount) AS total_out
        WHERE out_tx_count >= 2
          AND (total_out / total_in) >= 0.75
          AND (total_out / total_in) <= 1.25
        RETURN
            m.iban AS iban,
            m.holder_name AS holder_name,
            in_tx_count,
            out_tx_count,
            distinct_senders,
            distinct_receivers,
            round(total_in, 2) AS total_in,
            round(total_out, 2) AS total_out,
            round(total_out / total_in, 3) AS pass_through_ratio
        ORDER BY total_out DESC
        LIMIT $limit
        """
        with self.db.neo4j_driver.session() as session:
            records = session.run(query, limit=limit)
            return [dict(record) for record in records]

    def get_account_subgraph(self, iban: str) -> list[dict]:
        """
        Requête Neo4j #3 : Extrait les relations directes entrantes et sortantes d'un compte ciblé.
        """
        query = """
        MATCH (src:Account)-[r:TRANSFERRED]->(dst:Account)
        WHERE src.iban = $iban OR dst.iban = $iban
        RETURN
            src.iban AS from_iban,
            src.holder_name AS from_holder,
            dst.iban AS to_iban,
            dst.holder_name AS to_holder,
            r.amount AS amount,
            r.tx_id AS tx_id,
            r.timestamp AS timestamp
        ORDER BY r.ts_epoch DESC
        LIMIT 15
        """
        with self.db.neo4j_driver.session() as session:
            return [dict(rec) for rec in session.run(query, iban=iban)]

    # =========================================================================
    # 3. REQUÊTES REDIS : Surveillance temps réel des opérations par minute
    # =========================================================================
    def get_redis_velocity_alerts(self) -> list[dict]:
        """
        Requête Redis #1 : Récupère tous les comptes signalés pour dépassement du nombre
        d'opérations autorisées sur une minute (SMEMBERS + HGETALL + ZCARD).
        """
        r = self.db.redis_client
        flagged_ibans = sorted(r.smembers("fraud:alerts:velocity"))
        alerts = []
        now_ts = datetime.now(timezone.utc).timestamp()

        for iban in flagged_ibans:
            detail = r.hgetall(f"fraud:alert_detail:{iban}")
            # Nettoyage de la fenêtre glissante avant lecture du compteur actif
            r.zremrangebyscore(f"fraud:ops:{iban}", "-inf", now_ts - config.VELOCITY_WINDOW_SECONDS)
            current_ops = r.zcard(f"fraud:ops:{iban}")
            detail["current_window_ops"] = current_ops
            detail["peak_ops_per_min"] = int(detail.get("peak_ops_per_min", 0))
            detail["threshold"] = int(detail.get("threshold", config.MAX_OPS_PER_MINUTE))
            alerts.append(detail)

        alerts.sort(key=lambda x: x["peak_ops_per_min"], reverse=True)
        return alerts

    def get_redis_most_active_last_minute(self, top_n: int = 10) -> list[dict]:
        """
        Requête Redis #2 : Classement en temps réel des comptes ayant effectué le plus
        d'opérations sur la dernière minute (ZREVRANGE WITHSCORES).
        """
        r = self.db.redis_client
        entries = r.zrevrange("fraud:velocity:last_min", 0, top_n - 1, withscores=True)
        return [
            {
                "iban": iban,
                "ops_last_minute": int(score),
                "exceeds_limit": int(score) > config.MAX_OPS_PER_MINUTE,
            }
            for iban, score in entries
        ]

    # =========================================================================
    # 4. REQUÊTES MONGODB : Analyse documentaire et agrégations financières
    # =========================================================================
    def get_mongo_top_senders(self, limit: int = 10) -> list[dict]:
        """
        Requête MongoDB #1 : Pipeline d'agrégation identifiant les comptes et clients ayant
        le plus grand volume cumulé de virements sortants ($group + $lookup + $sort).
        """
        pipeline = [
            {
                "$group": {
                    "_id": "$from_iban",
                    "tx_count": {"$sum": 1},
                    "total_sent": {"$sum": "$amount"},
                    "max_tx": {"$max": "$amount"},
                    "avg_tx": {"$avg": "$amount"},
                }
            },
            {"$sort": {"total_sent": -1}},
            {"$limit": limit},
            {
                "$lookup": {
                    "from": "accounts",
                    "localField": "_id",
                    "foreignField": "iban",
                    "as": "account",
                }
            },
            {"$unwind": {"path": "$account", "preserveNullAndEmptyArrays": True}},
            {
                "$lookup": {
                    "from": "clients",
                    "localField": "account.client_id",
                    "foreignField": "client_id",
                    "as": "client",
                }
            },
            {"$unwind": {"path": "$client", "preserveNullAndEmptyArrays": True}},
            {
                "$project": {
                    "_id": 0,
                    "iban": "$_id",
                    "holder_name": "$account.holder_name",
                    "account_type": "$account.account_type",
                    "city": "$client.city",
                    "tx_count": 1,
                    "total_sent": {"$round": ["$total_sent", 2]},
                    "max_tx": {"$round": ["$max_tx", 2]},
                    "avg_tx": {"$round": ["$avg_tx", 2]},
                    "risk_score": "$account.risk_score",
                }
            },
        ]
        return list(self.db.mongo_db.transactions.aggregate(pipeline))

    def get_mongo_high_value_transactions(
        self, min_amount: float | None = None, limit: int = 10
    ) -> list[dict]:
        """
        Requête MongoDB #2 : Recherche filtrée et indexée des transactions dépassant le seuil
        de vigilance unitaire (par défaut >= 5 000 €).
        """
        threshold = min_amount if min_amount is not None else config.HIGH_AMOUNT_THRESHOLD
        cursor = (
            self.db.mongo_db.transactions.find(
                {"amount": {"$gte": threshold}},
                {"_id": 0, "tx_id": 1, "from_iban": 1, "to_iban": 1, "amount": 1, "channel": 1, "label": 1, "timestamp": 1},
            )
            .sort("amount", -1)
            .limit(limit)
        )
        return list(cursor)

    def get_mongo_account_dossier(self, iban: str) -> dict | None:
        """
        Requête MongoDB #3 : Reconstitue le dossier complet d'un compte (profil client KYC,
        état du compte, score de risque et dernières transactions).
        """
        account = self.db.mongo_db.accounts.find_one({"iban": iban}, {"_id": 0})
        if not account:
            return None

        client = self.db.mongo_db.clients.find_one({"client_id": account["client_id"]}, {"_id": 0})
        recent_txs = list(
            self.db.mongo_db.transactions.find(
                {"$or": [{"from_iban": iban}, {"to_iban": iban}]},
                {"_id": 0},
            )
            .sort("timestamp", -1)
            .limit(8)
        )
        return {
            "account": account,
            "client": client,
            "recent_transactions": recent_txs,
        }

    # =========================================================================
    # 5. FONCTIONNALITÉ AVANCÉE (BONUS) : Calcul d'un score de risque par compte
    # =========================================================================
    def compute_all_risk_scores(self) -> list[dict]:
        """
        Calcule un score de risque explicable (0 à 100) pour chaque compte bancaire en croisant
        les signaux issus des 3 bases NoSQL :
          - Neo4j   : Participation à un cycle de virements (+45 pts) & profil mule (+10 pts)
          - Redis   : Dépassement du seuil d'opérations/minute (+30 pts)
          - MongoDB : Émission de virements unitaires >= 5 000 € (+15 pts)
        Persiste ensuite le résultat dans MongoDB (`accounts`) et met en cache le Top dans Redis.
        """
        # 1. Signaux Neo4j (cycles + comptes mules)
        cycles = self.detect_suspicious_cycles()
        cycle_ibans: set[str] = set()
        for c in cycles:
            # Tous les comptes du cycle (hors doublon de fermeture du chemin)
            for iban in c["iban_chain"][:-1]:
                cycle_ibans.add(iban)

        mules = self.detect_mule_accounts(limit=200)
        mule_ibans: set[str] = {m["iban"] for m in mules}

        # 2. Signaux Redis (dépassement de cadence sur 1 minute)
        velocity_ibans: set[str] = set(self.db.redis_client.smembers("fraud:alerts:velocity"))

        # 3. Signaux MongoDB (comptes ayant émis au moins un virement >= HIGH_AMOUNT_THRESHOLD)
        high_amount_ibans: set[str] = set(
            self.db.mongo_db.transactions.distinct(
                "from_iban",
                {"amount": {"$gte": config.HIGH_AMOUNT_THRESHOLD}},
            )
        )

        # 4. Calcul du score pour tous les comptes présents dans MongoDB
        all_accounts = list(
            self.db.mongo_db.accounts.find({}, {"_id": 0, "iban": 1, "holder_name": 1, "client_id": 1})
        )

        bulk_updates = []
        redis_scores = {}
        scored_accounts = []

        for acc in all_accounts:
            iban = acc["iban"]
            score = 0
            reasons = []

            if iban in cycle_ibans:
                score += config.RISK_WEIGHTS["in_cycle"]
                reasons.append("Cycle de virements suspect (Neo4j)")

            if iban in velocity_ibans:
                score += config.RISK_WEIGHTS["velocity_alert"]
                reasons.append(f"Cadence > {config.MAX_OPS_PER_MINUTE} op/min (Redis)")

            if iban in high_amount_ibans:
                score += config.RISK_WEIGHTS["high_amount_tx"]
                reasons.append(f"Virement >= {int(config.HIGH_AMOUNT_THRESHOLD)} EUR (MongoDB)")

            if iban in mule_ibans:
                score += config.RISK_WEIGHTS["mule_behavior"]
                reasons.append("Transit rapide type mule (Neo4j)")

            score = min(score, 100)
            level = self._score_to_level(score)

            bulk_updates.append(
                UpdateOne(
                    {"iban": iban},
                    {
                        "$set": {
                            "risk_score": score,
                            "risk_level": level,
                            "risk_reasons": reasons,
                        }
                    },
                )
            )
            if score > 0:
                redis_scores[iban] = score

            scored_accounts.append(
                {
                    "iban": iban,
                    "holder_name": acc["holder_name"],
                    "client_id": acc["client_id"],
                    "risk_score": score,
                    "risk_level": level,
                    "risk_reasons": reasons,
                }
            )

        # Persistance groupée dans MongoDB
        if bulk_updates:
            self.db.mongo_db.accounts.bulk_write(bulk_updates, ordered=False)

        # Mise en cache du classement dans Redis (Sorted Set `fraud:risk_scores`)
        self.db.redis_client.delete("fraud:risk_scores")
        if redis_scores:
            self.db.redis_client.zadd("fraud:risk_scores", redis_scores)

        scored_accounts.sort(key=lambda x: x["risk_score"], reverse=True)
        return scored_accounts

    @staticmethod
    def _score_to_level(score: int) -> str:
        if score >= 75:
            return "CRITIQUE"
        if score >= 45:
            return "ÉLEVÉ"
        if score >= 20:
            return "MODÉRÉ"
        return "FAIBLE"
