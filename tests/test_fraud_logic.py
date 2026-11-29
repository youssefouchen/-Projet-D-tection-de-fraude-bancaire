"""Tests automatisés de validation de la logique métier, du scoring et des modules Python."""

import unittest
from unittest.mock import MagicMock

from src import config
from src.fraud_service import FraudDetectionService
from src.generator import _make_iban, _generate_person
import random


class FakeRedis:
    """Simule fidèlement les opérations ZSET/SET/HASH Redis utilisées par FraudDetectionService."""

    def __init__(self):
        self.zsets: dict[str, dict[str, float]] = {}
        self.sets: dict[str, set[str]] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    def pipeline(self):
        return FakePipeline(self)

    def zadd(self, key: str, mapping: dict[str, float]):
        self.zsets.setdefault(key, {}).update(mapping)

    def zremrangebyscore(self, key: str, min_score, max_score: float):
        if key not in self.zsets:
            return 0
        to_del = [m for m, s in self.zsets[key].items() if s <= float(max_score)]
        for m in to_del:
            del self.zsets[key][m]
        return len(to_del)

    def zcard(self, key: str) -> int:
        return len(self.zsets.get(key, {}))

    def expire(self, key: str, seconds: int):
        return True

    def sadd(self, key: str, member: str):
        self.sets.setdefault(key, set()).add(member)

    def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    def hget(self, key: str, field: str):
        return self.hashes.get(key, {}).get(field)

    def hset(self, key: str, mapping: dict[str, str]):
        self.hashes.setdefault(key, {}).update(mapping)

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def zrevrange(self, key: str, start: int, end: int, withscores: bool = False):
        items = sorted(self.zsets.get(key, {}).items(), key=lambda kv: kv[1], reverse=True)
        sliced = items[start : end + 1]
        return sliced if withscores else [k for k, _ in sliced]

    def delete(self, key: str):
        self.zsets.pop(key, None)


class FakePipeline:
    def __init__(self, r: FakeRedis):
        self.r = r
        self.ops = []

    def zadd(self, key, mapping):
        self.ops.append(("zadd", key, mapping))
        return self

    def zremrangebyscore(self, key, min_s, max_s):
        self.ops.append(("zrem", key, min_s, max_s))
        return self

    def zcard(self, key):
        self.ops.append(("zcard", key))
        return self

    def expire(self, key, sec):
        self.ops.append(("expire", key, sec))
        return self

    def execute(self):
        out = []
        for op in self.ops:
            if op[0] == "zadd":
                out.append(self.r.zadd(op[1], op[2]))
            elif op[0] == "zrem":
                out.append(self.r.zremrangebyscore(op[1], op[2], op[3]))
            elif op[0] == "zcard":
                out.append(self.r.zcard(op[1]))
            elif op[0] == "expire":
                out.append(self.r.expire(op[1], op[2]))
        return out


class TestFraudDetectionSujet8(unittest.TestCase):
    def test_iban_and_person_generation(self):
        iban1 = _make_iban(1)
        iban2 = _make_iban(2)
        self.assertEqual(len(iban1), 27)
        self.assertTrue(iban1.startswith("FR76"))
        self.assertNotEqual(iban1, iban2)

        person = _generate_person(random.Random(42), 1)
        self.assertEqual(person["client_id"], "CLI-0001")
        self.assertIn("@", person["email"])

    def test_redis_velocity_sliding_window_alert(self):
        mock_db = MagicMock()
        mock_db.redis_client = FakeRedis()
        service = FraudDetectionService(mock_db)

        iban = _make_iban(10)
        base_ts = 1_700_000_000.0

        # Les 5 premières opérations en 10 secondes ne dépassent pas MAX_OPS_PER_MINUTE (5)
        for i in range(5):
            count, alert = service._record_redis_velocity(iban, f"TX-{i}", base_ts + i * 2, 200.0)
            self.assertEqual(count, i + 1)
            self.assertFalse(alert)

        # La 6e opération dans la même minute déclenche l'alerte !
        count6, alert6 = service._record_redis_velocity(iban, "TX-6", base_ts + 12, 200.0)
        self.assertEqual(count6, 6)
        self.assertTrue(alert6)
        self.assertIn(iban, mock_db.redis_client.smembers("fraud:alerts:velocity"))

        # Une opération 70 secondes plus tard purge les anciennes entrées de la fenêtre glissante
        count_after, alert_after = service._record_redis_velocity(iban, "TX-LATE", base_ts + 80, 100.0)
        self.assertEqual(count_after, 1)
        self.assertFalse(alert_after)

    def test_multi_database_risk_scoring(self):
        mock_db = MagicMock()
        mock_db.redis_client = FakeRedis()

        acc_critical = _make_iban(1)
        acc_normal = _make_iban(2)

        # Simuler une alerte Redis sur acc_critical
        mock_db.redis_client.sadd("fraud:alerts:velocity", acc_critical)

        # Simuler MongoDB accounts + distinct high amount
        mock_db.mongo_db.accounts.find.return_value = [
            {"iban": acc_critical, "holder_name": "Alice Martin", "client_id": "CLI-0001"},
            {"iban": acc_normal, "holder_name": "Bob Bernard", "client_id": "CLI-0002"},
        ]
        mock_db.mongo_db.transactions.distinct.return_value = [acc_critical]

        service = FraudDetectionService(mock_db)
        # Simuler Neo4j cycle + mule sur acc_critical
        service.detect_suspicious_cycles = MagicMock(
            return_value=[{"iban_chain": [acc_critical, "FR76OTHER1", "FR76OTHER2", acc_critical]}]
        )
        service.detect_mule_accounts = MagicMock(return_value=[{"iban": acc_critical}])

        scored = service.compute_all_risk_scores()
        self.assertEqual(scored[0]["iban"], acc_critical)
        self.assertEqual(scored[0]["risk_score"], 100)
        self.assertEqual(scored[0]["risk_level"], "CRITIQUE")
        self.assertEqual(scored[1]["iban"], acc_normal)
        self.assertEqual(scored[1]["risk_score"], 0)
        self.assertEqual(scored[1]["risk_level"], "FAIBLE")


if __name__ == "__main__":
    unittest.main()
