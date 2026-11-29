"""Tableau de bord Web FastAPI pour visualiser la détection de fraude bancaire (MongoDB + Neo4j + Redis)."""

from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import uvicorn

from src import config
from src.db import DatabaseManager
from src.fraud_service import FraudDetectionService
from src.generator import seed_all_databases

app = FastAPI(title="Sujet 8 — Détection de Fraude Bancaire (NoSQL Polyglotte)")


class BurstRequest(BaseModel):
    from_iban: str | None = None
    to_iban: str | None = None
    num_ops: int = 7
    amount: float = 750.0


@app.get("/api/overview")
def api_overview():
    db = DatabaseManager()
    try:
        service = FraudDetectionService(db)
        cycles = service.detect_suspicious_cycles()
        mules = service.detect_mule_accounts(limit=8)
        velocity_alerts = service.get_redis_velocity_alerts()
        active_last_min = service.get_redis_most_active_last_minute(top_n=8)
        top_senders = service.get_mongo_top_senders(limit=8)
        high_txs = service.get_mongo_high_value_transactions(limit=8)
        scored = service.compute_all_risk_scores()[:12]

        counts = {
            "clients": db.mongo_db.clients.count_documents({}),
            "accounts": db.mongo_db.accounts.count_documents({}),
            "transactions": db.mongo_db.transactions.count_documents({}),
            "cycles": len(cycles),
            "velocity_alerts": len(velocity_alerts),
            "max_ops_per_min": config.MAX_OPS_PER_MINUTE,
        }
        return {
            "counts": counts,
            "cycles": cycles,
            "mules": mules,
            "velocity_alerts": velocity_alerts,
            "active_last_min": active_last_min,
            "top_senders": top_senders,
            "high_txs": [
                {**tx, "timestamp": tx["timestamp"].isoformat() if hasattr(tx["timestamp"], "isoformat") else str(tx["timestamp"])}
                for tx in high_txs
            ],
            "risk_scores": scored,
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        db.close()


@app.post("/api/seed")
def api_seed():
    db = DatabaseManager()
    try:
        return seed_all_databases(db)
    finally:
        db.close()


@app.post("/api/simulate-burst")
def api_simulate_burst(req: BurstRequest):
    db = DatabaseManager()
    try:
        service = FraudDetectionService(db)
        accs = list(db.mongo_db.accounts.find({}, {"iban": 1}).skip(17).limit(2))
        if len(accs) < 2:
            raise HTTPException(status_code=400, detail="Veuillez d'abord initialiser le jeu de données.")
        src = req.from_iban or accs[0]["iban"]
        dst = req.to_iban or accs[1]["iban"]
        results = []
        for i in range(req.num_ops):
            results.append(
                service.process_transfer(
                    from_iban=src,
                    to_iban=dst,
                    amount=round(req.amount + i * 10, 2),
                    label=f"Rafale Web #{i + 1}",
                    channel="INSTANT_SEPA",
                )
            )
        service.compute_all_risk_scores()
        return {"from_iban": src, "ops_executed": len(results), "last_state": results[-1]}
    finally:
        db.close()


@app.post("/api/simulate-cycle")
def api_simulate_cycle():
    db = DatabaseManager()
    try:
        service = FraudDetectionService(db)
        accs = list(db.mongo_db.accounts.find({}, {"iban": 1}).skip(60).limit(3))
        if len(accs) < 3:
            raise HTTPException(status_code=400, detail="Veuillez d'abord initialiser le jeu de données.")
        a1, a2, a3 = accs[0]["iban"], accs[1]["iban"], accs[2]["iban"]
        t0 = datetime.now(timezone.utc)
        service.process_transfer(a1, a2, 11500.0, "Carrousel Web #1", "INSTANT_SEPA", dt=t0)
        service.process_transfer(a2, a3, 11300.0, "Carrousel Web #2", "INSTANT_SEPA", dt=t0 + timedelta(seconds=5))
        service.process_transfer(a3, a1, 11100.0, "Carrousel Web #3", "INSTANT_SEPA", dt=t0 + timedelta(seconds=10))
        service.compute_all_risk_scores()
        return {"cycle": [a1, a2, a3, a1]}
    finally:
        db.close()


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Sujet 8 — Détection de Fraude Bancaire (NoSQL)</title>
  <style>
    :root {
      --bg: #0b1120; --card: #131c31; --border: #233252;
      --text: #e2e8f0; --muted: #94a3b8;
      --cyan: #38bdf8; --green: #22c55e; --amber: #f59e0b; --red: #ef4444; --purple: #a855f7;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 24px; }
    header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 16px; margin-bottom: 24px; }
    h1 { font-size: 1.5rem; }
    .subtitle { color: var(--muted); font-size: 0.9rem; margin-top: 4px; }
    .actions { display: flex; gap: 10px; flex-wrap: wrap; }
    button {
      background: #1e293b; color: var(--text); border: 1px solid var(--border);
      padding: 9px 14px; border-radius: 8px; cursor: pointer; font-weight: 600; font-size: 0.85rem;
    }
    button:hover { border-color: var(--cyan); }
    button.primary { background: #0284c7; border-color: #0284c7; }
    button.danger { background: #b91c1c; border-color: #b91c1c; }
    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 14px; margin-bottom: 24px; }
    .kpi { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px; }
    .kpi .label { color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.04em; }
    .kpi .value { font-size: 1.8rem; font-weight: 700; margin-top: 6px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(520px, 1fr)); gap: 18px; }
    .panel { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 18px; overflow-x: auto; }
    .panel h2 { font-size: 1.05rem; margin-bottom: 12px; display: flex; align-items: center; gap: 8px; }
    .badge { padding: 2px 8px; border-radius: 999px; font-size: 0.72rem; font-weight: 700; }
    .b-mongo { background: rgba(34,197,94,0.18); color: #4ade80; }
    .b-neo4j { background: rgba(56,189,248,0.18); color: #38bdf8; }
    .b-redis { background: rgba(239,68,68,0.18); color: #f87171; }
    .b-bonus { background: rgba(168,85,247,0.18); color: #c084fc; }
    table { width: 100%; border-collapse: collapse; font-size: 0.84rem; }
    th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid rgba(148,163,184,0.12); }
    th { color: var(--muted); font-weight: 600; }
    .mono { font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 0.78rem; }
    .CRITIQUE { background: #dc2626; color: #fff; padding: 2px 8px; border-radius: 6px; font-weight: 700; }
    .ÉLEVÉ { color: #f87171; font-weight: 700; }
    .MODÉRÉ { color: #fbbf24; font-weight: 700; }
    .FAIBLE { color: #4ade80; }
    #toast { margin-bottom: 16px; padding: 10px 14px; border-radius: 8px; background: #064e3b; display: none; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>🛡️ Détection de Fraude Bancaire — Persistance Polyglotte</h1>
      <div class="subtitle">Sujet 8 : MongoDB (Documents) • Neo4j (Graphe Cypher) • Redis (Fenêtre glissante 60s)</div>
    </div>
    <div class="actions">
      <button onclick="loadData()">🔄 Actualiser</button>
      <button class="danger" onclick="triggerBurst()">⚡ Simuler Rafale Redis (7 op/min)</button>
      <button class="primary" onclick="triggerCycle()">🔁 Injecter Carrousel Neo4j</button>
      <button onclick="reseed()">🗄️ Recharger +6 000 Tx</button>
    </div>
  </header>

  <div id="toast"></div>

  <section class="kpis">
    <div class="kpi"><div class="label">Clients (MongoDB)</div><div class="value" id="k-clients">-</div></div>
    <div class="kpi"><div class="label">Comptes (Mongo + Neo4j)</div><div class="value" id="k-accounts">-</div></div>
    <div class="kpi"><div class="label">Transactions</div><div class="value" id="k-tx">-</div></div>
    <div class="kpi"><div class="label">Cycles suspects (Cypher)</div><div class="value" style="color:var(--cyan)" id="k-cycles">-</div></div>
    <div class="kpi"><div class="label">Alertes Cadence (Redis)</div><div class="value" style="color:var(--red)" id="k-vel">-</div></div>
  </section>

  <section class="grid">
    <div class="panel">
      <h2><span class="badge b-bonus">BONUS</span> Score de Risque Multi-Bases (Top 10)</h2>
      <table>
        <thead><tr><th>IBAN</th><th>Titulaire</th><th>Score</th><th>Niveau</th><th>Signaux détectés</th></tr></thead>
        <tbody id="tb-risk"></tbody>
      </table>
    </div>

    <div class="panel">
      <h2><span class="badge b-neo4j">NEO4J CYPHER</span> Cycles de Virements Suspects (Carrousels)</h2>
      <table>
        <thead><tr><th>Initiateur</th><th>Sauts</th><th>Chaîne circulaire</th><th>Montants (€)</th><th>Durée</th></tr></thead>
        <tbody id="tb-cycles"></tbody>
      </table>
    </div>

    <div class="panel">
      <h2><span class="badge b-redis">REDIS 60s</span> Comptes Dépassant le Seuil d'Opérations / Minute</h2>
      <table>
        <thead><tr><th>IBAN Signalé</th><th>Pic / min</th><th>Actif (60s)</th><th>Seuil</th><th>Dernière Tx</th></tr></thead>
        <tbody id="tb-redis"></tbody>
      </table>
    </div>

    <div class="panel">
      <h2><span class="badge b-mongo">MONGODB</span> Top Comptes Émetteurs ($group + $lookup)</h2>
      <table>
        <thead><tr><th>IBAN</th><th>Titulaire</th><th>Ville</th><th>Nb Tx</th><th>Total Émis (€)</th></tr></thead>
        <tbody id="tb-mongo"></tbody>
      </table>
    </div>
  </section>

  <script>
    function notify(msg) {
      const el = document.getElementById('toast');
      el.textContent = msg;
      el.style.display = 'block';
      setTimeout(() => { el.style.display = 'none'; }, 4000);
    }

    async function loadData() {
      const res = await fetch('/api/overview');
      const data = await res.json();
      document.getElementById('k-clients').textContent = data.counts.clients.toLocaleString('fr-FR');
      document.getElementById('k-accounts').textContent = data.counts.accounts.toLocaleString('fr-FR');
      document.getElementById('k-tx').textContent = data.counts.transactions.toLocaleString('fr-FR');
      document.getElementById('k-cycles').textContent = data.counts.cycles;
      document.getElementById('k-vel').textContent = data.counts.velocity_alerts;

      document.getElementById('tb-risk').innerHTML = data.risk_scores.slice(0, 10).map(r => `
        <tr>
          <td class="mono">${r.iban}</td>
          <td>${r.holder_name}</td>
          <td><strong>${r.risk_score}/100</strong></td>
          <td><span class="${r.risk_level}">${r.risk_level}</span></td>
          <td>${r.risk_reasons.join(' • ') || '-'}</td>
        </tr>`).join('');

      document.getElementById('tb-cycles').innerHTML = data.cycles.map(c => `
        <tr>
          <td><div class="mono">${c.initiator_iban}</div><small>${c.initiator_name}</small></td>
          <td>${c.cycle_length}</td>
          <td class="mono">${c.iban_chain.map(i => '...' + i.slice(-5)).join(' → ')}</td>
          <td>${c.amounts.map(a => a.toLocaleString('fr-FR') + '€').join(' → ')}</td>
          <td>${c.duration_minutes} min</td>
        </tr>`).join('');

      document.getElementById('tb-redis').innerHTML = data.velocity_alerts.map(a => `
        <tr>
          <td class="mono">${a.iban}</td>
          <td style="color:#f87171;font-weight:700">${a.peak_ops_per_min} op/min</td>
          <td>${a.current_window_ops}</td>
          <td>${a.threshold}/min</td>
          <td class="mono">${a.last_tx_id || '-'}</td>
        </tr>`).join('');

      document.getElementById('tb-mongo').innerHTML = data.top_senders.map(m => `
        <tr>
          <td class="mono">${m.iban}</td>
          <td>${m.holder_name || '-'}</td>
          <td>${m.city || '-'}</td>
          <td>${m.tx_count}</td>
          <td><strong>${m.total_sent.toLocaleString('fr-FR')} €</strong></td>
        </tr>`).join('');
    }

    async function triggerBurst() {
      const r = await fetch('/api/simulate-burst', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}' });
      const d = await r.json();
      notify(`⚡ Rafale exécutée sur ${d.from_iban} : ${d.last_state.ops_last_minute} op/min enregistrées dans Redis !`);
      loadData();
    }

    async function triggerCycle() {
      const r = await fetch('/api/simulate-cycle', { method: 'POST' });
      const d = await r.json();
      notify(`🔁 Nouveau cycle injecté dans Neo4j : ${d.cycle.map(x => '...' + x.slice(-5)).join(' -> ')}`);
      loadData();
    }

    async function reseed() {
      notify('⏳ Génération de +6 000 transactions en cours...');
      const r = await fetch('/api/seed', { method: 'POST' });
      const d = await r.json();
      notify(`✓ Base réinitialisée avec ${d.transactions_total} transactions !`);
      loadData();
    }

    loadData();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index():
    return DASHBOARD_HTML


if __name__ == "__main__":
    uvicorn.run("app:app", host="127.0.0.1", port=8000, reload=False)
