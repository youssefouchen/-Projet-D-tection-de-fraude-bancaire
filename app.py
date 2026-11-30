"""
INTERFACE WEB (Optionnelle pour la soutenance) — http://127.0.0.1:8000
Affiche visuellement les données de MongoDB, les cycles Cypher de Neo4j,
les alertes par minute de Redis et le classement des scores de risque.
"""

from datetime import datetime
import uuid
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pymongo import MongoClient
from neo4j import GraphDatabase
import redis
import uvicorn

app = FastAPI(title="Sujet 8 — Détection de Fraude Bancaire")
SEUIL_OPS_PAR_MINUTE = 5


def get_connections():
    mc = MongoClient("mongodb://localhost:27017")
    neo = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", "password123"))
    rd = redis.Redis(host="localhost", port=6379, decode_responses=True)
    return mc, mc["banque_db"], neo, rd


def recalculer_scores(db, neo, r):
    comptes_cycle = set()
    with neo.session() as s:
        res = s.run("""
            MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
            WHERE ALL(rel IN v WHERE rel.montant >= 3000)
            UNWIND nodes(cycle) AS n
            RETURN DISTINCT n.compte_id AS cid
        """)
        for rec in res:
            comptes_cycle.add(rec["cid"])

    comptes_rafale = set(r.smembers("alertes_minute"))
    comptes_gros = set(db.transactions.distinct("compte_source", {"montant": {"$gte": 5000}}))

    r.delete("classement_risque")
    for cpt in db.comptes.find():
        cid = cpt["compte_id"]
        score, raisons = 0, []
        if cid in comptes_cycle:
            score += 50
            raisons.append("Cycle Neo4j (+50)")
        if cid in comptes_rafale:
            score += 30
            raisons.append("Rafale Redis >5/min (+30)")
        if cid in comptes_gros:
            score += 20
            raisons.append("Virement >=5000€ (+20)")
        db.comptes.update_one({"compte_id": cid}, {"$set": {"score_risque": score, "raisons_risque": raisons}})
        if score > 0:
            r.zadd("classement_risque", {cid: score})


@app.get("/api/dashboard")
def api_dashboard():
    mc, db, neo, r = get_connections()
    try:
        recalculer_scores(db, neo, r)

        # 1. Cycles Neo4j
        with neo.session() as s:
            cycles = [
                {"circuit": rec["circuit"], "montants": rec["montants"]}
                for rec in s.run("""
                    MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
                    WHERE ALL(rel IN v WHERE rel.montant >= 3000)
                      AND ALL(n IN nodes(cycle)[1..-1] WHERE a.compte_id < n.compte_id)
                    RETURN [n IN nodes(cycle) | n.compte_id] AS circuit,
                           [rel IN v | rel.montant] AS montants
                """)
            ]

        # 2. Alertes Redis + compteurs actifs
        alertes_redis = []
        for cid in sorted(r.smembers("alertes_minute")):
            nb = r.get(f"ops_minute:{cid}")
            ttl = r.ttl(f"ops_minute:{cid}")
            alertes_redis.append({
                "compte_id": cid,
                "ops_actives": int(nb) if nb else 0,
                "ttl": ttl if ttl > 0 else 0,
            })

        # 3. Top émetteurs MongoDB
        top_mongo = list(db.transactions.aggregate([
            {"$group": {"_id": "$compte_source", "nb_tx": {"$sum": 1}, "total": {"$sum": "$montant"}}},
            {"$sort": {"total": -1}},
            {"$limit": 6},
            {"$lookup": {"from": "comptes", "localField": "_id", "foreignField": "compte_id", "as": "info"}},
            {"$unwind": "$info"},
            {"$project": {"_id": 0, "compte_id": "$_id", "titulaire": "$info.titulaire", "nb_tx": 1, "total": {"$round": ["$total", 2]}}},
        ]))

        # 4. Scores de risque (Bonus)
        risques = list(
            db.comptes.find(
                {"score_risque": {"$gt": 0}},
                {"_id": 0, "compte_id": 1, "titulaire": 1, "score_risque": 1, "raisons_risque": 1},
            ).sort("score_risque", -1).limit(12)
        )

        return {
            "stats": {
                "clients": db.clients.count_documents({}),
                "comptes": db.comptes.count_documents({}),
                "transactions": db.transactions.count_documents({}),
                "cycles": len(cycles),
                "alertes_redis": len(alertes_redis),
            },
            "cycles": cycles,
            "alertes_redis": alertes_redis,
            "top_mongo": top_mongo,
            "risques": risques,
        }
    finally:
        mc.close()
        neo.close()
        r.close()


@app.post("/api/simuler-rafale")
def simuler_rafale():
    mc, db, neo, r = get_connections()
    try:
        src = "CPT-015"
        for i in range(1, 8):
            tx_id = f"TX-WEB-{uuid.uuid4().hex[:6].upper()}"
            dst = f"CPT-{50 + i:03d}"
            db.transactions.insert_one({
                "tx_id": tx_id, "compte_source": src, "compte_dest": dst,
                "montant": 520.0, "motif": "Rafale simulée Web", "date": datetime.now(),
            })
            with neo.session() as s:
                s.run(
                    "MATCH (a:Compte {compte_id:$s}), (b:Compte {compte_id:$d}) "
                    "CREATE (a)-[:VIREMENT {tx_id:$id, montant:520.0}]->(b)",
                    s=src, d=dst, id=tx_id,
                )
            nb = r.incr(f"ops_minute:{src}")
            if nb == 1:
                r.expire(f"ops_minute:{src}", 60)
            if nb > SEUIL_OPS_PAR_MINUTE:
                r.sadd("alertes_minute", src)
        return {"compte": src, "ops_minute": int(r.get(f"ops_minute:{src}") or 0)}
    finally:
        mc.close()
        neo.close()
        r.close()


@app.post("/api/simuler-cycle")
def simuler_cycle():
    mc, db, neo, r = get_connections()
    try:
        etapes = [("CPT-016", "CPT-017", 9500.0), ("CPT-017", "CPT-018", 9300.0), ("CPT-018", "CPT-016", 9100.0)]
        for s_id, d_id, m in etapes:
            tx_id = f"TX-CYC-{uuid.uuid4().hex[:6].upper()}"
            db.transactions.insert_one({
                "tx_id": tx_id, "compte_source": s_id, "compte_dest": d_id,
                "montant": m, "motif": "Cycle simulé Web", "date": datetime.now(),
            })
            with neo.session() as s:
                s.run(
                    "MATCH (a:Compte {compte_id:$s}), (b:Compte {compte_id:$d}) "
                    "CREATE (a)-[:VIREMENT {tx_id:$id, montant:$m}]->(b)",
                    s=s_id, d=d_id, id=tx_id, m=m,
                )
        return {"cycle": "CPT-016 -> CPT-017 -> CPT-018 -> CPT-016"}
    finally:
        mc.close()
        neo.close()
        r.close()


HTML_PAGE = """<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8">
  <title>Sujet 8 — Détection de Fraude Bancaire</title>
  <style>
    body { font-family: system-ui, sans-serif; background: #0f172a; color: #f1f5f9; margin: 0; padding: 24px; }
    header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 22px; }
    h1 { margin: 0; font-size: 1.45rem; }
    .sub { color: #94a3b8; font-size: 0.9rem; margin-top: 4px; }
    .btns { display: flex; gap: 10px; flex-wrap: wrap; }
    button { padding: 9px 14px; border-radius: 8px; border: 1px solid #334155; background: #1e293b; color: #fff; cursor: pointer; font-weight: 600; }
    button.red { background: #dc2626; border-color: #dc2626; }
    button.blue { background: #0284c7; border-color: #0284c7; }
    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 14px; margin-bottom: 22px; }
    .kpi { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; }
    .kpi span { color: #94a3b8; font-size: 0.8rem; }
    .kpi strong { display: block; font-size: 1.7rem; margin-top: 4px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(480px, 1fr)); gap: 18px; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px; }
    .card h2 { margin: 0 0 12px 0; font-size: 1.05rem; }
    table { width: 100%; border-collapse: collapse; font-size: 0.86rem; }
    th, td { text-align: left; padding: 8px; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; }
    .crit { background: #dc2626; padding: 2px 8px; border-radius: 5px; font-weight: 700; }
    .elev { color: #f87171; font-weight: 700; }
    .mod { color: #fbbf24; font-weight: 700; }
    #msg { display: none; background: #065f46; padding: 10px 14px; border-radius: 8px; margin-bottom: 16px; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>🛡️ Détection de Fraude Bancaire (Persistance Polyglotte)</h1>
      <div class="sub">MongoDB (Clients/Comptes/Transactions) • Neo4j (Cycles Cypher) • Redis (Opérations/minute)</div>
    </div>
    <div class="btns">
      <button onclick="charger()">🔄 Actualiser</button>
      <button class="red" onclick="rafale()">⚡ Simuler Rafale Redis (CPT-015)</button>
      <button class="blue" onclick="cycle()">🔁 Injecter Cycle Neo4j (CPT-016..018)</button>
    </div>
  </header>
  <div id="msg"></div>

  <div class="kpis">
    <div class="kpi"><span>Clients (MongoDB)</span><strong id="k-cli">-</strong></div>
    <div class="kpi"><span>Comptes</span><strong id="k-cpt">-</strong></div>
    <div class="kpi"><span>Transactions</span><strong id="k-tx">-</strong></div>
    <div class="kpi"><span>Cycles détectés (Neo4j)</span><strong style="color:#38bdf8" id="k-cyc">-</strong></div>
    <div class="kpi"><span>Alertes >5 op/min (Redis)</span><strong style="color:#f87171" id="k-red">-</strong></div>
  </div>

  <div class="grid">
    <div class="card">
      <h2>🏆 Score de Risque par Compte (Bonus Multi-Bases)</h2>
      <table>
        <thead><tr><th>Compte</th><th>Titulaire</th><th>Score</th><th>Raisons détectées</th></tr></thead>
        <tbody id="t-risk"></tbody>
      </table>
    </div>

    <div class="card">
      <h2>🔁 Cycles de Virements Suspects (Neo4j / Cypher)</h2>
      <table>
        <thead><tr><th>Circuit circulaire</th><th>Montants (€)</th></tr></thead>
        <tbody id="t-cyc"></tbody>
      </table>
    </div>

    <div class="card">
      <h2>⚡ Comptes Dépassant 5 Opérations / Minute (Redis)</h2>
      <table>
        <thead><tr><th>Compte signalé</th><th>Compteur minute active</th><th>Expiration TTL</th></tr></thead>
        <tbody id="t-red"></tbody>
      </table>
    </div>

    <div class="card">
      <h2>📄 Top 6 des Plus Gros Émetteurs (MongoDB)</h2>
      <table>
        <thead><tr><th>Compte</th><th>Titulaire</th><th>Nb Virements</th><th>Total Émis (€)</th></tr></thead>
        <tbody id="t-mon"></tbody>
      </table>
    </div>
  </div>

  <script>
    function notif(txt) {
      const m = document.getElementById('msg');
      m.textContent = txt; m.style.display = 'block';
      setTimeout(() => m.style.display = 'none', 4000);
    }
    async function charger() {
      const r = await fetch('/api/dashboard');
      const d = await r.json();
      document.getElementById('k-cli').textContent = d.stats.clients;
      document.getElementById('k-cpt').textContent = d.stats.comptes;
      document.getElementById('k-tx').textContent = d.stats.transactions.toLocaleString('fr-FR');
      document.getElementById('k-cyc').textContent = d.stats.cycles;
      document.getElementById('k-red').textContent = d.stats.alertes_redis;

      document.getElementById('t-risk').innerHTML = d.risques.map(x => {
        const cls = x.score_risque >= 80 ? 'crit' : (x.score_risque >= 50 ? 'elev' : 'mod');
        return `<tr><td><b>${x.compte_id}</b></td><td>${x.titulaire}</td><td><span class="${cls}">${x.score_risque}/100</span></td><td>${(x.raisons_risque||[]).join(' + ')}</td></tr>`;
      }).join('');

      document.getElementById('t-cyc').innerHTML = d.cycles.map(c =>
        `<tr><td><b>${c.circuit.join(' → ')}</b></td><td>${c.montants.map(m => m.toLocaleString('fr-FR')+' €').join(' → ')}</td></tr>`
      ).join('');

      document.getElementById('t-red').innerHTML = d.alertes_redis.map(a =>
        `<tr><td><b style="color:#f87171">${a.compte_id}</b></td><td>${a.ops_actives > 0 ? a.ops_actives + ' op/min' : 'Expiré (>60s)'}</td><td>${a.ttl > 0 ? a.ttl + 's' : '0s'}</td></tr>`
      ).join('');

      document.getElementById('t-mon').innerHTML = d.top_mongo.map(m =>
        `<tr><td><b>${m.compte_id}</b></td><td>${m.titulaire}</td><td>${m.nb_tx}</td><td><b>${m.total.toLocaleString('fr-FR')} €</b></td></tr>`
      ).join('');
    }
    async function rafale() {
      const r = await fetch('/api/simuler-rafale', {method:'POST'});
      const d = await r.json();
      notif(`⚡ Rafale envoyée : ${d.compte} est à ${d.ops_minute} opérations sur la dernière minute !`);
      charger();
    }
    async function cycle() {
      const r = await fetch('/api/simuler-cycle', {method:'POST'});
      const d = await r.json();
      notif(`🔁 Nouveau cycle créé : ${d.cycle}`);
      charger();
    }
    charger();
  </script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
def accueil():
    return HTML_PAGE


if __name__ == "__main__":
    print("Interface Web disponible sur : http://127.0.0.1:8000")
    uvicorn.run(app, host="127.0.0.1", port=8000)
