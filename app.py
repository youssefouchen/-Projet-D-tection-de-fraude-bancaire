"""
INTERFACE WEB (Optionnelle pour la soutenance) — http://127.0.0.1:8000
Affiche visuellement les données de MongoDB, les cycles Cypher de Neo4j,
les alertes par minute de Redis (avec conservation du pic après 60s)
et le classement des scores de risque (+50 points par cycle).
"""

from datetime import datetime
import subprocess
import sys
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


def extraire_cycles_uniques(neo):
    """
    Retourne les cycles distincts de Neo4j sans explosion combinatoire :
    chaque virement (tx_id) ne peut appartenir qu'à un seul cycle.
    """
    with neo.session() as s:
        res = s.run("""
            MATCH cycle = (a:Compte)-[v:VIREMENT*3..4]->(a)
            WHERE ALL(rel IN v WHERE rel.montant >= 3000)
              AND ALL(n IN nodes(cycle)[1..-1] WHERE a.compte_id < n.compte_id)
            RETURN [n IN nodes(cycle) | n.compte_id] AS circuit,
                   [rel IN v | rel.montant] AS montants,
                   [rel IN v | rel.tx_id] AS tx_ids
            ORDER BY tx_ids[0], tx_ids[1], tx_ids[2]
        """)
        tx_utilisees = set()
        cycles = []
        for rec in res:
            tids = rec["tx_ids"]
            comptes_uniques = rec["circuit"][:-1]
            if not any(t in tx_utilisees for t in tids) and len(set(comptes_uniques)) == len(tids):
                tx_utilisees.update(tids)
                cycles.append({
                    "circuit": rec["circuit"],
                    "montants": rec["montants"],
                    "tx_ids": tids,
                })
        return cycles


def recalculer_scores(db, neo, r, cycles=None):
    if cycles is None:
        cycles = extraire_cycles_uniques(neo)

    # Compter le nombre de cycles par compte (+50 points pour CHAQUE cycle)
    nb_cycles_par_compte = {}
    for cyc in cycles:
        for cid in cyc["circuit"][:-1]:
            nb_cycles_par_compte[cid] = nb_cycles_par_compte.get(cid, 0) + 1

    comptes_rafale = set(r.smembers("alertes_minute"))
    comptes_gros = set(db.transactions.distinct("compte_source", {"montant": {"$gte": 5000}}))

    r.delete("classement_risque")
    for cpt in db.comptes.find():
        cid = cpt["compte_id"]
        score, raisons = 0, []

        nb_c = nb_cycles_par_compte.get(cid, 0)
        if nb_c > 0:
            pts_c = 50 * nb_c
            score += pts_c
            raisons.append(f"{nb_c} cycle(s) Neo4j (+{pts_c})")

        if cid in comptes_rafale:
            pic = r.hget("pics_minute", cid)
            detail_pic = f" ({pic} op/min)" if pic else ""
            score += 30
            raisons.append(f"Rafale Redis{detail_pic} (+30)")

        if cid in comptes_gros:
            score += 20
            raisons.append("Virement >=5000€ (+20)")

        db.comptes.update_one(
            {"compte_id": cid},
            {"$set": {"score_risque": score, "raisons_risque": raisons}},
        )
        if score > 0:
            r.zadd("classement_risque", {cid: score})


@app.get("/api/dashboard")
def api_dashboard():
    mc, db, neo, r = get_connections()
    try:
        cycles = extraire_cycles_uniques(neo)
        recalculer_scores(db, neo, r, cycles=cycles)

        # Alertes Redis : garde le record d'opérations/min même après l'expiration des 60s
        alertes_redis = []
        for cid in sorted(r.smembers("alertes_minute")):
            nb = r.get(f"ops_minute:{cid}")
            ttl = r.ttl(f"ops_minute:{cid}")
            ops_actives = int(nb) if nb else 0
            pic_enregistre = int(r.hget("pics_minute", cid) or ops_actives or 0)
            if ops_actives > pic_enregistre:
                pic_enregistre = ops_actives
                r.hset("pics_minute", cid, pic_enregistre)

            alertes_redis.append({
                "compte_id": cid,
                "pic_minute": pic_enregistre,
                "ops_actives": ops_actives,
                "ttl": ttl if ttl > 0 else 0,
            })

        # Top émetteurs MongoDB
        top_mongo = list(db.transactions.aggregate([
            {"$group": {"_id": "$compte_source", "nb_tx": {"$sum": 1}, "total": {"$sum": "$montant"}}},
            {"$sort": {"total": -1}},
            {"$limit": 6},
            {"$lookup": {"from": "comptes", "localField": "_id", "foreignField": "compte_id", "as": "info"}},
            {"$unwind": "$info"},
            {"$project": {"_id": 0, "compte_id": "$_id", "titulaire": "$info.titulaire", "nb_tx": 1, "total": {"$round": ["$total", 2]}}},
        ]))

        # Tous les comptes ayant un score > 0 (triés du plus risqué au moins risqué)
        risques = list(
            db.comptes.find(
                {"score_risque": {"$gt": 0}},
                {"_id": 0, "compte_id": 1, "titulaire": 1, "score_risque": 1, "raisons_risque": 1},
            ).sort([("score_risque", -1), ("compte_id", 1)]).limit(30)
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
        base_num = db.transactions.count_documents({})
        for i in range(1, 8):
            tx_id = f"TX-RAFWEB-{base_num + i:05d}"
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
                ancien_pic = int(r.hget("pics_minute", src) or 0)
                if nb > ancien_pic:
                    r.hset("pics_minute", src, nb)

        recalculer_scores(db, neo, r)
        ops_actuelles = int(r.get(f"ops_minute:{src}") or 0)
        pic = int(r.hget("pics_minute", src) or ops_actuelles)
        return {"compte": src, "ops_minute": ops_actuelles, "pic_minute": pic}
    finally:
        mc.close()
        neo.close()
        r.close()


@app.post("/api/simuler-cycle")
def simuler_cycle():
    mc, db, neo, r = get_connections()
    try:
        base_num = db.transactions.count_documents({})
        etapes = [
            ("CPT-016", "CPT-017", 9500.0),
            ("CPT-017", "CPT-018", 9300.0),
            ("CPT-018", "CPT-016", 9100.0),
        ]
        for idx, (s_id, d_id, m) in enumerate(etapes, 1):
            tx_id = f"TX-CYCWEB-{base_num + idx:05d}"
            db.transactions.insert_one({
                "tx_id": tx_id, "compte_source": s_id, "compte_dest": d_id,
                "montant": m, "motif": "Cycle simulé Web", "date": datetime.now(),
            })
            db.comptes.update_one({"compte_id": s_id}, {"$inc": {"solde": -m}})
            db.comptes.update_one({"compte_id": d_id}, {"$inc": {"solde": m}})
            with neo.session() as s:
                s.run(
                    "MATCH (a:Compte {compte_id:$s}), (b:Compte {compte_id:$d}) "
                    "CREATE (a)-[:VIREMENT {tx_id:$id, montant:$m}]->(b)",
                    s=s_id, d=d_id, id=tx_id, m=m,
                )

        cycles = extraire_cycles_uniques(neo)
        recalculer_scores(db, neo, r, cycles=cycles)
        cpt16 = db.comptes.find_one({"compte_id": "CPT-016"}, {"_id": 0, "score_risque": 1})
        return {
            "cycle": "CPT-016 -> CPT-017 -> CPT-018 -> CPT-016",
            "total_cycles": len(cycles),
            "nouveau_score_cpt016": cpt16["score_risque"] if cpt16 else 0,
        }
    finally:
        mc.close()
        neo.close()
        r.close()


@app.post("/api/reinitialiser")
def reinitialiser():
    subprocess.run([sys.executable, "1_charger_donnees.py"], check=True)
    subprocess.run([sys.executable, "3_score_risque_bonus.py"], check=True)
    return {"ok": True}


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
    button:hover { opacity: 0.92; }
    button.red { background: #dc2626; border-color: #dc2626; }
    button.blue { background: #0284c7; border-color: #0284c7; }
    button.gray { background: #334155; border-color: #475569; }
    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 14px; margin-bottom: 22px; }
    .kpi { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 14px; }
    .kpi span { color: #94a3b8; font-size: 0.8rem; }
    .kpi strong { display: block; font-size: 1.7rem; margin-top: 4px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(480px, 1fr)); gap: 18px; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px; max-height: 420px; overflow-y: auto; }
    .card h2 { margin: 0 0 12px 0; font-size: 1.05rem; position: sticky; top: 0; background: #1e293b; padding-bottom: 6px; }
    table { width: 100%; border-collapse: collapse; font-size: 0.86rem; }
    th, td { text-align: left; padding: 8px; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; }
    .crit { background: #dc2626; padding: 2px 8px; border-radius: 5px; font-weight: 700; }
    .elev { color: #f87171; font-weight: 700; }
    .mod { color: #fbbf24; font-weight: 700; }
    .pill-pic { background: rgba(239,68,68,0.2); color: #fca5a5; padding: 2px 8px; border-radius: 999px; font-weight: 700; }
    #msg { display: none; background: #065f46; padding: 10px 14px; border-radius: 8px; margin-bottom: 16px; font-weight: 600; }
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
      <button class="gray" onclick="resetDb()">🗄️ Réinitialiser la base</button>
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
      <h2>🏆 Score de Risque par Compte (+50 pts / cycle)</h2>
      <table>
        <thead><tr><th>Compte</th><th>Titulaire</th><th>Score</th><th>Raisons détectées</th></tr></thead>
        <tbody id="t-risk"></tbody>
      </table>
    </div>

    <div class="card">
      <h2>🔁 Cycles de Virements Suspects (Neo4j / Cypher)</h2>
      <table>
        <thead><tr><th>#</th><th>Circuit circulaire</th><th>Montants (€)</th></tr></thead>
        <tbody id="t-cyc"></tbody>
      </table>
    </div>

    <div class="card">
      <h2>⚡ Comptes Dépassant 5 Opérations / Minute (Redis)</h2>
      <table>
        <thead><tr><th>Compte signalé</th><th>Record sur 1 min</th><th>Fenêtre active (TTL 60s)</th></tr></thead>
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
    let timerRefresh = null;

    function notif(txt) {
      const m = document.getElementById('msg');
      m.textContent = txt; m.style.display = 'block';
      setTimeout(() => m.style.display = 'none', 4500);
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
        return `<tr><td><b>${x.compte_id}</b></td><td>${x.titulaire}</td><td><span class="${cls}">${x.score_risque} pts</span></td><td>${(x.raisons_risque||[]).join(' + ')}</td></tr>`;
      }).join('');

      document.getElementById('t-cyc').innerHTML = d.cycles.map((c, idx) =>
        `<tr><td>#${idx + 1}</td><td><b>${c.circuit.join(' → ')}</b></td><td>${c.montants.map(m => m.toLocaleString('fr-FR')+' €').join(' → ')}</td></tr>`
      ).join('');

      let hasActiveTtl = false;
      document.getElementById('t-red').innerHTML = d.alertes_redis.map(a => {
        if (a.ttl > 0) hasActiveTtl = true;
        const picTxt = a.pic_minute > 0 ? `${a.pic_minute} op/min` : '> 5 op/min';
        const liveTxt = a.ttl > 0
          ? `<span style="color:#4ade80">${a.ops_actives} op en cours (expire dans ${a.ttl}s)</span>`
          : `<span style="color:#94a3b8">Fenêtre 60s terminée (TTL 0s)</span>`;
        return `<tr><td><b style="color:#f87171">${a.compte_id}</b></td><td><span class="pill-pic">${picTxt}</span></td><td>${liveTxt}</td></tr>`;
      }).join('');

      document.getElementById('t-mon').innerHTML = d.top_mongo.map(m =>
        `<tr><td><b>${m.compte_id}</b></td><td>${m.titulaire}</td><td>${m.nb_tx}</td><td><b>${m.total.toLocaleString('fr-FR')} €</b></td></tr>`
      ).join('');

      // Rafraîchit automatiquement le compte à rebours TTL tant qu'une fenêtre de 60s est active
      if (timerRefresh) clearTimeout(timerRefresh);
      if (hasActiveTtl) {
        timerRefresh = setTimeout(charger, 2000);
      }
    }

    async function rafale() {
      const r = await fetch('/api/simuler-rafale', {method:'POST'});
      const d = await r.json();
      notif(`⚡ Rafale envoyée : ${d.compte} a atteint ${d.ops_minute} op/min (Record conservé : ${d.pic_minute} op/min) !`);
      charger();
    }

    async function cycle() {
      const r = await fetch('/api/simuler-cycle', {method:'POST'});
      const d = await r.json();
      notif(`🔁 +1 Cycle ajouté (${d.cycle}) — Nouveau score de CPT-016..018 : ${d.nouveau_score_cpt016} pts !`);
      charger();
    }

    async function resetDb() {
      notif('⏳ Réinitialisation propre des 5 027 transactions en cours...');
      await fetch('/api/reinitialiser', {method:'POST'});
      notif('✅ Base réinitialisée avec succès !');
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
    uvicorn.run("app:app", host="127.0.0.1", port=8000, reload=True)
