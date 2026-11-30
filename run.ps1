# Lancement complet du projet — Sujet 8 : Détection de fraude bancaire
Write-Host "=== Démarrage des 3 bases Docker (MongoDB, Neo4j, Redis) ===" -ForegroundColor Cyan
docker compose up -d
if ($LASTEXITCODE -ne 0) {
    Write-Host "Erreur : Ouvrez d'abord Docker Desktop puis relancez .\run.ps1" -ForegroundColor Red
    exit 1
}

Write-Host "`n=== Exécution des 3 scripts du projet ===" -ForegroundColor Cyan
.\.venv\Scripts\python.exe 1_charger_donnees.py
if ($LASTEXITCODE -ne 0) { exit 1 }

.\.venv\Scripts\python.exe 2_requetes_et_fraude.py
if ($LASTEXITCODE -ne 0) { exit 1 }

.\.venv\Scripts\python.exe 3_score_risque_bonus.py
