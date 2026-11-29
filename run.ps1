# Script de lancement complet — Sujet 8 : Détection de fraude bancaire
Write-Host "=== 1. Démarrage des conteneurs NoSQL (MongoDB, Neo4j, Redis) ===" -ForegroundColor Cyan
docker compose up -d
if ($LASTEXITCODE -ne 0) {
    Write-Host "Erreur : Assurez-vous que Docker Desktop est ouvert et démarré." -ForegroundColor Red
    exit 1
}

Write-Host "`n=== 2. Exécution de la démonstration complète (+6 000 transactions, requêtes & score de risque) ===" -ForegroundColor Cyan
.\.venv\Scripts\python.exe demo.py
