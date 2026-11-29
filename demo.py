"""
Script principal de démonstration complète — Sujet 8 : Détection de fraude bancaire.

Exécute de bout en bout :
  1. Vérification des connexions aux 3 bases Docker (MongoDB, Neo4j, Redis)
  2. Génération et chargement de +6 000 transactions réalistes + fraudes injectées
  3. Exécution d'au moins 2 requêtes par base (MongoDB, Neo4j/Cypher, Redis)
  4. Démonstration du flux inter-bases sur une rafale en direct
  5. Calcul et affichage du score de risque par compte (Fonctionnalité avancée)
"""

import argparse
import sys
import time

from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box

from src import config
from src.db import DatabaseManager
from src.generator import seed_all_databases
from src.fraud_service import FraudDetectionService

console = Console()


def run_demo(skip_seed: bool = False, num_tx: int = config.DEFAULT_NUM_NORMAL_TRANSACTIONS) -> None:
    console.print(
        Panel.fit(
            "[bold cyan]SUJET 8 — DÉTECTION DE FRAUDE BANCAIRE (PERSISTANCE POLYGLOTTE)[/bold cyan]\n"
            "[white]MongoDB (Clients/Comptes/Transactions) • Neo4j (Graphe des virements) • Redis (Cadence/minute)[/white]",
            border_style="cyan",
        )
    )

    db = DatabaseManager()
    try:
        # ---------------------------------------------------------------------
        # Étape 1 : Connexion aux 3 bases NoSQL
        # ---------------------------------------------------------------------
        console.print("\n[bold yellow]1. Vérification des connexions aux conteneurs Docker (attente si démarrage en cours)...[/bold yellow]")
        status = db.wait_until_ready(timeout_sec=60)
        for name, ok in status.items():
            badge = "[bold green]CONNECTÉ[/bold green]" if ok else "[bold red]ERREUR[/bold red]"
            console.print(f"   • {name.upper():<10} : {badge}")

        service = FraudDetectionService(db)

        # ---------------------------------------------------------------------
        # Étape 2 : Chargement du jeu de données réaliste (+6 000 transactions)
        # ---------------------------------------------------------------------
        if not skip_seed:
            console.print(
                f"\n[bold yellow]2. Génération et chargement du jeu de données réaliste "
                f"({config.DEFAULT_NUM_CLIENTS} clients, {config.DEFAULT_NUM_ACCOUNTS} comptes, "
                f"~{num_tx + 50} transactions)...[/bold yellow]"
            )
            t0 = time.perf_counter()
            stats = seed_all_databases(db, num_normal_tx=num_tx)
            elapsed = time.perf_counter() - t0
            console.print(
                f"   [green]✓ Chargement terminé en {elapsed:.2f}s[/green] : "
                f"[bold]{stats['clients']}[/bold] clients, "
                f"[bold]{stats['accounts']}[/bold] comptes, "
                f"[bold]{stats['transactions_total']}[/bold] transactions "
                f"(dont {stats['injected_cycles']} cycles suspects et "
                f"{stats['velocity_attackers']} rafales > {config.MAX_OPS_PER_MINUTE} op/min)."
            )
        else:
            console.print("\n[bold yellow]2. Chargement ignoré (--skip-seed) : utilisation des données existantes.[/bold yellow]")

        # ---------------------------------------------------------------------
        # Étape 3 : Requêtes MONGODB (au moins 2 requêtes)
        # ---------------------------------------------------------------------
        console.print("\n[bold magenta]3. REQUÊTES MONGODB (Référentiel clients, comptes et transactions)[/bold magenta]")

        # Requête MongoDB #1 : Top émetteurs par agrégation ($group + $lookup)
        top_senders = service.get_mongo_top_senders(limit=6)
        t_mongo1 = Table(
            title="Requête MongoDB #1 — Agrégation des plus gros comptes émetteurs ($group + $lookup)",
            box=box.ROUNDED,
        )
        t_mongo1.add_column("IBAN", style="cyan")
        t_mongo1.add_column("Titulaire")
        t_mongo1.add_column("Type")
        t_mongo1.add_column("Ville")
        t_mongo1.add_column("Nb Tx", justify="right")
        t_mongo1.add_column("Total émis (€)", justify="right", style="bold yellow")
        t_mongo1.add_column("Max Tx (€)", justify="right")
        for row in top_senders:
            t_mongo1.add_row(
                row["iban"],
                str(row.get("holder_name") or "-"),
                str(row.get("account_type") or "-"),
                str(row.get("city") or "-"),
                str(row["tx_count"]),
                f"{row['total_sent']:,.2f}",
                f"{row['max_tx']:,.2f}",
            )
        console.print(t_mongo1)

        # Requête MongoDB #2 : Transactions de montant élevé (>= 5 000 €)
        high_txs = service.get_mongo_high_value_transactions(limit=6)
        t_mongo2 = Table(
            title=f"Requête MongoDB #2 — Virements unitaires élevés (>= {config.HIGH_AMOUNT_THRESHOLD:,.0f} €)",
            box=box.ROUNDED,
        )
        t_mongo2.add_column("ID Tx", style="dim")
        t_mongo2.add_column("Compte Émetteur", style="cyan")
        t_mongo2.add_column("Compte Bénéficiaire", style="cyan")
        t_mongo2.add_column("Montant (€)", justify="right", style="bold red")
        t_mongo2.add_column("Canal")
        t_mongo2.add_column("Motif")
        for tx in high_txs:
            t_mongo2.add_row(
                tx["tx_id"],
                tx["from_iban"],
                tx["to_iban"],
                f"{tx['amount']:,.2f}",
                tx["channel"],
                tx["label"],
            )
        console.print(t_mongo2)

        # ---------------------------------------------------------------------
        # Étape 4 : Requêtes NEO4J / CYPHER (Détection de cycles & mules)
        # ---------------------------------------------------------------------
        console.print("\n[bold green]4. REQUÊTES NEO4J / CYPHER (Graphe des virements entre comptes)[/bold green]")

        # Requête Neo4j #1 : Retrouver les cycles de virements suspects avec Cypher
        cycles = service.detect_suspicious_cycles()
        t_neo1 = Table(
            title=f"Requête Neo4j #1 (Cypher) — Cycles de virements suspects détectés ({len(cycles)} cycles)",
            box=box.ROUNDED,
        )
        t_neo1.add_column("Initiateur", style="bold red")
        t_neo1.add_column("Taille", justify="center")
        t_neo1.add_column("Chaîne circulaire des comptes (IBAN finaux)")
        t_neo1.add_column("Montants successifs (€)", style="yellow")
        t_neo1.add_column("Durée", justify="right")

        for c in cycles:
            short_chain = " -> ".join(f"...{iban[-6:]}" for iban in c["iban_chain"])
            amt_chain = " -> ".join(f"{a:,.0f}€" for a in c["amounts"])
            t_neo1.add_row(
                f"{c['initiator_iban']}\n({c['initiator_name']})",
                f"{c['cycle_length']} sauts",
                short_chain,
                amt_chain,
                f"{c['duration_minutes']} min",
            )
        console.print(t_neo1)

        # Requête Neo4j #2 : Détection des comptes mules / rebonds financiers
        mules = service.detect_mule_accounts(limit=6)
        t_neo2 = Table(
            title="Requête Neo4j #2 (Cypher) — Comptes intermédiaires à fort transit ('Mules financières')",
            box=box.ROUNDED,
        )
        t_neo2.add_column("IBAN", style="cyan")
        t_neo2.add_column("Titulaire")
        t_neo2.add_column("Entrées", justify="right")
        t_neo2.add_column("Sorties", justify="right")
        t_neo2.add_column("Total Reçu (€)", justify="right")
        t_neo2.add_column("Total Réémis (€)", justify="right")
        t_neo2.add_column("Ratio Sortie/Entrée", justify="right", style="bold yellow")
        for m in mules:
            t_neo2.add_row(
                m["iban"],
                str(m["holder_name"]),
                str(m["in_tx_count"]),
                str(m["out_tx_count"]),
                f"{m['total_in']:,.2f}",
                f"{m['total_out']:,.2f}",
                f"{m['pass_through_ratio']:.2f}",
            )
        console.print(t_neo2)

        # ---------------------------------------------------------------------
        # Étape 5 : Requêtes REDIS (Cadence d'opérations sur la dernière minute)
        # ---------------------------------------------------------------------
        console.print("\n[bold red]5. REQUÊTES REDIS (Nombre d'opérations par compte sur la dernière minute)[/bold red]")

        # Requête Redis #1 : Comptes ayant dépassé le seuil par minute
        alerts = service.get_redis_velocity_alerts()
        t_redis1 = Table(
            title=f"Requête Redis #1 — Alertes de cadence (> {config.MAX_OPS_PER_MINUTE} opérations / minute)",
            box=box.ROUNDED,
        )
        t_redis1.add_column("IBAN Signalé", style="bold red")
        t_redis1.add_column("Pic Op/min", justify="right", style="bold yellow")
        t_redis1.add_column("Opérations actives (60s)", justify="right")
        t_redis1.add_column("Seuil autorisé", justify="right")
        t_redis1.add_column("Dernière Tx", style="dim")
        t_redis1.add_column("Dernier montant (€)", justify="right")

        for a in alerts:
            t_redis1.add_row(
                a["iban"],
                str(a["peak_ops_per_min"]),
                str(a["current_window_ops"]),
                f"{a['threshold']} / min",
                a.get("last_tx_id", "-"),
                f"{float(a.get('last_amount', 0)):,.2f}",
            )
        console.print(t_redis1)

        # Requête Redis #2 : Classement en direct de tous les comptes actifs sur la dernière minute
        active_last_min = service.get_redis_most_active_last_minute(top_n=8)
        t_redis2 = Table(
            title="Requête Redis #2 — Top des comptes actifs sur la fenêtre glissante de 60s (ZREVRANGE)",
            box=box.ROUNDED,
        )
        t_redis2.add_column("IBAN", style="cyan")
        t_redis2.add_column("Opérations (60 dernières sec)", justify="right")
        t_redis2.add_column("Statut Temps Réel")
        for entry in active_last_min:
            statut = (
                "[bold red]ALERTE DÉPASSEMENT[/bold red]"
                if entry["exceeds_limit"]
                else "[green]NORMAL (<= seuil)[/green]"
            )
            t_redis2.add_row(entry["iban"], str(entry["ops_last_minute"]), statut)
        console.print(t_redis2)

        # ---------------------------------------------------------------------
        # Étape 6 : FONCTIONNALITÉ AVANCÉE — Score de risque simple par compte
        # ---------------------------------------------------------------------
        console.print(
            "\n[bold cyan]6. FONCTIONNALITÉ AVANCÉE (BONUS) — Score de risque multi-bases par compte[/bold cyan]"
        )
        scored_accounts = service.compute_all_risk_scores()

        t_risk = Table(
            title="Top 12 des comptes à risque (Croisement Neo4j + Redis + MongoDB)",
            box=box.DOUBLE_EDGE,
        )
        t_risk.add_column("IBAN", style="cyan")
        t_risk.add_column("Titulaire")
        t_risk.add_column("Score / 100", justify="right", style="bold")
        t_risk.add_column("Niveau")
        t_risk.add_column("Facteurs déclencheurs (Origine NoSQL)")

        level_colors = {
            "CRITIQUE": "bold white on red",
            "ÉLEVÉ": "bold red",
            "MODÉRÉ": "yellow",
            "FAIBLE": "green",
        }
        for acc in scored_accounts[:12]:
            style = level_colors.get(acc["risk_level"], "white")
            t_risk.add_row(
                acc["iban"],
                acc["holder_name"],
                str(acc["risk_score"]),
                f"[{style}]{acc['risk_level']}[/{style}]",
                " + ".join(acc["risk_reasons"]) if acc["risk_reasons"] else "Aucun signal",
            )
        console.print(t_risk)

        console.print(
            Panel(
                "[bold green]✓ Démonstration complète exécutée avec succès ![/bold green]\n"
                "• Interface Neo4j Browser : http://localhost:7474 (identifiants : neo4j / fraudpassword123)\n"
                "• Menu interactif CLI     : python cli.py\n"
                "• Tableau de bord Web     : python app.py (http://localhost:8000)",
                border_style="green",
            )
        )

    except Exception as exc:
        console.print(f"\n[bold red]Erreur lors de l'exécution :[/bold red] {exc}")
        console.print(
            "[yellow]Vérifiez que les conteneurs sont lancés avec :[/yellow] [bold]docker compose up -d[/bold]"
        )
        sys.exit(1)
    finally:
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Démonstration Sujet 8 — Détection de fraude bancaire")
    parser.add_argument("--skip-seed", action="store_true", help="Ne pas régénérer le jeu de données")
    parser.add_argument(
        "--tx-count",
        type=int,
        default=config.DEFAULT_NUM_NORMAL_TRANSACTIONS,
        help="Nombre de transactions normales à générer (défaut: 6000)",
    )
    args = parser.parse_args()
    run_demo(skip_seed=args.skip_seed, num_tx=args.tx_count)
