"""Menu interactif CLI pour tester en direct les fonctionnalités du Sujet 8 lors d'une soutenance."""

from datetime import datetime, timedelta, timezone
from rich.console import Console
from rich.panel import Panel
from rich.prompt import Prompt, FloatPrompt, IntPrompt
from rich.table import Table
from rich import box

from src import config
from src.db import DatabaseManager
from src.fraud_service import FraudDetectionService
from src.generator import seed_all_databases

console = Console()


def show_dossier(service: FraudDetectionService, iban: str) -> None:
    dossier = service.get_mongo_account_dossier(iban)
    if not dossier:
        console.print(f"[red]Compte introuvable : {iban}[/red]")
        return

    acc = dossier["account"]
    cli = dossier["client"] or {}
    console.print(
        Panel(
            f"[bold cyan]IBAN :[/bold cyan] {acc['iban']}\n"
            f"[bold]Titulaire :[/bold] {acc['holder_name']} ({cli.get('profession', '-')}, {cli.get('city', '-')})\n"
            f"[bold]Type :[/bold] {acc['account_type']} | [bold]Solde :[/bold] {acc['balance']:,.2f} EUR\n"
            f"[bold]Score de risque :[/bold] {acc.get('risk_score', 0)}/100 ({acc.get('risk_level', 'FAIBLE')})\n"
            f"[bold]Motifs :[/bold] {', '.join(acc.get('risk_reasons', [])) or 'Aucun'}",
            title="Dossier Compte & KYC (MongoDB)",
            border_style="cyan",
        )
    )

    subgraph = service.get_account_subgraph(iban)
    table = Table(title="Dernières relations dans le graphe (Neo4j)", box=box.SIMPLE_HEAVY)
    table.add_column("Tx ID")
    table.add_column("Émetteur")
    table.add_column("Bénéficiaire")
    table.add_column("Montant (€)", justify="right")
    for rel in subgraph[:8]:
        table.add_row(rel["tx_id"], rel["from_iban"], rel["to_iban"], f"{rel['amount']:,.2f}")
    console.print(table)


def interactive_menu() -> None:
    db = DatabaseManager()
    service = FraudDetectionService(db)

    try:
        db.verify_connections()
    except Exception as exc:
        console.print(f"[bold red]Impossible de joindre les bases Docker :[/bold red] {exc}")
        console.print("Lancez d'abord : [bold]docker compose up -d[/bold]")
        return

    while True:
        console.print(
            Panel(
                "[1] Charger / Réinitialiser le jeu de données (+6 000 transactions)\n"
                "[2] Détecter les cycles de virements suspects (Neo4j Cypher)\n"
                "[3] Afficher les comptes dépassant le seuil d'opérations/minute (Redis)\n"
                "[4] Simuler une RAFALE de virements en direct sur un compte (Test Redis)\n"
                "[5] Injecter un nouveau CYCLE de virements en direct (Test Neo4j)\n"
                "[6] Calculer et afficher le classement des scores de risque (Bonus)\n"
                "[7] Consulter le dossier complet d'un compte IBAN (MongoDB + Neo4j)\n"
                "[0] Quitter",
                title="[bold cyan]Menu Interactif — Détection de Fraude Bancaire[/bold cyan]",
                border_style="cyan",
            )
        )

        choice = Prompt.ask("Votre choix", choices=["0", "1", "2", "3", "4", "5", "6", "7"], default="2")

        if choice == "0":
            break

        elif choice == "1":
            stats = seed_all_databases(db)
            console.print(f"[green]✓ Données rechargées : {stats}[/green]")

        elif choice == "2":
            cycles = service.detect_suspicious_cycles()
            console.print(f"[bold green]{len(cycles)} cycle(s) suspect(s) trouvé(s) via Cypher :[/bold green]")
            for idx, c in enumerate(cycles, 1):
                chain_str = " -> ".join(c["iban_chain"])
                console.print(
                    f"  {idx}. [bold red]Initiateur {c['initiator_iban']}[/bold red] ({c['initiator_name']}) | "
                    f"{c['cycle_length']} sauts en {c['duration_minutes']} min | "
                    f"Montants : {c['amounts']}\n     Chaîne : {chain_str}"
                )

        elif choice == "3":
            alerts = service.get_redis_velocity_alerts()
            if not alerts:
                console.print("[green]Aucune alerte de vélocité enregistrée.[/green]")
            for a in alerts:
                console.print(
                    f"  • [bold red]{a['iban']}[/bold red] : pic = [yellow]{a['peak_ops_per_min']} op/min[/yellow] "
                    f"(seuil = {a['threshold']}/min, fenêtre active = {a['current_window_ops']} op)"
                )

        elif choice == "4":
            sample_accs = list(db.mongo_db.accounts.find({}, {"iban": 1}).limit(25))
            default_from = sample_accs[18]["iban"] if len(sample_accs) > 18 else ""
            default_to = sample_accs[19]["iban"] if len(sample_accs) > 19 else ""
            from_iban = Prompt.ask("IBAN émetteur", default=default_from)
            to_iban = Prompt.ask("IBAN bénéficiaire", default=default_to)
            count = IntPrompt.ask("Nombre de virements consécutifs (< 60s)", default=7)
            amount = FloatPrompt.ask("Montant par virement (€)", default=650.0)

            for i in range(1, count + 1):
                res = service.process_transfer(
                    from_iban=from_iban,
                    to_iban=to_iban,
                    amount=amount,
                    label=f"Rafale test #{i}",
                    channel="INSTANT_SEPA",
                )
                flag = (
                    "[bold red]🚨 ALERTE SEUIL DÉPASSÉ ![/bold red]"
                    if res["velocity_alert"]
                    else "[green]OK[/green]"
                )
                console.print(
                    f"  Tx #{i} ({res['tx_id']}) -> Compteur Redis 60s = [bold]{res['ops_last_minute']}[/bold] op/min {flag}"
                )
            service.compute_all_risk_scores()

        elif choice == "5":
            sample_accs = list(db.mongo_db.accounts.find({}, {"iban": 1}).skip(40).limit(3))
            if len(sample_accs) < 3:
                console.print("[red]Veuillez d'abord charger le jeu de données (option 1).[/red]")
                continue
            a1, a2, a3 = sample_accs[0]["iban"], sample_accs[1]["iban"], sample_accs[2]["iban"]
            amt = FloatPrompt.ask("Montant initial du carrousel (€)", default=12000.0)
            t_base = datetime.now(timezone.utc)
            hops = [
                (a1, a2, amt, t_base),
                (a2, a3, round(amt * 0.98, 2), t_base + timedelta(seconds=10)),
                (a3, a1, round(amt * 0.96, 2), t_base + timedelta(seconds=20)),
            ]
            for s, d, m, dt_hop in hops:
                service.process_transfer(s, d, m, label="Carrousel injecté CLI", channel="INSTANT_SEPA", dt=dt_hop)
            service.compute_all_risk_scores()
            console.print(
                f"[bold green]✓ Cycle injecté : {a1} -> {a2} -> {a3} -> {a1} ! "
                f"Vérifiez-le avec l'option [2].[/bold green]"
            )

        elif choice == "6":
            scored = service.compute_all_risk_scores()
            for row in scored[:10]:
                console.print(
                    f"  • [cyan]{row['iban']}[/cyan] ({row['holder_name']}) : "
                    f"[bold]{row['risk_score']}/100[/bold] [{row['risk_level']}] — {', '.join(row['risk_reasons'])}"
                )

        elif choice == "7":
            sample_acc = db.mongo_db.accounts.find_one({"risk_score": {"$gt": 0}}) or db.mongo_db.accounts.find_one()
            default_iban = sample_acc["iban"] if sample_acc else ""
            iban = Prompt.ask("IBAN à inspecter", default=default_iban)
            show_dossier(service, iban)

    db.close()


if __name__ == "__main__":
    interactive_menu()
