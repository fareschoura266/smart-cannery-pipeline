#!/usr/bin/env python
"""Validation de la structure du workflow CI — exécuté par la CI elle-même.

Un workflow GitHub Actions mal formé est refusé **sans message** : le job ne
s'exécute simplement pas, et la protection de branche passe au vert sans avoir
rien vérifié. C'est le défaut le plus dangereux d'une intégration continue,
parce qu'il est impossible à distinguer d'une CI qui réussit.

Un défaut particulier mérite d'être nommé, car il a été réellement commis sur ce
projet : une clé `pull_request:` **indentée sous** `push:` devient un paramètre
de `push`. GitHub ignore une clé inconnue dans un déclencheur, ne signale
rien, et la CI ne se déclenche alors **plus jamais sur une Pull Request** — donc
jamais sur la branche de destination, donc jamais avant fusion. Le pipeline
reste au vert, et personne n'évalue jamais le code.

Ce contrôle vérifie :

1. les jobs attendus existent, avec les bonnes dépendances ;
2. `pull_request` est bien un déclencheur de premier niveau ;
3. le job de tests exécute réellement `pytest` (exigence du cahier des charges) ;
4. chaque job a un `timeout-minutes` — sans lui, un blocage consomme le quota du
   runner jusqu'à l'annulation par défaut de six heures.

Utilisation :
    python scripts/check_ci_structure.py
"""

from __future__ import annotations

import sys
from pathlib import Path

try:
    import yaml
except ImportError:  # pragma: no cover - dependance d'interpretation
    print("PyYAML absent : impossible de valider le workflow.")
    sys.exit(1)

WORKFLOW = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml"

#: Jobs attendus sur ce projet.
JOBS_ATTENDUS = {"tests", "spark", "infra", "report"}

#: Déclencheurs sans lesquels la CI perdrait une partie de sa valeur.
#: `pull_request` est indispensable : sans lui, rien n'est vérifié avant la
#: fusion, puisque le push sur la branche de destination peut être omis.
TRIGGERS_ATTENDUS = {"push", "pull_request"}

#: Le job de tests doit lancer pytest : c'est l'exigence explicite du projet.
JOB_TESTS = "tests"
MOTS_CLES_PYTEST = ("pytest",)


def main() -> int:
    if not WORKFLOW.exists():
        print(f"ECHEC : workflow introuvable : {WORKFLOW}")
        return 1

    document = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))

    # PyYAML applique la règle YAML 1.1, qui interprète la clé `on:` comme le
    # booléen `True`. C'est une particularité du langage de parsing, pas une
    # erreur du fichier : les deux lectures doivent être tentées.
    declencheurs = document.get(True)
    if declencheurs is None:
        declencheurs = document.get("on", {})

    jobs = document.get("jobs", {})

    print(f"Fichier       : {WORKFLOW.relative_to(WORKFLOW.parents[2])}")
    print(f"Declencheurs  : {sorted(declencheurs)}")
    print(f"Jobs          : {len(jobs)}")
    print()

    anomalies: list[str] = []

    # --- 1. Declencheurs de premier niveau ---------------------------------
    for declencheur in sorted(TRIGGERS_ATTENDUS - set(declencheurs)):
        anomalies.append(
            f"declencheur '{declencheur}' absent du premier niveau — "
            "la CI ne s'executera pas sur cet evenement. Verifier "
            "l'INDENTATION : une cle indentee sous une autre devient son "
            "parametre, et GitHub l'ignore sans erreur."
        )

    # Un **déclencheur** imbriqué dans un autre trahit l'erreur d'indentation
    # ci-dessus. Seules les clés qui sont elles-mêmes des déclencheurs sont
    # signalées : `branches` est un paramètre parfaitement légitime de `push` et
    # de `pull_request`, et le confondre avec un déclencheur rendrait ce contrôle
    # bruyant au point d'être ignoré.
    for nom, parametres in declencheurs.items():
        if isinstance(parametres, dict):
            for cle in parametres:
                if cle in TRIGGERS_ATTENDUS:
                    anomalies.append(
                        f"declencheur '{nom}' contient la cle '{cle}', qui est "
                        f"elle-meme un declencheur : '{cle}' est sans doute "
                        "indentee au mauvais niveau et est donc traitee comme "
                        "un parametre, pas comme un declencheur"
                    )

    # --- 2. Jobs et dependances --------------------------------------------
    manquants = JOBS_ATTENDUS - set(jobs)
    if manquants:
        anomalies.append(f"jobs attendus manquants : {sorted(manquants)}")

    for nom, job in jobs.items():
        dependances = job.get("needs")
        if dependances:
            if isinstance(dependances, str):
                dependances = [dependances]
            inconnues = set(dependances) - set(jobs)
            if inconnues:
                anomalies.append(
                    f"job '{nom}' depend d'un job inexistant : {sorted(inconnues)}"
                )
        etapes = job.get("steps", [])
        affichees = dependances if dependances else "-"
        if isinstance(affichees, list):
            affichees = ",".join(affichees)
        print(f"  {nom:10s} needs={affichees:<20s} etapes={len(etapes)}")

    print()

    # --- 3. Le job de tests lance-t-il pytest ? ------------------------------
    lance_pytest = any(
        any(mot in str(etape.get("run", "")) for mot in MOTS_CLES_PYTEST)
        for etape in jobs.get(JOB_TESTS, {}).get("steps", [])
    )
    if not lance_pytest:
        anomalies.append(
            f"le job '{JOB_TESTS}' n'execute pas pytest : l'exigence "
            "'pytest tests/ -v' n'est pas satisfaite"
        )
    else:
        print("  [OK]   le job 'tests' execute bien pytest")

    # --- 4. Timeout sur chaque job ------------------------------------------
    sans_timeout = sorted(
        nom for nom, job in jobs.items() if not job.get("timeout-minutes")
    )
    if sans_timeout:
        anomalies.append(
            f"jobs sans timeout-minutes : {sans_timeout} — un blocage "
            "(conteneur en attente d'un broker mort) consommerait le quota du "
            "runner jusqu'a l'annulation par defaut de six heures"
        )
    else:
        print("  [OK]   tous les jobs ont un timeout")

    if anomalies:
        print(f"\n{len(anomalies)} anomalie(s) :\n")
        for anomalie in anomalies:
            print(f"  - {anomalie}")
        return 1

    print("\nWorkflow CI structurellement valide.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
