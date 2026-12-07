"""Coherence entre les cibles declarees et les cibles reellement definies.

Trois listes doivent concorder exactement, sans quoi la documentation ment :

* les `.PHONY` — la liste de ce qu'GNU Make doit considerer comme toujours
  reproductible ;
* les cibles avec une recette (ligne `cible:` suivie d'une ligne indentée) ;
* les cibles annoncees par `make help`, extraites des lignes `echo` qui
  commencent par une espace.

GNU Make **ne signale pas** une cible `.PHONY` sans recette : elle est просто
ignoree. L'utilisateur la tape, Make affiche « Nothing to be done », et il
conclut que la commande a fonctionné. C'est la pire défaillance d'un Makefile,
et elle est totalement silencieuse.

Utilisation :
    python scripts/check_makefile_targets.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

MAKEFILE = Path(__file__).resolve().parents[1] / "Makefile"

#: `cible:` en début de ligne, éventuellement après un nom de variable.
TARGET = re.compile(r"^([a-zA-Z][a-zA-Z0-9_-]*):(?!=)")
#: Ligne de recette : une tabulation puis du texte.
RECIPE = re.compile(r"^\t+\S")
#: Cible extraite d'un `echo "    cible   description"`.
HELP_TARGET = re.compile(r'^\s*@?echo\s+"(\s{2,})([a-z][a-z0-9_-]*)(\s\s|\s*$)')


def parse() -> tuple[set[str], set[str], set[str], set[str]]:
    """Retourne ``(.PHONY, cibles definies, cibles avec recette, cibles d'aide)``.

    Le bloc `.PHONY` peut s'étaler sur plusieurs lignes, chacune terminée par un
    antislash de continuation. La règle de détection est simple : après
    `.PHONY:`, on consomme tant que les lignes commencent par un espace. C'est ce
    qui distingue une continuation d'une nouvelle cible — une cible est toujours
    en début de ligne.
    """
    lignes = MAKEFILE.read_text(encoding="utf-8").splitlines()

    phony: set[str] = set()
    cibles: set[str] = set()
    avec_recette: set[str] = set()
    aide: set[str] = set()

    courante: str | None = None
    dans_phony = False

    for ligne in lignes:
        # --- Bloc .PHONY (eventuellement multi-lignes) ---------------------
        if dans_phony:
            if ligne.startswith((" ", "\t")):
                phony.update(ligne.replace("\\", " ").split())
                continue
            dans_phony = False
            courante = None

        if ligne.startswith(".PHONY:"):
            dans_phony = True
            phony.update(ligne.split(":", 1)[1].replace("\\", " ").split())
            courante = None
            continue

        # --- Cible : `nom:` en début de ligne ------------------------------
        correspondance = TARGET.match(ligne)
        if correspondance:
            courante = correspondance.group(1)
            cibles.add(courante)
            continue

        # --- Recette : ligne indentée sous une cible ------------------------
        if ligne.startswith("\t"):
            if courante:
                avec_recette.add(courante)
            courante = None
            continue

        # --- Toute autre ligne met fin à la recette en cours ---------------
        if ligne.strip():
            courante = None

        # --- Cibles annoncées par `make help` ------------------------------
        aide_cible = HELP_TARGET.match(ligne)
        if aide_cible:
            aide.add(aide_cible.group(2))

    return phony, cibles, avec_recette, aide


def main() -> int:
    phony, cibles, avec_recette, aide = parse()

    anomalies: list[str] = []

    # 1. Cibles `.PHONY` sans aucune recette : silencieusement ignorees par Make.
    orphelines = sorted(phony - avec_recette)
    for cible in orphelines:
        anomalies.append(
            f"cible '{cible}' declaree .PHONY mais sans recette : "
            "GNU Make affiche 'Nothing to be done' sans erreur"
        )

    # 2. Cibles avec recette mais absentes de `.PHONY`.
    #    Make ne le signale que si le fichier de meme nom existe. Un fichier
    #    `test` ou `clean` present dans le depot rend alors la cible
    #    **injoignable** : Make execute le fichier et ignore la recette.
    non_phony = sorted(avec_recette - phony)
    for cible in non_phony:
        chemin = MAKEFILE.parent / cible
        if chemin.exists():
            anomalies.append(
                f"cible '{cible}' a une recette mais n'est pas .PHONY, et le "
                f"fichier '{cible}' existe : Make executera le FICHIER, "
                "jamais la recette"
            )
        else:
            anomalies.append(
                f"cible '{cible}' a une recette mais n'est pas declaree .PHONY"
            )

    # 3. Cibles annoncees par `make help` mais inexistantes.
    for cible in sorted(aide):
        if cible not in cibles:
            anomalies.append(
                f"cible '{cible}' annoncee par 'make help' mais inexistante : "
                "Make repondra 'No rule to make target'"
            )

    print(f"{len(cibles)} cibles definies, {len(phony)} declarees .PHONY, "
          f"{len(avec_recette)} avec recette")

    if anomalies:
        print(f"\n{len(anomalies)} anomalie(s) :\n")
        for anomalie in anomalies:
            print(f"  {anomalie}")
        return 1

    print("Makefile coherent : toutes les cibles annoncees existent et sont executables.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
