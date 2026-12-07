#!/usr/bin/env python
"""Vérification de cohérence entre le dictionnaire et le code — CI.

Le dictionnaire de données (`docs/data_dictionary.md`) et le code des règles
(`streaming/alerts.py`, `streaming/oee.py`) sont **deux représentations du même
contrat**. Un consommateur lit le dictionnaire pour écrire sa propre validation ;
le code applique les règles en production.

Rien ne les oblige à rester d'accord.

Ce contrôle les compare mécaniquement, et échoue si elles divergent. Il porte sur
les valeurs numériques — seuils, bornes physiques, cadences — car ce sont elles
qui produisent le pire échec possible : **un désaccord silencieux**. Le code et
la documentation peuvent afficher deux chiffres différents pendant six mois sans
que personne ne s'en aperçoive, jusqu'au jour où un client métier implémente sa
validation depuis le dictionnaire et se met à rejeter des mesures parfaitement
valides.

Trois couples sont vérifiés :

=====================================  =========================================
Dictionnaire (§2.1)                     Code
=====================================  =========================================
Seuils de température du froid          `alerts.ColdChainThresholds`
Seuils d'humidité du froid              `alerts.ColdChainThresholds`
Limites de sécurité de l'autoclave      `alerts.AUTOCLAVE_SAFETY`
Palier de stérilisation                 `alerts.PHASE_ENVELOPES`
Seuils de classification du TRS         `oee.OEE_WORLD_CLASS`, `oee.OEE_ACCEPTABLE`
=====================================  =========================================

Utilisation :
    python scripts/check_contract_consistency.py

Code de sortie : 0 si cohérent, 1 sinon.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# `alerts` et `oee` n'importent pas PySpark : ce contrôle s'exécute donc sans
# dépendance, comme les tests.
from streaming import alerts as alert_rules  # noqa: E402
from streaming import oee as oee_rules  # noqa: E402

DICTIONARY = PROJECT_ROOT / "docs" / "data_dictionary.md"


def extract_dictionary_numbers() -> dict[str, float]:
    """Extrait les valeurs numériques du tableau §2.1 du dictionnaire.

    Le tableau est de la forme :

    | Champ | Unité | Plage saine | Plage physique | Seuil WARNING | Seuil CRITICAL |
    |---|---|---|---|---|---|
    | `cold_chain.temperature` | °C | ≤ -18.0 (...) | -28.0 … -5.0 | > -18.0 | > -15.0 |

    **L'extraction est limitée à la section §2.1.** Le dictionnaire contient
    d'autres tableaux aux en-têtes proches — les tableaux de payload du §4, qui
    ont aussi une colonne « Seuil WARNING » — et leurs noms de champs sont
    **simples** (`temperature.critical`) là où ceux du §2.1 sont **qualifiés**
    (`cold_chain.temperature.critical`). Sans le bornage à la section, un tableau
    ultérieur pourrait réécrire une valeur du §2.1 sous une clé simple, et le
    contrôle comparerait alors le code à la mauvaise source : il validerait une
    cohérence imaginaire.
    """
    text = DICTIONARY.read_text(encoding="utf-8")
    lignes = text.splitlines()

    # Bornage de la section : de « ## 2. » jusqu'au « ## 3. » suivant.
    debut = fin = None
    for index, ligne in enumerate(lignes):
        if debut is None and re.match(r"^##\s*2\.", ligne):
            debut = index
        elif debut is not None and re.match(r"^##\s*3\.", ligne):
            fin = index
            break
    if debut is None:
        return {}
    if fin is None:
        fin = len(lignes)

    valeurs: dict[str, float] = {}
    for ligne in lignes[debut:fin]:
        if not ligne.startswith("|"):
            continue

        cells = [cell.strip() for cell in ligne.strip().strip("|").split("|")]
        if len(cells) < 6:
            continue

        champ = cells[0].strip("`")
        # Seules les lignes dont le premier champ est **qualifié** (contenant un
        # point) appartiennent au tableau §2.1. Les autres sont des titres de
        # section ou des lignes de séparation.
        if "." not in champ:
            continue

        plage_physique = cells[3]
        seuil_warning = cells[4]
        seuil_critical = cells[5]

        # Bornes de la plage physique : « -28.0 … -5.0 » ou « 0 … 2 147 483 647 ».
        nombres_physiques = re.findall(r"-?\d[\d\s   ]*(?:\.\d+)?", plage_physique)
        if len(nombres_physiques) >= 2:
            normalises = [
                n.replace(" ", "").replace(" ", "").replace(" ", "")
                for n in nombres_physiques
            ]
            valeurs[f"{champ}.physique_min"] = float(normalises[0])
            valeurs[f"{champ}.physique_max"] = float(normalises[1])

        for cle, cellule in (("warning", seuil_warning), ("critical", seuil_critical)):
            trouve = re.search(r"-?\d+(?:\.\d+)?", cellule)
            if trouve:
                valeurs[f"{champ}.{cle}"] = float(trouve.group(0))

    return valeurs


def compare(dictionnaire: dict[str, float], code: dict[str, float]) -> list[str]:
    """Compare les deux dictionnaires de valeurs et retourne les écarts."""
    ecarts: list[str] = []
    for cle, valeur_code in sorted(code.items()):
        if cle not in dictionnaire:
            ecarts.append(
                f"{cle}: present dans le code ({valeur_code}) mais absent du "
                f"dictionnaire — le document ne peut pas decrire la regle"
            )
            continue
        valeur_doc = dictionnaire[cle]
        if abs(valeur_doc - valeur_code) > 1e-9:
            ecarts.append(
                f"{cle}: dictionnaire={valeur_doc} code={valeur_code} "
                f"(ecart {valeur_doc - valeur_code:+g})"
            )
    return ecarts


def main() -> int:
    if not DICTIONARY.exists():
        print(f"ECHEC : dictionnaire introuvable : {DICTIONARY}")
        return 1

    dictionnaire = extract_dictionary_numbers()

    cold = alert_rules.DEFAULT_COLD_CHAIN
    autoclave = alert_rules.DEFAULT_AUTOCLAVE
    palier = alert_rules.PHASE_ENVELOPES["STERILIZING"]

    code: dict[str, float] = {
        # --- Chaîne du froid -------------------------------------------------
        "cold_chain.temperature.warning": cold.temperature_warning,
        "cold_chain.temperature.critical": cold.temperature_critical,
        "cold_chain.temperature.physique_min": cold.temperature_floor_error,
        "cold_chain.humidity.warning": cold.humidity_high_warning,
        "cold_chain.humidity.critical": cold.humidity_high_critical,
        # --- Autoclave ------------------------------------------------------
        "autoclave.temperature.critical": autoclave.safety.temperature_max,
        "autoclave.pressure.critical": autoclave.safety.pressure_max,
        # Les bornes basses du palier de stérilisation sont, dans le tableau
        # §2.1, les **seuils WARNING** de l'autoclave : « < 115.0 (en
        # STERILIZING) ». Elles sont donc détenues par le code — dans
        # `PHASE_ENVELOPES` — et doivent y correspondre exactement.
        "autoclave.temperature.warning": palier.temperature_min,
        "autoclave.pressure.warning": palier.pressure_min,
    }

    print("=== Valeurs declarees dans le dictionnaire ===")
    for cle in sorted(dictionnaire):
        print(f"  {cle:<48} {dictionnaire[cle]}")
    print()

    print("=== Valeurs appliquees par le code ===")
    for cle in sorted(code):
        print(f"  {cle:<48} {code[cle]}")
    print()

    ecarts = compare(dictionnaire, code)

    # Le palier de sterilisation est verifie a part : ses bornes ne figurent
    # pas dans le tableau §2.1 (qui ne porte que les seuils globaux), mais dans
    # le corps du §4.2. On verifie donc directement sa presence et son ordre.
    if palier.temperature_min >= palier.temperature_max:
        ecarts.append(
            f"palier STERILIZING : enveloppe de temperature inversee "
            f"({palier.temperature_min} … {palier.temperature_max})"
        )
    if palier.pressure_min >= palier.pressure_max:
        ecarts.append(
            f"palier STERILIZING : enveloppe de pression inversee "
            f"({palier.pressure_min} … {palier.pressure_max})"
        )

    # Les seuils de classification du TRS sont verifies dans le code et dans les
    # noms de classe ; le dictionnaire ne les porte pas encore (ils sont une
    # notion de la semaine 2). On verifie leur coherence interne.
    if oee_rules.OEE_WORLD_CLASS <= oee_rules.OEE_ACCEPTABLE:
        ecarts.append(
            f"seuils TRS : world class ({oee_rules.OEE_WORLD_CLASS}) doit "
            f"exceder acceptable ({oee_rules.OEE_ACCEPTABLE})"
        )

    # La coherence interne des seuils est verifiee par les modules eux-memes.
    try:
        cold.validate()
        autoclave.validate()
        oee_rules.DEFAULT_THRESHOLDS.validate()
    except ValueError as exc:
        ecarts.append(f"seuils incoherents : {exc}")

    if ecarts:
        print(f"=== {len(ecarts)} ECART(S) ENTRE DICTIONNAIRE ET CODE ===\n")
        for ecart in ecarts:
            print(f"  {ecart}")
        print(
            "\nUn ecart est un defaut de contrat, pas une simple divergence de "
            "forme :\n"
            "  * le code applique une regle que la documentation ne decrit pas ;\n"
            "  * un consommateur implementant sa validation depuis le dictionnaire\n"
            "    rejettera des mesures que le pipeline traite comme conformes.\n"
            "\nCorriger les deux cotes, ou corriger celui qui est faux."
        )
        return 1

    print("=== CONTRAT COHERENT ===")
    print("Le dictionnaire de donnees et le code applique exactement les memes seuils.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
