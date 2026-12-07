#!/usr/bin/env python
"""Auto-vérification de la couche streaming, exécutée dans l'image Spark.

Trois familles de contrôles, chacune avec une valeur d'identification distincte :

1. **Cohérence des schémas** — l'enveloppe porte-t-elle bien les huit champs du
   contrat ? Chaque famille de capteur expose-t-elle exactement les champs que
   le dictionnaire annonce ?
2. **Correspondance règles ↔ schémas** — les clés produites par
   `Alert.to_kafka_value()` correspondent-elles exactement au schéma Spark des
   alertes ? C'est un contrôle qui ne peut se faire que dans l'image, puisque
   seul le moteur connaît les champs d'un `StructType`.
3. **Importabilité des jobs** — chaque job s'importe-t-il sans erreur ?

Le troisième contrôle a une valeur particulière : les jobs utilisent des
fonctions internes de `streaming.utils` et `streaming.sources`. Une signature qui
diverge — un paramètre renommé, un appel obsolète — ne se remarque qu'à
l'exécution, en production. L'import la révèle en une seconde.

Ce script ne doit **jamais** lever : toute anomalie est collectée, puis le
programme sort avec un code de retour non nul. Un traceback interromprait
l'affichage des résultats déjà obtenus.
"""

from __future__ import annotations

import importlib
import sys
import traceback

from streaming import schemas

#: Modules dont l'import doit réussir dans l'image.
JOBS = (
    "streaming.jobs.stream_cold_chain",
    "streaming.jobs.stream_autoclave",
    "streaming.jobs.stream_oee",
    "streaming.jobs.stream_machine_vibration",
)

#: Champs d'enveloppe du contrat v1.0.0 (§3 du dictionnaire).
ENVELOPPE_ATTENDUE = (
    "schema_version", "message_id", "timestamp", "sensor_type",
    "sensor_id", "location", "payload", "quality",
)

#: Champs de `payload` attendus pour chaque famille (§4).
PAYLOAD_ATTENDU = {
    "cold_chain": {"temperature", "humidity"},
    "autoclave": {"temperature", "pressure", "cycle_status"},
    "production_line": {"units_processed", "defective_units", "machine_status"},
    "machine_vibration": {"vibration_amplitude", "frequency", "temperature"},
}

#: Clés produites par le moteur de règles pour une alerte.
ALERT_ATTENDUES = {
    "schema_version", "alert_id", "timestamp", "severity", "rule_code",
    "sensor_type", "sensor_id", "location", "message_id", "observed_value",
    "threshold_value", "unit", "description", "context",
}


def main() -> int:
    anomalies: list[str] = []

    print("=" * 70)
    print("AUTO-VERIFICATION DE LA COUCHE STREAMING")
    print("=" * 70)

    # --- 1. Cohérence des schémas -----------------------------------------
    print("\n[1] Coherence des schemas Spark")

    try:
        schemas.validate_contract()
        print("    validate_contract() : OK")
    except Exception as exc:
        anomalies.append(f"validate_contract() a echoue : {exc}")
        print(f"    validate_contract() : ECHEC — {exc}")

    for famille, attendus in PAYLOAD_ATTENDU.items():
        try:
            trouves = set(schemas.payload_field_names(famille))
            if trouves == attendus:
                print(f"    {famille:<20} : OK  ({', '.join(sorted(trouves))})")
            else:
                message = (
                    f"{famille} : champs {sorted(trouves)} "
                    f"attendus {sorted(attendus)}"
                )
                anomalies.append(message)
                print(f"    {famille:<20} : ECHEC — {message}")
        except Exception as exc:
            anomalies.append(f"payload_field_names('{famille}') a echoue : {exc}")
            print(f"    {famille:<20} : ECHEC — {exc}")

    try:
        enveloppe = tuple(f.name for f in schemas.COLD_CHAIN_SCHEMA.fields)
        if enveloppe == ENVELOPPE_ATTENDUE:
            print(f"    enveloppe            : OK  ({len(enveloppe)} champs)")
        else:
            message = f"enveloppe {enveloppe} attendue {ENVELOPPE_ATTENDUE}"
            anomalies.append(message)
            print(f"    enveloppe            : ECHEC — {message}")
    except Exception as exc:
        anomalies.append(f"lecture de l'enveloppe impossible : {exc}")

    # --- 2. Moteur de règles ↔ schéma d'alerte -----------------------------
    print("\n[2] Correspondance moteur de regles <-> schema d'alerte")
    try:
        from streaming.alerts import (
            DEFAULT_COLD_CHAIN, Reading, evaluate_cold_chain,
        )
        from streaming.utils import utc_now

        document = {
            "schema_version": "1.0.0",
            "message_id": "b6f1c0a4-7d2e-4f3a-9c58-1e0a2b7d4c11",
            "timestamp": "2026-10-01T12:00:00.000Z",
            "sensor_type": "cold_chain",
            "sensor_id": "CC-SELFCHECK-01",
            "location": "Batiment A - Chambre froide 1 (surgeles)",
            "payload": {"temperature": -10.0, "humidity": 74.0},
            "quality": {"status": "CRITICAL", "anomaly": True,
                        "anomaly_code": "COLD_CHAIN_DOOR_OPEN"},
        }
        alertes = evaluate_cold_chain(Reading.from_mapping(document))
        if not alertes:
            anomalies.append(
                "le moteur de regles n'a produit aucune alerte sur un "
                "message a -10 degres : les seuils ne sont pas appliques"
            )
            print("    ECHEC — aucune alerte produite")
        else:
            charge = alertes[0].to_kafka_value()
            produced = set(charge)
            schema_alert = {f.name for f in schemas.ALERT_SCHEMA.fields}

            manquantes = schema_alert - produced
            en_trop = produced - schema_alert

            if not manquantes and not en_trop:
                print(f"    {len(charge)} cles : OK, alignees sur ALERT_SCHEMA")
            else:
                if manquantes:
                    anomalies.append(
                        f"champs du schema d'alerte non produits par le moteur : "
                        f"{sorted(manquantes)}"
                    )
                if en_trop:
                    anomalies.append(
                        f"champs produits par le moteur mais absents du schema : "
                        f"{sorted(en_trop)}"
                    )
                print(f"    ECHEC — manquantes={sorted(manquantes)} "
                      f"en_trop={sorted(en_trop)}")

            # L'horodatage de l'alerte doit suivre la convention ISO 8601 UTC
            # du projet, sinon un consommateur du topic `cannery.alerts` devra
            # gérer deux formats selon qu'il lit l'un ou l'autre.
            horodatage = charge["timestamp"]
            if not isinstance(horodatage, str) or not horodatage.endswith("Z"):
                anomalies.append(
                    f"horodatage d'alerte non ISO 8601 UTC : {horodatage!r}"
                )
                print(f"    ECHEC — horodatage {horodatage!r}")
            else:
                print(f"    horodatage alerte   : OK  ({horodatage})")

            print(f"    regle declenchee    : {alertes[0].rule_code} "
                  f"[{alertes[0].severity}]")

        # Cohérence des seuils par défaut avec le dictionnaire.
        if DEFAULT_COLD_CHAIN.temperature_warning == -18.0:
            print("    seuil froid -18,0    : OK")
        else:
            anomalies.append(
                f"seuil d'avertissement du froid : "
                f"{DEFAULT_COLD_CHAIN.temperature_warning} au lieu de -18.0"
            )

    except Exception as exc:
        anomalies.append(f"verification du moteur de regles impossible : {exc}")
        print(f"    ECHEC — {exc}")
        traceback.print_exc()

    # --- 3. Importabilité des jobs -----------------------------------------
    print("\n[3] Importabilite des jobs")
    for module in JOBS:
        try:
            importlib.import_module(module)
            print(f"    {module:<44} : OK")
        except Exception as exc:
            anomalies.append(f"import {module} impossible : {exc}")
            print(f"    {module:<44} : ECHEC — {exc}")

    # --- Verdict ------------------------------------------------------------
    print("\n" + "=" * 70)
    if anomalies:
        print(f"ECHEC : {len(anomalies)} anomalie(s)")
        print("=" * 70)
        for anomalie in anomalies:
            print(f"  - {anomalie}")
        return 1

    print("SUCCES : la couche streaming est coherente.")
    print("=" * 70)
    return 0


if __name__ == "__main__":
    sys.exit(main())
