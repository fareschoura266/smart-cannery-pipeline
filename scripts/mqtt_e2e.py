#!/usr/bin/env python3
"""Scenario de bout en bout MQTT : simulateur -> broker -> pont (sans Kafka).

Verifie que le flux traverse réellement les deux modules du projet, sans avoir
besoin du cluster Kafka. C'est le test le plus rapide pour isoler un defaut :

* si ce scenario echoue, le probleme est dans le simulateur, le broker ou le
  pont — Kafka n'est pas en cause ;
* s'il reussit mais que `make e2e` echoue, le probleme est dans Kafka.

Fonctionnement : le script demarre le pont en mode `--dry-run` (il valide et
affiche les messages sans produire vers Kafka), puis le simulateur, collecte la
sortie des deux processus pendant une duree fixe, et verifie :

1. que le pont a bien recu et route les quatre familles de capteurs ;
2. que la conversion de topic MQTT vers topic Kafka est exacte ;
3. que les messages recus sont structurellement valides ;
4. que les horodatages sont bien au format ISO 8601 UTC ;
5. qu'aucun message n'a ete rejete en file morte.

Le pilotage se fait par sous-processus plutot que par threads : les deux
modules sont alors exerces exactement comme en exploitation, processus
independants compris, avec leurs propres journaux et leurs propres codes de
retour.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DURATION_SECONDS = 25
EXPECTED_TOPICS = {
    "cannery/cold_chain": "cannery.cold_chain",
    "cannery/autoclave": "cannery.autoclave",
    "cannery/production_line": "cannery.production_line",
    "cannery/machine_vibration": "cannery.machine_vibration",
}
ISO_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def stream_lines(process: subprocess.Popen, sink: list[str], prefix: str) -> None:
    """Lit la sortie d'un sous-processus ligne a ligne, en la horodatant."""
    assert process.stdout is not None
    for line in process.stdout:
        sink.append(f"{prefix} {line.rstrip()}")


def run_bridge(lines: list[str]) -> subprocess.Popen:
    """Demarre le pont en mode validation seule."""
    return subprocess.Popen(
        [sys.executable, "-u", "mqtt_to_kafka.py", "--dry-run", "--log-level", "INFO"],
        cwd=ROOT / "ingestion",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )


def run_simulator(lines: list[str]) -> subprocess.Popen:
    """Demarre le simulateur, avec graine fixe pour un scenario reproductible."""
    return subprocess.Popen(
        [sys.executable, "-u", "main.py", "--interval", "1", "--duration", str(DURATION_SECONDS),
         "--seed", "1", "--log-level", "INFO"],
        cwd=ROOT / "simulator",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )


def main() -> int:
    os.environ.setdefault("MQTT_HOST", "localhost")
    os.environ.setdefault("MQTT_PORT", "1883")

    bridge_lines: list[str] = []
    sim_lines: list[str] = []

    print(f"[e2e] Demarrage du pont d'ingestion et du simulateur pendant {DURATION_SECONDS} s...")
    bridge = run_bridge(bridge_lines)
    # Le pont doit s'abonner AVANT que le simulateur n'emet, sinon les premiers
    # messages seraient perdus. Ce delai vaut la duree de reconnexion du pont.
    time.sleep(5)
    simulator = run_simulator(sim_lines)

    threading.Thread(target=stream_lines, args=(bridge, bridge_lines, "[pont]"), daemon=True).start()
    threading.Thread(target=stream_lines, args=(simulator, sim_lines, "[sim]"), daemon=True).start()

    try:
        simulator.wait(timeout=DURATION_SECONDS + 20)
    except subprocess.TimeoutExpired:
        simulator.kill()
    finally:
        try:
            bridge.terminate()
            bridge.wait(timeout=15)
        except subprocess.TimeoutExpired:
            bridge.kill()

    # --- Analyse des journaux du pont --------------------------------------
    forwarded: list[tuple[str, str, str]] = []
    rejected = 0
    for line in bridge_lines:
        match = re.search(r"\[dry-run\] (\S+) -> (\S+) key=(\S+) value=(.*)$", line)
        if match:
            forwarded.append((match.group(1), match.group(2), match.group(4)))
        elif "Message rejete" in line:
            rejected += 1

    failures: list[str] = []

    if not forwarded:
        failures.append(
            "aucun message traverse : le pont n'a recu rien. Le broker MQTT est-il "
            f"demarre sur {os.environ['MQTT_HOST']}:{os.environ['MQTT_PORT']} ?"
        )
    else:
        # 1. Chaque topic MQTT a bien ete route vers le topic Kafka attendu.
        for mqtt_topic, kafka_topic, _payload in forwarded:
            expected = EXPECTED_TOPICS.get(mqtt_topic)
            if expected is None:
                failures.append(f"topic MQTT inattendu : {mqtt_topic}")
            elif kafka_topic != expected:
                failures.append(f"mauvais routage : {mqtt_topic} -> { kafka_topic} (attendu {expected})")

        # 2. Les quatre familles de capteurs sont presentes.
        observed = {mqtt_topic for mqtt_topic, _, _ in forwarded}
        for topic in EXPECTED_TOPICS:
            if topic not in observed:
                failures.append(f"aucun message recu sur {topic}")

        # 3. Validite structurelle et horodatage de chaque message.
        for mqtt_topic, _, payload in forwarded:
            try:
                document = json.loads(payload)
            except json.JSONDecodeError as exc:
                failures.append(f"payload non JSON sur {mqtt_topic} : {exc}")
                continue
            if document.get("schema_version") != "1.0.0":
                failures.append(f"schema_version inattendue sur {mqtt_topic}")
            if not ISO_UTC.match(str(document.get("timestamp", ""))):
                failures.append(
                    f"horodatage non ISO 8601 UTC sur {mqtt_topic} : {document.get('timestamp')!r}"
                )

    if rejected:
        failures.append(f"{rejected} message(s) rejete(s) en file morte alors que le flux est valide")

    # --- Rapport ------------------------------------------------------------
    print("")
    print(f"[e2e] Messages traverses : {len(forwarded)}")
    print(f"[e2e] Messages rejetes   : {rejected}")
    for mqtt_topic in EXPECTED_TOPICS:
        count = sum(1 for topic, _, _ in forwarded if topic == mqtt_topic)
        if count:
            print(f"[e2e]   {mqtt_topic:<32} {count:>5} message(s) -> {EXPECTED_TOPICS[mqtt_topic]}")
    print("")

    if failures:
        print("[e2e] ECHEC :")
        for failure in dict.fromkeys(failures):
            print(f"       - {failure}")
        print("")
        print("[e2e] Extraits des journaux pour diagnostic :")
        for line in (bridge_lines[-15:] + sim_lines[-10:]):
            print(f"       {line}")
        return 1

    print(f"[e2e] SUCCES : flux [Simulateur] -> [MQTT] -> [Bridge] valide sur {len(forwarded)} messages.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
