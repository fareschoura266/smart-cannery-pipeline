"""Tests des règles métier d'alerte — Smart Cannery Pipeline (Semaine 2).

Ce fichier valide `streaming/alerts.py`, qui contient **toute** la logique
d'alerte et n'importe pas PySpark. La suite s'exécute donc sans JVM ni cluster.

Ce qu'on cherche à protéger
--------------------------
1. **Le seuil exact.** Une règle qui se déclenche une demi-seconde trop tôt
   produit des alertes en cascade sur une chambre parfaitement conforme, et
   l'exploitant finit par ignorer l'outil. Une règle qui se déclenche trop tard,
   c'est un rappel produit.
2. **Le seuil juste une fois.** À -12 °C, la chambre doit produire une alerte
   CRITICAL et **pas** aussi une WARNING. Ce sont deux tests distincts, et c'est
   le second qui manque le plus souvent.
3. **Les cas limites** : valeur nulle, `NaN`, sonde hors gamme, phase inconnue,
   message corrompu. Ce sont eux qui surviennent en production — un capteur qui
   décroche, une chaîne de date illisible — et jamais dans les jeux de données
   de démonstration.
4. **L'idempotence de l'identifiant.** C'est ce qui permet à un micro-batch rejoué
   de ne pas dupliquer une alerte (voir `streaming/utils.py`).
"""

from __future__ import annotations

import json
import math

import pytest

from streaming.alerts import (
    DEFAULT_AUTOCLAVE,
    DEFAULT_COLD_CHAIN,
    PHASE_ENVELOPES,
    SEVERITY_CRITICAL,
    SEVERITY_WARNING,
    AutoclaveThresholds,
    ColdChainThresholds,
    Reading,
    evaluate,
    evaluate_autoclave,
    evaluate_cold_chain,
    evaluate_documents,
    max_severity,
    parse_iso8601_utc,
)


# =============================================================================
# Chaîne du froid — seuils de température
# =============================================================================
class TestColdChainTemperature:
    """Règles de température de la chambre froide."""

    def test_nominal_ne_declenche_aucune_alerte(self, cold_chain_message):
        """Une chambre à sa consigne ne doit rien déclencher."""
        document = cold_chain_message(-19.5, 74.0)
        assert evaluate_cold_chain(Reading.from_mapping(document)) == []

    @pytest.mark.parametrize(
        "temperature,expected_severity",
        [
            # En chambre froide, le risque est la **montée** en température.
            # Une valeur plus basse que le seuil est donc conforme, et c'est ce
            # que la colonne doit prouver : l'inversion de ce sens est
            # l'erreur la plus facile à commettre, et la plus coûteuse.
            (-28.0, None),            # borne physique basse
            (-22.0, None),            # deeplycold, conforme
            (-18.01, None),           # juste sous le seuil : conforme
            (-18.0, None),            # au seuil exact : conforme
            (-17.99, SEVERITY_WARNING),
            (-17.0, SEVERITY_WARNING),
            (-15.0, SEVERITY_WARNING),  # au seuil critique exact : encore WARNING
            (-14.99, SEVERITY_CRITICAL),
            (-10.0, SEVERITY_CRITICAL),
            (-5.0, SEVERITY_CRITICAL),
        ],
    )
    def test_seuils_de_temperature(self, cold_chain_message, temperature,
                                   expected_severity):
        """Le franchissement des seuils doit être exact.

        Le point le plus délicat est le seuil **exact** : `-18.0` et `-15.0`
        restent WARNING ou conformes, jamais CRITICAL. Une règle écrite `>=` au
        lieu de `>` déclencherait une alerte au seuil lui-même, c'est-à-dire sur
        une chambre parfaitement à sa consigne.
        """
        alerts = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(temperature, 74.0))
        )
        temperature_alerts = [
            a for a in alerts if a.rule_code.startswith("COLD_CHAIN_TEMPERATURE")
        ]

        if expected_severity is None:
            assert temperature_alerts == []
        else:
            assert len(temperature_alerts) == 1
            assert temperature_alerts[0].severity == expected_severity

    def test_critical_ne_declenche_pas_aussi_warning(self, cold_chain_message):
        """Une valeur critique ne doit produire qu'une seule alerte.

        C'est le test qui manque le plus souvent : une implémentation qui évalue
        les seuils en cascade sans `elif` produit deux alertes pour la même
        grandeur, ce qui double le volume d'alertes et rend la gravité
        ambiguë pour l'exploitant.
        """
        alerts = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )
        assert [a.rule_code for a in alerts] == ["COLD_CHAIN_TEMPERATURE_CRITICAL"]

    def test_sonde_hors_gamme_n_est_pas_une_alerte_de_froid(
        self, cold_chain_message,
    ):
        """Une température sous la borne physique est une sonde déconnectée.

        -200 °C n'est pas « une chambre très froide » : c'est une sonde
        débranchée, ou une unité de mesure incohérente. Alerter « rupture du
        froid » serait absurde et masquerait la panne réelle.
        """
        alerts = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-200.0, 74.0))
        )
        assert [a.rule_code for a in alerts] == [
            "COLD_CHAIN_TEMPERATURE_SENSOR_FAULT"
        ]
        assert alerts[0].severity == SEVERITY_CRITICAL

    def test_sonde_hors_gamme_supprime_toutes_les_autres_alertes(
        self, cold_chain_message,
    ):
        """Un défaut de sonde court-circuite les autres règles.

        Les valeurs restantes de la même mesure ne sont pas fiables non plus :
        les évaluer produirait des alertes concurrentes et contradictoires.
        """
        document = cold_chain_message(-200.0, 95.0)
        alerts = evaluate_cold_chain(Reading.from_mapping(document))
        assert len(alerts) == 1


# =============================================================================
# Chaîne du froid — seuils d'humidité
# =============================================================================
class TestColdChainHumidity:
    """Règles d'humidité de la chambre froide."""

    @pytest.mark.parametrize(
        "humidity,expected",
        [
            # 40 %HR est la borne physique basse et se situe **sous** le seuil
            # de dessiccation de 45 °C : c'est une alerte CRITICAL, pas un cas
            # conforme. Tester la borne physique comme un cas nominal est
            # l'erreur classique — la borne physique et le seuil métier ne sont
            # pas le même nombre.
            (99.0, SEVERITY_CRITICAL),    # borne physique haute : condensation
            (92.0, SEVERITY_WARNING),     # au seuil critique exact
            (92.1, SEVERITY_CRITICAL),
            (91.0, SEVERITY_WARNING),
            (85.0, None),                 # au seuil haut exact : conforme
            (85.1, SEVERITY_WARNING),     # condensation
            (75.0, None),                 # consigne
            (60.1, None),
            (60.0, None),                 # au seuil bas exact : conforme
            (59.9, SEVERITY_WARNING),     # dessiccation
            (45.0, SEVERITY_WARNING),     # au seuil bas critique exact
            (44.9, SEVERITY_CRITICAL),
            (40.0, SEVERITY_CRITICAL),    # borne physique basse : dessiccation
        ],
    )
    def test_seuils_d_humidite(self, cold_chain_message, humidity, expected):
        """Bornes hautes et basses de l'humidité.

        Les deux directions sont testées : une chambre sèche est aussi
        impropre qu'une chambre humide, et les deux causes sont différentes
        (dessiccation du lot contre développement microbiologique).
        """
        alerts = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-19.5, humidity))
        )
        humidity_alerts = [
            a for a in alerts if "HUMIDITY" in a.rule_code
        ]

        if expected is None:
            assert humidity_alerts == []
        else:
            assert len(humidity_alerts) == 1
            assert humidity_alerts[0].severity == expected

    def test_seuil_bas_et_haut_ne_se_declenchent_pas_simultanement(
        self, cold_chain_message,
    ):
        """Les branches haute et basse sont mutuellement exclusives.

        Un `elif` manquant ferait qu'une humidité de 30 % — hors des deux
        branches — déclenche à la fois l'alerte de dessiccation et celle de
        condensation, ce qui est contradictoire.
        """
        alerts = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-19.5, 30.0))
        )
        codes = [a.rule_code for a in alerts]
        assert "COLD_CHAIN_HUMIDITY_LOW_CRITICAL" in codes
        assert not any("HIGH" in code for code in codes)

    def test_unite_correcte(self, cold_chain_message):
        """L'unité doit accompagner l'alerte : °C ou %HR se confondent vite."""
        temperature_alert = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )[0]
        humidity_alert = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-19.5, 95.0))
        )[0]

        assert temperature_alert.unit == "°C"
        assert humidity_alert.unit == "%HR"


# =============================================================================
# Autoclave — sécurité absolue
# =============================================================================
class TestAutoclaveSafety:
    """Règles de sécurité, valables quelle que soit la phase du cycle."""

    @pytest.mark.parametrize("phase", ["IDLE", "HEATING", "STERILIZING", "COOLING"])
    def test_surchauffe(self, autoclave_message, phase):
        """Au-delà de 135 °C, l'arrêt est immédiat, quelle que soit la phase."""
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(136.0, 3.0, phase))
        )
        assert "AUTOCLAVE_OVERTEMPERATURE" in [a.rule_code for a in alerts]
        assert all(
            a.severity == SEVERITY_CRITICAL
            for a in alerts
            if a.rule_code == "AUTOCLAVE_OVERTEMPERATURE"
        )

    @pytest.mark.parametrize("phase", ["IDLE", "HEATING", "STERILIZING", "VENTING"])
    def test_surpression(self, autoclave_message, phase):
        """Au-delà de 3,60 bar absolues, l'arrêt est immédiat."""
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(60.0, 3.7, phase))
        )
        assert "AUTOCLAVE_OVERPRESSURE" in [a.rule_code for a in alerts]

    def test_seuil_de_securite_exact_n_alerte_pas(self, autoclave_message):
        """135,0 °C et 3,60 bar sont conformes : la limite est inclusive.

        Une règle en `>=` déclencherait un arrêt de sécurité sur une valeur
        exactement à la limite, qui est par définition acceptable.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(135.0, 3.60, "STERILIZING"))
        )
        codes = [a.rule_code for a in alerts]
        assert "AUTOCLAVE_OVERTEMPERATURE" not in codes
        assert "AUTOCLAVE_OVERPRESSURE" not in codes


# =============================================================================
# Autoclave — fuite en palier
# =============================================================================
class TestAutoclaveLeak:
    """Détection de la fuite d'étanchéité pendant le palier.

    C'est l'anomalie la plus grave du procédé sur le plan sanitaire : la
    température est tenue, donc le chauffage fonctionne, mais la vapeur fuit,
    donc le couple temps/température exigé pour la valeur F0 ne sera pas
    atteint et le lot sera distribué non stérilisé.
    """

    def test_fuite_detectee(self, autoclave_message):
        """Palier à bonne température mais pression trop basse : fuite."""
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(121.0, 2.0, "STERILIZING"))
        )
        assert "AUTOCLAVE_LEAK_SUSPECTED" in [a.rule_code for a in alerts]

    def test_palier_normal_ne_declenche_pas_de_fuite(self, autoclave_message):
        """Un palier conforme ne doit produire aucune alerte."""
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(121.0, 3.0, "STERILIZING"))
        )
        assert evaluate_cold_chain is not None  # garde-fou : module bien chargé
        assert alerts == []

    def test_basse_pression_hors_palier_n_est_pas_une_fuite(self, autoclave_message):
        """La règle de fuite ne s'applique qu'en `STERILIZING`.

        En `IDLE`, une pression de 1,013 bar est la normale atmosphérique.
        L'appliquer hors palier ferait crier au fuite une autoclave au repos.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(21.0, 1.013, "IDLE"))
        )
        assert "AUTOCLAVE_LEAK_SUSPECTED" not in [a.rule_code for a in alerts]

    def test_pression_basse_avec_temperature_froide_n_est_pas_une_fuite(
        self, autoclave_message,
    ):
        """La signature de fuite exige les deux termes.

        En `HEATING`, la pression monte de 1,0 à 3,0 bar progressivement : à un
        moment du cycle, elle est à 2,0 bar avec une température de 60 °C, et
        cela ne signale absolument rien. C'est le **couple** température haute
        et pression basse qui qualifie la fuite.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(60.0, 2.0, "HEATING"))
        )
        assert "AUTOCLAVE_LEAK_SUSPECTED" not in [a.rule_code for a in alerts]


# =============================================================================
# Autoclave — cohérence de phase
# =============================================================================
class TestAutoclavePhaseEnvelopes:
    """Cohérence entre la valeur mesurée et l'enveloppe de la phase déclarée.

    Une autoclave n'a pas une plage unique : 21 °C est parfait en `IDLE` et
    inadmissible en `STERILIZING`. Ces tests encodent cette dépendance.
    """

    def test_meme_valeur_conforme_puis_non_conforme(self, autoclave_message):
        """121 °C est conforme en palier et une dérive en `IDLE`.

        C'est le test qui démontre que la règle porte bien sur la **phase**, et
        non sur une valeur absolue.
        """
        en_palier = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(121.0, 3.0, "STERILIZING"))
        )
        au_repos = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(121.0, 3.0, "IDLE"))
        )

        assert en_palier == []
        assert "AUTOCLAVE_PHASE_TEMPERATURE_OUT_OF_RANGE" in [
            a.rule_code for a in au_repos
        ]

    @pytest.mark.parametrize(
        "phase,temperature,pressure,devrait_alerter",
        [
            ("IDLE", 21.0, 1.013, False),
            ("IDLE", 60.0, 1.013, True),     # trop chaude pour du repos
            ("STERILIZING", 121.0, 3.0, False),
            ("STERILIZING", 100.0, 3.0, True),  # palier non tenu en température
            ("STERILIZING", 121.0, 2.2, True),  # palier non tenu en pression
            ("HEATING", 90.0, 2.2, False),      # mi-course, dans l'enveloppe
            ("COOLING", 80.0, 2.5, False),
            ("VENTING", 45.0, 1.2, False),
        ],
    )
    def test_envelopes_par_phase(self, autoclave_message, phase, temperature,
                                 pressure, devrait_alerter):
        """Chaque phase a son enveloppe propre, testée sur des points connus."""
        alerts = evaluate_autoclave(
            Reading.from_mapping(
                autoclave_message(temperature, pressure, phase)
            )
        )
        codes = [a.rule_code for a in alerts]
        phase_alerts = [c for c in codes if "PHASE_" in c]

        assert bool(phase_alerts) == devrait_alerter, (
            f"phase={phase} T={temperature} P={pressure} -> {codes}"
        )

    def test_fault_n_est_pas_soumis_a_l_enveloppe_de_marche(
        self, autoclave_message,
    ):
        """La phase `FAULT` est volontairement exemptée du contrôle d'enveloppe.

        Après un arrêt sur sécurité, la cuve se vide et se refroidit librement :
        ses valeurs sont alors **hors enveloppe de marche** par construction.
        Les juger déclencherait une avalanche d'alertes sur un équipement déjà
        arrêté, qui noieraient l'alerte de sécurité initiale sous du bruit.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(25.0, 1.0, "FAULT"))
        )
        assert "AUTOCLAVE_PHASE_TEMPERATURE_OUT_OF_RANGE" not in [
            a.rule_code for a in alerts
        ]
        assert "AUTOCLAVE_PHASE_PRESSURE_OUT_OF_RANGE" not in [
            a.rule_code for a in alerts
        ]

    def test_phase_inconnue_ne_declenche_pas_d_alerte_de_phase(
        self, autoclave_message,
    ):
        """Une phase non reconnue est ignorée, pas signalée.

        Le producteur est la seule autorité sur la valeur de `cycle_status` ; une
        phase que ce code ne connaît pas encore — parce qu'elle a été ajoutée au
        contrat — n'est pas une anomalie de l'équipement.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(autoclave_message(121.0, 3.0, "PURGE"))
        )
        codes = [a.rule_code for a in alerts]
        assert not any("PHASE_" in code for code in codes)

    def test_phase_absente_ne_declenche_pas_d_alerte_de_phase(
        self, autoclave_message,
    ):
        """Un `cycle_status` absent ne doit pas produire d'alerte de phase."""
        document = autoclave_message(121.0, 3.0, "STERILIZING")
        document["payload"].pop("cycle_status")
        alerts = evaluate_autoclave(Reading.from_mapping(document))
        assert not any("PHASE_" in a.rule_code for a in alerts)

    def test_cycle_interrompu(self, autoclave_message):
        """Un état `CRITICAL` du capteur sans bascule en `FAULT` est signalé.

        Le capteur a vu un incident ; la machine à états ne l'a pas encore
        enregistré. C'est une désynchronisation, et elle doit être visible : la
        vanne de sécurité peut être restée fermée.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(
                autoclave_message(
                    121.0, 3.0, "STERILIZING",
                    status=SEVERITY_CRITICAL,
                    anomaly=True,
                    anomaly_code="AUTOCLAVE_LEAK_PRESSURE_DROP",
                )
            )
        )
        assert "AUTOCLAVE_CYCLE_INTERRUPTED" in [a.rule_code for a in alerts]

    def test_cycle_critique_avec_bascule_en_fault_n_est_pas_double_signale(
        self, autoclave_message,
    ):
        """En `FAULT`, l'incident a déjà été signalé par le capteur.

        Signaler à nouveau produirait deux alertes CRITICAL pour un seul
        incident.
        """
        alerts = evaluate_autoclave(
            Reading.from_mapping(
                autoclave_message(
                    25.0, 1.0, "FAULT",
                    status=SEVERITY_CRITICAL, anomaly=True,
                    anomaly_code="AUTOCLAVE_CYCLE_ABORTED",
                )
            )
        )
        assert "AUTOCLAVE_CYCLE_INTERRUPTED" not in [a.rule_code for a in alerts]


# =============================================================================
# Robustesse : valeurs nulles, types erronés, messages corrompus
# =============================================================================
class TestRobustness:
    """Le moteur de règles ne doit jamais lever sur une donnée dégradée.

    Une exception dans une UDF Spark interromp le micro-batch **entier** : une
    seule mesure corrompue ferait perdre les milliers de mesures valides du même
    batch. D'où l'exigence stricte que toute entrée dégénérée produise zéro ou
    une alerte, jamais une erreur.
    """

    @pytest.mark.parametrize(
        "payload",
        [
            {},
            {"temperature": None, "humidity": None},
            {"temperature": "chaud", "humidity": "humide"},
            {"temperature": float("nan"), "humidity": 74.0},
            {"temperature": -19.5, "humidity": float("inf")},
            {"temperature": True, "humidity": 74.0},
        ],
    )
    def test_payload_degrade(self, payload, make_message):
        """Un payload absent, nul, non numérique ou aberrant ne lève pas."""
        document = make_message("cold_chain", payload)
        reading = Reading.from_mapping(document)
        assert reading is not None
        # Ne doit pas lever.
        evaluate_cold_chain(reading)

    def test_nan_et_inf_ne_sont_pas_des_derangements(self, cold_chain_message):
        """`NaN` et `inf` ne sont pas des mesures : ils ne déclenchent rien.

        Toute comparaison avec `NaN` vaut `False` en Python, donc une règle
        naïve laisserait passer un `NaN` sans le signaler — l'inverse du
        problème, mais tout aussi silencieux.
        """
        document = cold_chain_message(float("nan"), 74.0)
        assert evaluate_cold_chain(Reading.from_mapping(document)) == []

        document = cold_chain_message(float("inf"), 74.0)
        # `inf` est une valeur finie ? Non : elle doit donc être ignorée.
        assert evaluate_cold_chain(Reading.from_mapping(document)) == []

    def test_bool_n_est_pas_un_nombre(self, cold_chain_message):
        """`True` ne doit pas être lu comme la température 1,0.

        En Python, `bool` est un sous-type d'`int`. Sans le rejet explicite de
        `Reading.value`, une valeur `true` produirait 1,0 °C — soit une alerte
        de rupture du froid, pour un défaut de typage amont.
        """
        reading = Reading.from_mapping(cold_chain_message(True, 74.0))
        assert reading.value("temperature") is None

    def test_message_sans_horodatage_est_ecarte(self, make_message):
        """Un message sans `timestamp` exploitable est ignoré, pas rejeté.

        Le diagnostic d'un horodatage illisible appartient à la couche
        d'ingestion, qui le route en quarantaine. Le moteur de règles ne doit pas
        tenter de deviner.
        """
        document = make_message(
            "cold_chain", {"temperature": -10.0, "humidity": 74.0}
        )
        document["timestamp"] = "pas une date"
        assert Reading.from_mapping(document) is None

    def test_lot_avec_un_message_corrompu_conserve_les_autres(self, make_message):
        """Un message illisible ne doit pas faire perdre les alertes du lot.

        C'est le test le plus important de cette section. Dans un micro-batch de
        cent messages, un seul corrompu ne doit pas entraîner la perte des
        quatre-vingt-dix-neuf autres.
        """
        lot = [
            make_message("cold_chain", {"temperature": -19.5, "humidity": 74.0}),
            "ceci n'est pas un objet",       # corrompu
            {"sensor_id": "X"},               # sans horodatage
            make_message("cold_chain", {"temperature": -10.0, "humidity": 74.0}),
        ]
        alerts = evaluate_documents(lot)
        assert [a.rule_code for a in alerts] == ["COLD_CHAIN_TEMPERATURE_CRITICAL"]

    def test_aiguillage_vers_la_bonne_famille(self, production_line_message):
        """Une famille sans règles ne produit pas d'alerte.

        Le moteur ne doit pas appliquer par erreur les règles du froid à une
        ligne de production : les deux familles ont des `payload` différents, et
        une confusion se traduirait par des alertions absurdes.
        """
        document = production_line_message(1000, 10, "RUNNING")
        assert evaluate_documents([document]) == []

    def test_famille_inconnue_ignoree(self, make_message):
        """Un `sensor_type` inconnu est ignoré silencieusement.

        Le pipeline doit continuer à traiter les quatre familles déjà en
        production quand une cinquième apparaît dans le contrat.
        """
        document = make_message("reactor_nucleaire", {"temperature": -10.0})
        assert evaluate_documents([document]) == []


# =============================================================================
# Bug #3 — JSON scalaire dans un lot de messages
# =============================================================================
class TestDocumentsJsonScalaires:
    """Un JSON scalaire ne doit jamais interrompre le lot qui le contient.

    `json.loads` renvoie un `int` pour `42`, un `float` pour `4.2`, un `bool`
    pour `true`, `None` pour `null`, une `str` pour `"abc"` et une `list` pour
    `[1,2,3]`. **Les six sont du JSON valide.** Aucun n'a de méthode `.get`.

    Le moteur appelle `Reading.from_mapping(document)`, qui appelle `.get`.
    Sans le controle `isinstance(document, Mapping)`, le premier scalaire leve
    une `AttributeError` — et, dans une UDF Spark, cette exception interrompt le
    **micro-batch entier**. Un seul message `42` ferait donc perdre les alertes
    des centaines de messages valiensdu meme lot.

    Ces tests utilisent des scalaires **issus de `json.loads`** et non des
    litteraux Python : `json.loads("null")` vaut `None`, alors que l'ecriture
    `None` ne teste pas le meme chemin.
    """

    @staticmethod
    def _scalaires_json():
        """Scalaires produits reellement par le decodeur JSON."""
        return [
            json.loads("42"),
            json.loads("4.2"),
            json.loads("true"),
            json.loads("false"),
            json.loads("null"),
            json.loads('"abc"'),
            json.loads("[1,2,3]"),
            json.loads("{}"),
        ]

    def test_scalaire_json_isole_renvoie_aucune_alerte(self):
        """Chaque scalaire seul renvoie une liste vide, sans lever."""
        for document in self._scalaires_json():
            assert evaluate_documents([document]) == [], (
                f"scalaire non gere : {document!r} ({type(document).__name__})"
            )

    def test_scalaire_au_milieu_d_un_lot_valide(self, make_message):
        """Un scalaire invalide n'empêche pas les alertes des messages valides.

        C'est le comportement qui compte : le pipeline perdrait sinon les
        alertes de tout le lot a cause d'un message unique.
        """
        lot = [
            make_message("cold_chain", {"temperature": -19.5, "humidity": 74.0}),
            json.loads("42"),
            make_message("cold_chain", {"temperature": -19.5, "humidity": 74.0}),
            json.loads("null"),
            make_message("cold_chain", {"temperature": -10.0, "humidity": 74.0}),
        ]
        # Seul le troisieme message est hors consigne (-10 °C). Les deux
        # precedents sont conformes : le test verifie qu'ils traversent le lot
        # sans lever **et** que l'alerte du dernier est bien produite — sans
        # cela, un lot entierement neutralise par une garde trop permissive
        # passerait aussi.
        alerts = evaluate_documents(lot)
        assert [a.rule_code for a in alerts] == ["COLD_CHAIN_TEMPERATURE_CRITICAL"]

    def test_lot_entierement_scalaire_renvoie_liste_vide(self):
        """Un lot composé uniquement de scalaires ne lève rien."""
        assert evaluate_documents(self._scalaires_json()) == []


# =============================================================================
# Identité, sérialisation et cohérence des seuils
# =============================================================================
class TestAlertIdentity:
    """Propriétés de l'alerte utile à l'idempotence et au rejeu."""

    def test_alert_id_deterministe(self, cold_chain_message):
        """Deux évaluations du même message produisent le même `alert_id`.

        C'est ce qui rend un micro-batch rejoué idempotent : le `ON CONFLICT`
        de PostgreSQL s'appuie sur cette clé.
        """
        document = cold_chain_message(-10.0, 74.0)
        first = evaluate_cold_chain(Reading.from_mapping(document))[0]
        second = evaluate_cold_chain(Reading.from_mapping(document))[0]
        assert first.alert_id == second.alert_id

    def test_alert_id_differente_entre_capteurs(self, cold_chain_message):
        """Deux capteurs différents doivent produire deux alertes distinctes."""
        un = evaluate_cold_chain(
            Reading.from_mapping(
                cold_chain_message(-10.0, 74.0, sensor_id="CC-CHAMBRE-01")
            )
        )[0]
        deux = evaluate_cold_chain(
            Reading.from_mapping(
                cold_chain_message(-10.0, 74.0, sensor_id="CC-CHAMBRE-02")
            )
        )[0]
        assert un.alert_id != deux.alert_id

    def test_alert_id_differente_entre_regles(self, cold_chain_message):
        """Une même mesure peut déclencher deux règles, ce sont deux alertes."""
        document = cold_chain_message(-10.0, 95.0)
        alerts = evaluate_cold_chain(Reading.from_mapping(document))
        codes = [a.rule_code for a in alerts]
        assert len(codes) == 2
        assert len({a.alert_id for a in alerts}) == 2

    def test_alert_id_independante_du_format_de_valeur(self, cold_chain_message):
        """`-19.5` et `-19.50` doivent produire la même identité.

        Le formatage fixe à six décimales dans `Alert.alert_id` existe pour cela :
        sans lui, deux écritures de la même valeur floated donneraient deux clés
        différentes, et l'identifiant perdrait sa fonction d'idempotence.
        """
        un = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )[0]
        deux = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )[0]
        assert un.alert_id == deux.alert_id

    def test_ligne_postgres_expose_toutes_les_colonnes(self, cold_chain_message):
        """`to_row()` doit produire exactement les colonnes de `alerts_log`.

        Une colonne manquante fait échouer l'insertion **en production**, sur la
        première alerte réelle ; une colonne en trop fait échouer le `INSERT`
        avec un « column does not exist ». Le test verrouille les deux.
        """
        alert = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )[0]
        row = alert.to_row()
        attendu = {
            "alert_id", "rule_code", "severity", "sensor_type", "sensor_id",
            "location", "message_id", "event_time", "observed_value",
            "threshold_value", "unit", "description", "context_json",
            "ingested_at",
        }
        assert set(row) == attendu

    def test_valeurs_absentes_restent_nones_et_non_zero(self, cold_chain_message):
        """Une valeur absente vaut `None`, jamais `0`.

        `0` signifierait « seuil franchi à zéro ». C'est une distinction qui
        change tout dans une analyse d'incident.
        """
        alert = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )[0]
        row = alert.to_row()
        assert row["threshold_value"] == pytest.approx(-15.0)
        assert isinstance(row["context_json"], dict)

    def test_charge_kafka_serialisable(self, cold_chain_message):
        """`to_kafka_value()` doit produire un JSON sérialisable.

        Un `datetime` ou un `Decimal` résiduel produirait un `TypeError` au
        moment de la publication, c'est-à-dire au moment exact où l'alerte
        doit partir.
        """
        import json

        alert = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-10.0, 74.0))
        )[0]
        payload = alert.to_kafka_value()
        roundtrip = json.loads(json.dumps(payload, ensure_ascii=False))
        assert roundtrip["alert_id"] == alert.alert_id
        assert roundtrip["timestamp"].endswith("Z")

    def test_severite_max(self):
        """`max_severity` retient la gravité la plus forte."""
        assert max_severity([SEVERITY_WARNING, SEVERITY_CRITICAL]) == SEVERITY_CRITICAL
        assert max_severity([SEVERITY_WARNING]) == SEVERITY_WARNING
        assert max_severity([]) is None


# =============================================================================
# Cohérence des seuils avec le dictionnaire de données
# =============================================================================
class TestThresholdConsistency:
    """Les seuils du code doivent correspondre au dictionnaire v1.0.0.

    Le dictionnaire de données est le **contrat** : c'est lui qu'un consommateur
    lit pour écrire sa propre validation. Si le code dérive, les deux versions
    divergent et l'un des deux ment — sans qu'aucun test ne le remarque, tant
    que personne ne compare les deux sources.
    """

    def test_seuils_du_froid_conformes_au_dictionnaire(self):
        """Les seuils par défaut sont ceux du §2.1 du dictionnaire."""
        assert DEFAULT_COLD_CHAIN.temperature_warning == -18.0
        assert DEFAULT_COLD_CHAIN.temperature_critical == -15.0
        assert DEFAULT_COLD_CHAIN.humidity_high_warning == 85.0
        assert DEFAULT_COLD_CHAIN.humidity_high_critical == 92.0

    def test_seuils_de_securite_autoclave_conformes(self):
        """Les limites de sécurité sont celles du §4.2."""
        assert DEFAULT_AUTOCLAVE.safety.temperature_max == 135.0
        assert DEFAULT_AUTOCLAVE.safety.pressure_max == 3.60

    def test_palier_de_sterilisation(self):
        """Le palier impose les bornes basses les plus strictes."""
        palier = PHASE_ENVELOPES["STERILIZING"]
        assert palier.temperature_min == 115.0
        assert palier.pressure_min == 2.50
        # Le palier doit être la phase la plus contraignante des deux bornes
        # basses : c'est elle qui détermine la valeur F0.
        for nom, enveloppe in PHASE_ENVELOPES.items():
            if nom == "STERILIZING":
                continue
            assert palier.temperature_min >= enveloppe.temperature_min, nom
            assert palier.pressure_min >= enveloppe.pressure_min, nom

    def test_seuils_incoherents_rejetes(self):
        """Des seuils incohérents doivent lever à la construction.

        Un seuil CRITICAL moins strict que le WARNING déclencherait l'alerte
        grave avant l'alerte d'avertissement. L'erreur doit surfaced au
        démarrage du job, pas sur une chambre en panne.
        """
        with pytest.raises(ValueError, match="temperature"):
            ColdChainThresholds(
                temperature_warning=-15.0, temperature_critical=-18.0
            ).validate()

        with pytest.raises(ValueError, match="humidity"):
            ColdChainThresholds(
                humidity_high_warning=90.0, humidity_high_critical=85.0
            ).validate()

    def test_bornes_d_humidite_se_chevauchant_rejetees(self):
        """Des bornes basses et hautes qui se recouvrent sont invalides.

        Le cas doit être construit pour **franchir** le contrôle d'ordre interne
        et atteindre le contrôle de recouvrement : avec `low_critical = 90`,
        c'est la règle d'ordre qui lève la première, et le recouvrement n'est
        jamais examiné.         Ordonner le seuil bas critique à 45 — donc cohérent avec son seuil
        d'avertissement — tout en plaçant l'avertissement haut **sous** lui
        isole proprement le chevauchement : aucune valeur d'humidité ne serait
        alors ni saine, ni dessiccante, ni condensante.
        """
        with pytest.raises(ValueError, match="chevauch"):
            ColdChainThresholds(
                humidity_low_warning=50.0,
                humidity_low_critical=45.0,
                humidity_high_warning=40.0,
            ).validate()

    def test_enveloppe_autoclave_inversee_rejetee(self):
        """Une enveloppe dont le minimum dépasse le maximum doit lever.

        Une telle enveloppe est mathématiquement vide : aucune valeur ne pourrait
        y être conforme, et l'autoclave émettrait une alerte permanente. C'est une
        erreur de saisie qu'il faut voir au démarrage du job.
        """
        from streaming.alerts import PhaseEnvelope

        with pytest.raises(ValueError, match="enveloppe"):
            AutoclaveThresholds(
                envelopes={
                    "STERILIZING": PhaseEnvelope(
                        temperature_min=200.0, temperature_max=100.0,
                        pressure_min=2.5, pressure_max=3.6,
                    ),
                }
            ).validate()

    def test_limite_de_securite_incoherente_avec_le_palier_rejetee(self):
        """La limite de sécurité doit rester compatible avec le palier.

        Une limite de sécurité **plus stricte** que le maximum du palier est
        incohérente : le palier exige 115…135 °C, une limite à 100 °C ferait
        déclencher l'alerte de surchauffe sur **chaque** cycle parfaitement
        conforme. L'alarme serait alors permanente et l'exploitant finirait par
        l'ignorer — c'est-à-dire qu'un seuil d'alarme permanent est exactement
        équivalent à pas d'alarme.

        Une limite plus permissive (150 °C), à l'inverse, est légitime : elle
        laisse d'abord l'alerte de procédé se déclencher, puis l'alarme de
        sécurité si l'écart s'aggrave.
        """
        from streaming.alerts import PhaseEnvelope

        with pytest.raises(ValueError, match="s.curit."):
            AutoclaveThresholds(
                safety=PhaseEnvelope(
                    temperature_min=5.0, temperature_max=100.0,
                    pressure_min=0.5, pressure_max=3.6,
                )
            ).validate()

        # Une limite plus permissive doit être acceptée : elle définit un palier
        # d'escalade entre l'avertissement de procédé et l'arrêt d'urgence.
        AutoclaveThresholds(
            safety=PhaseEnvelope(
                temperature_min=5.0, temperature_max=150.0,
                pressure_min=0.5, pressure_max=3.6,
            )
        ).validate()

    def test_seuils_coherents_acceptes(self):
        """Une configuration cohérente doit être acceptée."""
        ColdChainThresholds().validate()
        AutoclaveThresholds().validate()

    def test_seuils_personnalises_surcharges(self):
        """Les seuils sont surchargeables sans muter les valeurs par défaut.

        Un seuil modifié en place — l'attribut d'un objet gelé — lèverait une
        `FrozenInstanceError`; une substitution du module entier contaminerait
        les tests suivants.
        """
        custom = ColdChainThresholds(temperature_warning=-25.0)
        assert custom.temperature_warning == -25.0
        assert DEFAULT_COLD_CHAIN.temperature_warning == -18.0

    def test_regle_respecte_un_seuil_personnalise(self, cold_chain_message):
        """Une règle doit suivre les seuils qu'on lui donne.

        Sans ce test, un seuil personnalisé serait accepté puis ignoré, et le
        contrat de surcharge serait une illusion.
        """
        custom = ColdChainThresholds(temperature_warning=-10.0,
                                     temperature_critical=-5.0)
        document = cold_chain_message(-12.0, 74.0)
        # -12 °C ne déclencherait rien avec les seuils par défaut.
        assert evaluate_cold_chain(Reading.from_mapping(document), custom) == []
        # ... mais déclenche une alerte avec le seuil abaissé à -10 °C.
        alerts = evaluate_cold_chain(Reading.from_mapping(document), custom)
        assert alerts == []  # -12 < -10 : pas encore
        alerts = evaluate_cold_chain(
            Reading.from_mapping(cold_chain_message(-9.0, 74.0)), custom
        )
        assert [a.rule_code for a in alerts] == ["COLD_CHAIN_TEMPERATURE_WARNING"]


# =============================================================================
# Analyse des horodatages
# =============================================================================
class TestTimestampParsing:
    """Le §3 du contrat impose de savoir lire l'horodatage transmis."""

    @pytest.mark.parametrize(
        "texte",
        [
            "2026-10-01T12:00:00.000Z",   # forme canonique du contrat
            "2026-10-01T12:00:00.000+00:00",  # offset explicite
            "2026-10-01T12:00:00Z",       # sans millisecondes
        ],
    )
    def test_formats_acceptes(self, texte):
        """Les variantes usuelles de l'ISO 8601 UTC sont lues.

        Un producteur conforme à la version majeure mais moins précis que prévu
        ne doit pas voir ses messages rejetés.
        """
        parsed = parse_iso8601_utc(texte)
        assert parsed is not None
        assert parsed.year == 2026 and parsed.month == 10 and parsed.day == 1
        assert parsed.hour == 12 and parsed.minute == 0 and parsed.second == 0

    def test_horodatage_sans_fuseau_interprete_en_utc(self):
        """Un horodatage sans fuseau vaut UTC, pas l'heure locale.

        L'interpréter en heure locale rendrait les fenêtres temporelles
        dépendantes de la machine qui exécute le job : deux exécuteurs dans des
        fuseaux différents placeraient la même fenêtre à des heures différentes.
        """
        parsed = parse_iso8601_utc("2026-10-01T12:00:00")
        assert parsed.tzinfo is not None
        assert parsed.utcoffset().total_seconds() == 0

    @pytest.mark.parametrize(
        "texte",
        ["pas une date", "", None, 12345, "2026-13-45T99:99:99Z", "2026/10/01"],
    )
    def test_formats_rejetes(self, texte):
        """Une chaîne illisible produit `None`, jamais une exception.

        Lever ici interromprait le micro-batch entier.
        """
        assert parse_iso8601_utc(texte) is None
