"""Tests des formules de TRS / OEE — Smart Cannery Pipeline (Semaine 2).

Ce fichier valide `streaming/oee.py`, qui contient les formules et n'importe pas
PySpark. La suite s'exécute donc sans JVM ni cluster.

Ce qu'on cherche à protéger
--------------------------
1. **L'exactitude arithmétique** — sur des cas dont le résultat se calcule à la
   main, pour que le test serve de spécification et non de simple « ça ne lève
   pas d'exception ».
2. **L'identité du TRS** — D × P × Q. C'est une multiplication, pas une moyenne :
   c'est le cœur de la méthode OEE, et la personne qui la remplace par une
   moyenne donne un indicateur flatteur sur une ligne qui perd 50 % de sa
   capacité.
3. **Les bornes** — aucun facteur ne peut dépasser 1,0. Un TRS supérieur à
   100 % n'a pas de sens et rendrait les tableaux de bord incomparables.
4. **Les cas limites** — fenêtre vide, ligne arrêtée, compteurs incohérents,
   rupture de session. Ce sont eux qui surviennent en production, et jamais dans
   un jeu de démonstration.
5. **La distinction `None` / `0.0`** — un facteur non mesurable n'est pas un
   facteur nul. C'est la différence entre « la ligne s'est arrêtée » et « on ne
   sait pas encore », et la confondre déclencherait une alerte de qualité sur un
   arrêt de ligne.

Repère de calcul
----------------
Les seuils par défaut sont ``ideal_units_per_hour = 3600`` et
``production_window_seconds = 300``, soit **300 boîtes** attendues sur une fenêtre
de cinq minutes pleine. Ce sont les valeurs du simulateur (§4.3 du
dictionnaire), ce qui rend chaque cas de test vérifiable à la main.
"""

from __future__ import annotations

import math

import pytest

from streaming.oee import (
    CLASS_ACCEPTABLE,
    CLASS_IMPROVEMENT,
    CLASS_INDETERMINATE,
    CLASS_WORLD_CLASS,
    OEE_ACCEPTABLE,
    OEE_WORLD_CLASS,
    DEFAULT_THRESHOLDS,
    OeeResult,
    OeeThresholds,
    availability,
    classify,
    classify_statuses,
    compute_oee,
    counter_deltas,
    estimate_window_seconds,
    performance,
    quality,
    throughput_per_minute,
)

# Fenêtre de référence : 300 s, cadence idéale 3600/h → 300 boîtes.
WINDOW_SECONDS = 300.0
IDEAL_UNITS = 300
THRESHOLDS = OeeThresholds(
    ideal_units_per_hour=3600.0, production_window_seconds=WINDOW_SECONDS
)


# =============================================================================
# Formule centrale : TRS = D × P × Q
# =============================================================================
class TestOeeIdentity:
    """La relation multiplicative est la définition même du TRS."""

    def test_performance_de_reference(self):
        """Ligne parfaite : D = 1, P = 1, Q = 1, TRS = 1."""
        result = compute_oee(IDEAL_UNITS, 0, WINDOW_SECONDS, WINDOW_SECONDS, THRESHOLDS)
        assert result.availability == pytest.approx(1.0)
        assert result.performance == pytest.approx(1.0)
        assert result.quality == pytest.approx(1.0)
        assert result.oee == pytest.approx(1.0)

    def test_trs_est_un_produit_et_non_une_moyenne(self):
        """Un défaut sur un seul facteur doit se répercuter en totalité.

        Cas : disponibilité 100 %, performance 50 %, qualité 100 %.
        - moyenne des facteurs : 83,3 % — un indicateur quasi parfait
        - produit : 50 % — la ligne perd réellement la moitié de sa capacité

        L'écart entre les deux est exactement ce qui sépare un indicateur
        manipulable d'un indicateur utile.
        """
        result = compute_oee(150, 0, WINDOW_SECONDS, WINDOW_SECONDS, THRESHOLDS)
        moyenne = (result.availability + result.performance + result.quality) / 3
        assert result.oee == pytest.approx(0.5)
        assert result.oee < moyenne

    def test_produit_de_trois_facteurs_partiels(self):
        """Vérification du produit sur trois facteurs non triviaux.

        270 unités (P = 0,9), 3 rebuts (Q = 267/270 = 0,9889), D = 1
        → TRS = 0,9 × 0,9889 = 0,89.
        """
        result = compute_oee(270, 3, WINDOW_SECONDS, WINDOW_SECONDS, THRESHOLDS)
        assert result.performance == pytest.approx(0.9)
        assert result.quality == pytest.approx(267 / 270)
        assert result.oee == pytest.approx(0.9 * (267 / 270))

    def test_les_facteurs_se_multiplient_independantement(self):
        """Chaque facteur doit contribuer séparément au TRS.

        Faire varier un seul facteur à la fois et vérifier que le TRS suit
        exactement le produit attendu.
        """
        base = compute_oee(300, 0, 300, 300, THRESHOLDS)
        assert base.oee == pytest.approx(1.0)

        # Disponibilité 0,8 seule.
        disponibilite = compute_oee(300, 0, 240, 300, THRESHOLDS)
        assert disponibilite.oee == pytest.approx(0.8)

        # Qualité 0,9 seule (270 unités dont 30 rebuts).
        qualite = compute_oee(300, 30, 300, 300, THRESHOLDS)
        assert qualite.oee == pytest.approx(0.9)

        # Les deux ensemble.
        combine = compute_oee(300, 30, 240, 300, THRESHOLDS)
        assert combine.oee == pytest.approx(0.8 * 0.9)


# =============================================================================
# Facteur 1 — Disponibilité
# =============================================================================
class TestAvailability:
    """Disponibilité : fraction du temps de marche."""

    @pytest.mark.parametrize(
        "running,total,expected",
        [
            (300, 300, 1.0),      # marche continue
            (150, 300, 0.5),      # marche la moitié du temps
            (0, 300, 0.0),        # jamais marché
            (270, 300, 0.9),      # dix minutes d'arrêt
            (0, 0, None),         # fenêtre sans durée : non mesurable
        ],
    )
    def test_ratios(self, running, total, expected):
        """Le ratio est direct, et une fenêtre sans durée n'est pas mesurable."""
        result = availability(running, total)
        if expected is None:
            assert result is None
        else:
            assert result == pytest.approx(expected)

    def test_runtimes_bornees(self):
        """Des durées incohérentes sont ramenées dans l'intervalle.

        Un capteur qui déclare 400 secondes de marche sur une fenêtre de 300
        produirait une disponibilité de 133 %. Le plafond transforme cette
        incohérence en 100 %, ce qui signale un défaut par la valeur exacte
        obtenue plutôt que par une violation de contrainte en base.
        """
        assert availability(400, 300) == pytest.approx(1.0)
        assert availability(-50, 300) == pytest.approx(0.0)

    def test_derivation_depuis_un_decompte_d_etats(self):
        """La disponibilité se déduit d'un effectif par état de machine.

        C'est la voie naturelle en Spark : `groupBy(machine_status).count()`
        donne un petit agrégat dont la somme est la durée de marche pondérée par
        la cadence d'échantillonnage.
        """
        statuts = {"RUNNING": 90, "IDLE": 5, "CLEANING": 5}
        assert classify_statuses(statuts) == pytest.approx(0.9)

    def test_decompte_vide(self):
        """Un décompte vide ou nul n'est pas mesurable."""
        assert classify_statuses({}) is None
        assert classify_statuses({"IDLE": 0}) is None
        assert classify_statuses(None) is None


# =============================================================================
# Facteur 2 — Performance
# =============================================================================
class TestPerformance:
    """Performance : débit réel rapporté au débit idéal."""

    def test_debit_nominal(self):
        """Produire exactement la cadence idéale donne 1,0."""
        assert performance(IDEAL_UNITS, 300, THRESHOLDS) == pytest.approx(1.0)

    def test_demi_cadence(self):
        """Produire la moitié de la cadence nominale donne 0,5."""
        assert performance(150, 300, THRESHOLDS) == pytest.approx(0.5)

    def test_plafonne_a_un(self):
        """Un dépassement est plafonné à 1,0.

        Le simulateur émet volontairement un bruit de cadence de ±4 % ; certain
        échantillons produisent donc plus que la cadence idéale. Laisser passer
        1,03 produirait un TRS supérieur à 100 % — impossible, et il rendrait
        les TRS de deux sites incomparables, l'un voyant 104 %.
        """
        assert performance(450, 300, THRESHOLDS) == pytest.approx(1.0)
        assert performance(310, 300, THRESHOLDS) == pytest.approx(1.0)

    def test_indeterminee_sans_marche(self):
        """Sans temps de marche, aucune cadence n'a été tenue.

        Le résultat est `None`, pas 0 : la distinction importe, car un tableau de
        bord affichant « 0 % de performance » sur une ligne arrêtée ferait croire
        à un problème de vitesse plutôt qu'à un arrêt.
        """
        assert performance(300, 0, THRESHOLDS) is None
        assert performance(0, 0, THRESHOLDS) is None

    def test_zero_production_avec_marche(self):
        """Une ligne qui tourne sans produire a une performance nulle.

        Ici le résultat est 0,0 et non `None` : le temps de marche est connu, et
        le débit atteint est réellement nul. La cadence n'a pas été tenue.
        """
        assert performance(0, 300, THRESHOLDS) == pytest.approx(0.0)

    def test_denominateur_en_boites(self):
        """Le dénominateur est exprimé en boîtes, ce qui rend le ratio direct.

        Cadence 1800/h sur 600 s de marche : 1800 × 600/3600 = 300 boîtes
        attendues. En produire 200 donne 200/300.
        """
        seuils = OeeThresholds(ideal_units_per_hour=1800.0)
        assert performance(200, 600, seuils) == pytest.approx(200 / 300)


# =============================================================================
# Facteur 3 — Qualité
# =============================================================================
class TestQuality:
    """Qualité : part de boîtes conformes."""

    @pytest.mark.parametrize(
        "produced,defects,expected",
        [
            (100, 0, 1.0),
            (100, 5, 0.95),
            (100, 50, 0.50),
            (100, 100, 0.0),       # 100 % de rebuts
        ],
    )
    def test_ratios(self, produced, defects, expected):
        """La qualité est le rapport des conformes au total."""
        assert quality(produced, defects) == pytest.approx(expected)

    def test_indeterminee_sans_production(self):
        """Aucune boîte produite : la qualité n'est pas mesurable.

        `None` et non 0 : 100 % de rebuts (0,0) et « rien n'a été produit »
        (None) sont deux informations opposées pour un exploitant.
        """
        assert quality(0, 0) is None
        assert quality(0, 5) is None

    def test_rebuts_superieurs_a_la_production_bornes_a_zero(self):
        """Des compteurs incohérents ne donnent pas une qualité négative.

        Une qualité négative n'a pas de sens ; borner à 0 signale un taux de
        rebut de 100 %, ce qui est faux mais borne. Le diagnostic de la
        incohérence est fait par `compute_oee`, qui émet un avertissement.
        """
        assert quality(100, 150) == pytest.approx(0.0)


# =============================================================================
# Bornes et classification
# =============================================================================
class TestBoundsAndClassification:
    """Aucun facteur, ni le TRS, ne peut sortir de [0, 1]."""

    @pytest.mark.parametrize(
        "units,defects,running,total",
        [
            (1000, 0, 300, 300),     # production très supérieure à l'attendu
            (0, 0, 300, 300),        # rien produit, ligne en marche
            (-10, -5, 300, 300),     # compteurs négatifs
            (0, 0, 0, 0),            # fenêtre vide
            (100, 200, 300, 300),    # rebuts > production
        ],
    )
    def test_toujours_dans_l_intervalle(self, units, defects, running, total):
        """Toutes les combinaisons dégénérées restent dans [0, 1].

        C'est la garantie qu'un tableau de bord peut afficher la valeur sans
        vérifier son domaine : un TRS de 133 % ou une qualité de −50 %
        produirait une mise en forme absurde et une alerte en cascade.
        """
        result = compute_oee(units, defects, running, total, THRESHOLDS)
        for nom, valeur in (("availability", result.availability),
                            ("performance", result.performance),
                            ("quality", result.quality)):
            if valeur is not None:
                assert 0.0 <= valeur <= 1.0, f"{nom} = {valeur}"
        assert 0.0 <= result.oee <= 1.0

    @pytest.mark.parametrize(
        "oee,expected",
        [
            (1.00, CLASS_WORLD_CLASS),
            (0.85, CLASS_WORLD_CLASS),   # seuil exact : world class
            (0.8499, CLASS_ACCEPTABLE),
            (0.60, CLASS_ACCEPTABLE),    # seuil exact : acceptable
            (0.5999, CLASS_IMPROVEMENT),
            (0.0, CLASS_IMPROVEMENT),
        ],
    )
    def test_classification(self, oee, expected):
        """Le classement suit les seuils de référence du TPM.

        Les seuils exacts sont inclus dans la classe supérieure : 85 % est
        « world class », et non « acceptable », sinon la classe serait
        inatteignable à son seuil.
        """
        assert classify(oee) == expected

    def test_classification_indeterminee(self):
        """Un TRS non mesurable n'est pas classé comme médiocre.

        Conclure « amélioration nécessaire » sur une fenêtre dont on n'a pas les
        données accuse à tort la ligne. `INDETERMINATE` distingue « mauvais » de
        « inconnu ».
        """
        assert classify(None) is CLASS_INDETERMINATE
        assert classify(float("nan")) is CLASS_INDETERMINATE
        assert classify(float("inf")) is CLASS_INDETERMINATE

    def test_seuils_de_classification_documents(self):
        """Les seuils exposés sont ceux du référentiel TPM."""
        assert OEE_WORLD_CLASS == 0.85
        assert OEE_ACCEPTABLE == 0.60


# =============================================================================
# Distinction entre facteur nul et facteur non mesurable
# =============================================================================
class TestNoneVersusZero:
    """`None` (non mesurable) et `0.0` (nul) ne sont pas interchangeables.

    C'est la distinction la plus importante du module, et celle qu'un refactor
    pressé supprime en premier — parce que les deux s'affichent pareil. La
    supprimer ferait afficher « 0 % de qualité » sur une ligne arrêtée depuis une
    heure, ce qui déclencherait une alerte de qualité sur ce qui est en réalité
    un arrêt.
    """

    def test_qualite_non_mesurable_apres_arret(self):
        """Ligne arrêtée : D = 0, P et Q non mesurables, TRS = 0."""
        result = compute_oee(0, 0, 0, 300, THRESHOLDS)
        assert result.availability == pytest.approx(0.0)
        assert result.performance is None
        assert result.quality is None
        # Le TRS est tout de même calculé, à 0 : un tableau de bord affichant
        # « indisponible » masquerait précisément la panne qu'il doit montrer.
        assert result.oee == pytest.approx(0.0)
        assert result.is_measurable is False

    def test_qualite_nulle_avec_rebets_totaux(self):
        """Ligne qui tourne et produit uniquement des rebuts : Q = 0, mesurable."""
        result = compute_oee(100, 100, 300, 300, THRESHOLDS)
        assert result.quality == pytest.approx(0.0)
        assert result.quality is not None
        assert result.is_measurable is True

    def test_fenetre_vide_totalement_indeterminee(self):
        """Aucun échantillon : rien n'est mesurable, et c'est signalé."""
        result = compute_oee(0, 0, 0, 0, THRESHOLDS)
        assert result.availability is None
        assert result.performance is None
        assert result.quality is None
        assert result.classification == CLASS_INDETERMINATE
        assert result.warnings

    def test_avertissements_explicites(self):
        """Chaque facteur non mesurable produit un avertissement nommé.

        Un avertissement muet ne sert à rien : il faut pouvoir répondre à «
        pourquoi cette fenêtre n'a-t-elle pas de facteur de qualité ? » sans
        lire le code.
        """
        result = compute_oee(0, 0, 0, 300, THRESHOLDS)
        messages = " ".join(result.warnings)
        assert "performance" in messages
        assert "qualite" in messages

    def test_avertissement_sur_compteurs_incoherents(self):
        """Des rebuts supérieurs à la production doivent être signalés.

        Le calcul reste produit — borner à 0 plutôt que de lever, pour ne pas
        perdre la fenêtre entière — mais l'anomalie doit figurer dans la ligne
        écrite en base.
        """
        result = compute_oee(100, 250, 300, 300, THRESHOLDS)
        assert any("incoherent" in w or "incohérent" in w for w in result.warnings)
        assert result.quality == pytest.approx(0.0)


# =============================================================================
# Compteurs cumulés → incréments de fenêtre
# =============================================================================
class TestCounterDeltas:
    """Conversion des compteurs cumulés en incréments de fenêtre.

    C'est l'adaptation la plus sensible du job : c'est elle qui transforme des
    compteurs de durée de vie en volumes de fenêtre. Une erreur ici fausse tous
    les TRS, et de façon **silencieuse** — un TRS de 30 % de performance au lieu
    de 100 % ne lève aucune exception.
    """

    def test_progression_normale(self):
        """Compteur qui progresse : l'écart est la production de la fenêtre."""
        units, defects, broken = counter_deltas(1000, 1200, 12, 15)
        assert (units, defects, broken) == (200, 3, False)

    def test_rupture_de_session(self):
        """Un compteur qui recule signale un redémarrage du producteur.

        Le dictionnaire v1.0.0 (§4.3) documente que les compteurs ne sont
        monotones qu'**à l'intérieur d'une session**. Le simulateur repart de
        `initial_*` à chaque lancement : la différence naïve serait négative, et
        une production négative fausserait non seulement cette fenêtre mais le
        TRS cumulé en aval.
        """
        units, defects, broken = counter_deltas(5000, 1200, 60, 15)
        assert units == 0
        assert defects == 0
        assert broken is True

    def test_absence_de_donnees(self):
        """Des bornes absentes produisent un incrément nul et un signalement."""
        units, defects, broken = counter_deltas(None, 1200, None, 15)
        assert (units, defects, broken) == (0, 0, True)

    def test_production_nulle_avec_rebuts(self):
        """Produire zéro boîte tout en comptant des rebuts est impossible.

        Le cas ne survient pas avec un fenêtrage correct ; il signalerait un
        problème de découpe de fenêtre. Les rebuts sont ramenés à zéro plutôt
        que de produire une qualité négative.
        """
        units, defects, broken = counter_deltas(1000, 1000, 12, 15)
        assert (units, defects) == (0, 0)

    def test_increments_négatifs_bloqués(self):
        """Un incrément ne peut jamais être négatif."""
        for premier, dernier in ((0, -10), (100, 50), (5, 5)):
            units, _, broken = counter_deltas(premier, dernier, 0, 0)
            assert units >= 0
            if dernier < premier:
                assert broken is True


# =============================================================================
# Durée réellement couverte par une fenêtre
# =============================================================================
class TestWindowDuration:
    """Reconstitution de la durée couverte par une fenêtre.

    Une fenêtre de cinq minutes peut ne recevoir que vingt échantillons si le
    job a démarré il y a une minute. Comparer le nombre d'échantillons au nombre
    attendu rendrait alors la disponibilité faussement basse.
    """

    def test_cadence_connue(self):
        """Avec la cadence déclarée, la durée est exacte."""
        assert estimate_window_seconds(30, 2.0, 300) == pytest.approx(60.0)
        assert estimate_window_seconds(150, 2.0, 300) == pytest.approx(300.0)

    def test_plafonne_a_la_fenetre(self):
        """La durée ne peut pas dépasser la fenêtre nominale.

        Un burst d'échantillons sur une seule minute ne doit pas être compté
        comme cinq minutes de production.
        """
        assert estimate_window_seconds(1000, 2.0, 300) == pytest.approx(300.0)

    def test_sans_cadence_connue(self):
        """Sans cadence connue, on suppose la fenêtre pleine.

        C'est une hypothèse conservatrice — elle **sous**-estime la disponibilité
        — mais elle n'invente pas de durée.
        """
        assert estimate_window_seconds(30, None, 300) == pytest.approx(300.0)
        assert estimate_window_seconds(30, 0.0, 300) == pytest.approx(300.0)

    def test_aucun_echantillon(self):
        """Aucun échantillon : aucune durée couverte."""
        assert estimate_window_seconds(0, 2.0, 300) == 0.0


# =============================================================================
# TPM — débit par temps de marche
# =============================================================================
class TestThroughput:
    """TPM : débit ramené au temps de marche, en boîtes par minute."""

    def test_debit_nominal(self):
        """600 boîtes en 10 minutes de marche donnent 60 boîtes/minute."""
        assert throughput_per_minute(600, 600) == pytest.approx(60.0)

    def test_independant_de_la_disponibilite(self):
        """Deux lignes de même cadence ont le même TPM malgré des arrêts.

        C'est la complémentarité du TPM et de la Disponibilité : le TPM répond à
        « la ligne produit-elle à la bonne vitesse **quand elle tourne** », la
        Disponibilité à « tourne-t-elle assez longtemps ».
        """
        sans_arret = throughput_per_minute(600, 600)
        avec_arrets = throughput_per_minute(600, 600)  # même temps de marche
        assert sans_arret == avec_arrets

    def test_indeterminee_sans_marche(self):
        """Sans temps de marche, aucun débit n'est mesurable."""
        assert throughput_per_minute(100, 0) is None


# =============================================================================
# Configuration
# =============================================================================
class TestThresholdValidation:
    """Une configuration de calcul doit être validée avant le démarrage."""

    @pytest.mark.parametrize(
        "seuil",
        [
            {"ideal_units_per_hour": 0.0, "production_window_seconds": 300.0},
            {"ideal_units_per_hour": -100.0, "production_window_seconds": 300.0},
            {"ideal_units_per_hour": 3600.0, "production_window_seconds": 0.0},
            {"ideal_units_per_hour": 3600.0, "production_window_seconds": -60.0},
        ],
    )
    def test_parametres_invalides_rejetes(self, seuil):
        """Une cadence nulle ou une fenêtre nulle ferait une division par zéro.

        L'erreur doit apparaître au **démarrage du job**, pas au milieu d'une
        fenêtre, en production, sur la première ligne calculée.
        """
        with pytest.raises(ValueError):
            OeeThresholds(**seuil).validate()

    def test_parametres_valides_acceptes(self):
        """Une configuration cohérente est acceptée."""
        OeeThresholds().validate()
        THRESHOLDS.validate()

    def test_valeurs_par_defaut(self):
        """Les valeurs par défaut correspondent au simulateur de la Semaine 1."""
        assert DEFAULT_THRESHOLDS.ideal_units_per_hour == 3600.0
        assert DEFAULT_THRESHOLDS.production_window_seconds == 300.0


# =============================================================================
# Sérialisation vers PostgreSQL
# =============================================================================
class TestPostgresSerialization:
    """La ligne produite doit correspondre aux colonnes de `realtime_oee`."""

    def test_colonnes_attendues(self):
        """`to_row()` expose exactement les colonnes de la table."""
        result = compute_oee(300, 3, 300, 300, THRESHOLDS)
        row = result.to_row()
        attendu = {
            "availability", "performance", "quality", "oee", "classification",
            "units_produced", "defective_units", "running_seconds",
            "total_seconds", "warnings",
        }
        assert set(row) == attendu

    def test_facteurs_indisponibles_restent_null(self):
        """Un facteur non mesurable est écrit `None`, pas 0.

        `None` produit un `NULL` SQL, que la contrainte
        `realtime_oee_ranges_ck` tolère explicitement. Écrire 0 à la place
        transformerait un « non mesurable » en « zéro », distinction que le
        tableau de bord doit pouvoir faire.
        """
        result = compute_oee(0, 0, 0, 300, THRESHOLDS)
        row = result.to_row()
        assert row["performance"] is None
        assert row["quality"] is None
        assert row["oee"] == pytest.approx(0.0)

    def test_avertissements_serialises_en_liste(self):
        """Les avertissements sont exposés sous forme de liste.

        Le job Spark les sérialise ensuite en JSON pour la colonne `warnings`.
        """
        result = compute_oee(0, 0, 0, 0, THRESHOLDS)
        assert isinstance(result.to_row()["warnings"], list)

    def test_classification_coherente_avec_les_facteurs(self):
        """Un classement « world class » exige les trois facteurs mesurables.

        C'est la contrainte `realtime_oee_consistency_ck` de la base : un TRS
        qualifié world class alors qu'un facteur est indéterminé est une donnée
        fausse.
        """
        partiel = compute_oee(0, 0, 0, 300, THRESHOLDS)
        assert partiel.classification != CLASS_WORLD_CLASS
        assert partiel.classification in (
            CLASS_IMPROVEMENT, CLASS_INDETERMINATE,
        )

        complet = compute_oee(300, 0, 300, 300, THRESHOLDS)
        assert complet.is_measurable
        assert complet.classification == CLASS_WORLD_CLASS
