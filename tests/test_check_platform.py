"""La recette de bout en bout signale correctement les succès et les échecs (AQ-68).

Ces tests n'ont besoin d'aucun service : les contrôles sont remplacés par
des fonctions factices.
"""
import io

from scripts.check_platform import (
    CHECKS,
    PROFILES,
    Check,
    CheckFailed,
    print_report,
    run_checks,
)


def _ok():
    return "tout va bien"


def _echec():
    raise CheckFailed("service arrêté")


def _plantage():
    raise ZeroDivisionError("division par zéro")


def test_tout_vert_donne_le_code_0():
    report = run_checks([Check("base", "a", _ok), Check("api", "b", _ok)])
    assert report.exit_code == 0
    assert [r.ok for r in report.results] == [True, True]


def test_un_echec_donne_le_code_1_et_son_message():
    report = run_checks([Check("base", "a", _ok), Check("api", "b", _echec)])
    assert report.exit_code == 1
    assert report.failed[0].detail == "service arrêté"


def test_une_erreur_imprevue_n_arrete_pas_la_recette():
    report = run_checks([Check("base", "a", _plantage), Check("base", "b", _ok)])
    assert len(report.results) == 2
    assert "ZeroDivisionError" in report.results[0].detail
    assert report.results[1].ok


def test_filtre_par_profil():
    checks = [Check("base", "a", _ok), Check("api", "b", _echec)]
    report = run_checks(checks, profiles=["base"])
    assert [r.check.name for r in report.results] == ["a"]
    assert report.exit_code == 0


def test_le_rapport_affiche_la_piste_de_correction():
    out = io.StringIO()
    report = run_checks([Check("api", "API", _echec, hint="docker compose --profile api up -d")])
    print_report(report, out=out)
    text = out.getvalue()
    assert "ÉCHEC" in text and "--profile api" in text
    assert "NON prête" in text


def test_chaque_controle_a_un_profil_connu_et_une_piste():
    assert len(CHECKS) >= 12
    for check in CHECKS:
        assert check.profile in PROFILES
        assert check.hint
