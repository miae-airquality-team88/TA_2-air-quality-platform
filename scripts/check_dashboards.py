"""Vérifie les tableaux de bord Grafana versionnés (AQ-62).

Lancé par les tests (donc par la CI) : un tableau de bord cassé est refusé
en PR, comme du code. Vérifie pour chaque fichier grafana/dashboards/*.json :
  - JSON valide, uid et titre présents, uid unique entre les fichiers ;
  - chaque panneau a un id unique, une position et au moins une requête SQL ;
  - chaque requête utilise une source déclarée dans le provisioning ;
  - aucun panneau ne déborde de la grille (24 colonnes).

    python -m scripts.check_dashboards
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DASHBOARDS = ROOT / "grafana" / "dashboards"
DATASOURCES = ROOT / "grafana" / "provisioning" / "datasources" / "datasources.yml"


def provisioned_uids(path=DATASOURCES):
    return set(re.findall(r"^\s*uid:\s*(\S+)", path.read_text(encoding="utf-8"), re.M))


def check_dashboard(path, known_uids):
    """Liste des problèmes du fichier (vide = correct)."""
    problems = []
    try:
        board = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return [f"{path.name} : JSON invalide ({exc})"]
    for key in ("uid", "title", "panels"):
        if not board.get(key):
            problems.append(f"{path.name} : « {key} » manquant")
    ids = set()
    for panel in board.get("panels", []):
        name = f"{path.name} / {panel.get('title', '?')}"
        if panel.get("id") in ids:
            problems.append(f"{name} : id {panel.get('id')} en double")
        ids.add(panel.get("id"))
        grid = panel.get("gridPos") or {}
        if grid.get("x", 0) + grid.get("w", 0) > 24 or grid.get("w", 0) <= 0:
            problems.append(f"{name} : position hors de la grille ({grid})")
        targets = panel.get("targets") or []
        if not targets:
            problems.append(f"{name} : aucune requête")
        for target in targets:
            uid = (target.get("datasource") or panel.get("datasource") or {}).get("uid")
            if uid not in known_uids:
                problems.append(f"{name} : source « {uid} » non provisionnée")
            if not (target.get("rawSql") or "").strip().upper().startswith(("SELECT", "WITH")):
                problems.append(f"{name} : requête SQL absente ou qui n'est pas une lecture")
    return problems


def check_all(folder=DASHBOARDS, datasources=DATASOURCES):
    known = provisioned_uids(datasources)
    problems, uids = [], {}
    files = sorted(Path(folder).glob("*.json"))
    for path in files:
        problems += check_dashboard(path, known)
        uid = json.loads(path.read_text(encoding="utf-8")).get("uid")
        if uid in uids:
            problems.append(f"{path.name} : uid « {uid} » déjà utilisé par {uids[uid]}")
        uids[uid] = path.name
    return files, problems


def main():
    files, problems = check_all()
    for p in problems:
        print("ERREUR", p)
    print(f"{len(files)} tableau(x) de bord vérifié(s), {len(problems)} problème(s)")
    raise SystemExit(1 if problems else 0)


if __name__ == "__main__":
    main()
