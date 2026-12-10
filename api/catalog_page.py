"""Page web du catalogue de données : GET /catalog (AQ-63).

Lit les tables catalog_* remplies chaque jour par le DAG catalog_refresh
(AQ-61) et les affiche dans une page HTML autonome (aucune ressource
externe) : pour chaque jeu de données, sa description, son responsable,
sa fraîcheur, sa complétude, ses colonnes et sa lignée (amont et aval).
"""
from html import escape

KIND_LABELS = {"source": "Source", "topic": "Topic Kafka", "table": "Table PostgreSQL",
               "fichier": "Fichiers", "modele": "Modèle ML"}
STATUS_LABELS = {"ok": ("OK", "ok"), "a_surveiller": ("À surveiller", "warn"),
                 "en_retard": ("En retard", "late"), "vide": ("Vide", "late")}


def load_catalog(conn):
    """Toutes les informations du catalogue, prêtes à afficher."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT d.name, d.kind, d.description, d.owner, d.location, d.row_count,
                   d.last_updated_at, d.refreshed_at, q.freshness_hours, q.completeness, q.status
            FROM catalog_datasets d
            LEFT JOIN LATERAL (SELECT freshness_hours, completeness, status FROM catalog_quality
                               WHERE dataset = d.name ORDER BY day DESC LIMIT 1) q ON true
            ORDER BY d.kind, d.name""")
        keys = ["name", "kind", "description", "owner", "location", "row_count",
                "last_updated_at", "refreshed_at", "freshness_hours", "completeness", "status"]
        datasets = [dict(zip(keys, row)) for row in cur.fetchall()]
        cur.execute("""SELECT dataset, column_name, data_type, is_nullable FROM catalog_columns
                       ORDER BY dataset, position""")
        columns = {}
        for dataset, name, data_type, nullable in cur.fetchall():
            columns.setdefault(dataset, []).append((name, data_type, nullable))
        cur.execute("SELECT source, target, transformation, job FROM catalog_lineage "
                    "ORDER BY source, target")
        lineage = [dict(zip(["source", "target", "transformation", "job"], r))
                   for r in cur.fetchall()]
    return {"datasets": datasets, "columns": columns, "lineage": lineage}


def _fmt_rows(value):
    return f"{value:,}".replace(",", " ") if value is not None else "–"


def _fmt_hours(value):
    if value is None:
        return "–"
    return f"{value:.1f} h" if value < 48 else f"{value / 24:.1f} j"


def _fmt_ratio(value):
    return f"{value:.1%}".replace(".", ",") if value is not None else "–"


def _edges(lineage, name):
    upstream = [e for e in lineage if e["target"] == name]
    downstream = [e for e in lineage if e["source"] == name]
    return upstream, downstream


def _edge_list(edges, other_end):
    if not edges:
        return "<p class='muted'>Aucun</p>"
    items = "".join(
        f"<li><a href='#{escape(e[other_end])}'>{escape(e[other_end])}</a> — "
        f"{escape(e['transformation'])} <code>{escape(e['job'])}</code></li>" for e in edges)
    return f"<ul>{items}</ul>"


def render_catalog(catalog):
    """HTML de la page du catalogue."""
    datasets, lineage = catalog["datasets"], catalog["lineage"]
    refreshed = max((d["refreshed_at"] for d in datasets if d["refreshed_at"]), default=None)
    cards = []
    for d in datasets:
        label, css = STATUS_LABELS.get(d["status"], ("–", "none"))
        upstream, downstream = _edges(lineage, d["name"])
        cols = catalog["columns"].get(d["name"], [])
        col_rows = "".join(
            f"<tr><td><code>{escape(n)}</code></td><td>{escape(t)}</td>"
            f"<td>{'oui' if nullable else 'non'}</td></tr>" for n, t, nullable in cols)
        col_table = (f"<table><tr><th>Colonne</th><th>Type</th><th>Peut être vide</th></tr>"
                     f"{col_rows}</table>") if cols else "<p class='muted'>Pas de colonnes</p>"
        cards.append(f"""
<details class="card" id="{escape(d['name'])}" data-kind="{escape(d['kind'])}">
  <summary>
    <span class="name">{escape(d['name'])}</span>
    <span class="kind">{escape(KIND_LABELS.get(d['kind'], d['kind']))}</span>
    <span class="badge {css}">{label}</span>
    <span class="desc">{escape(d['description'])}</span>
  </summary>
  <dl>
    <dt>Responsable</dt><dd>{escape(d['owner'] or '–')}</dd>
    <dt>Emplacement</dt><dd>{escape(d['location'] or '–')}</dd>
    <dt>Lignes</dt><dd>{_fmt_rows(d['row_count'])}</dd>
    <dt>Fraîcheur</dt><dd>{_fmt_hours(d['freshness_hours'])}</dd>
    <dt>Complétude</dt><dd>{_fmt_ratio(d['completeness'])}</dd>
  </dl>
  <div class="cols2">
    <div><h4>Amont (d'où viennent les données)</h4>{_edge_list(upstream, 'source')}</div>
    <div><h4>Aval (ce qu'on en fait)</h4>{_edge_list(downstream, 'target')}</div>
  </div>
  <h4>Colonnes</h4>{col_table}
</details>""")
    buttons = "".join(f"<button data-filter='{k}'>{v}</button>" for k, v in KIND_LABELS.items())
    return f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Catalogue de données — équipe TA_2</title>
<style>
body{{margin:0;font:15px/1.5 "Segoe UI",Roboto,Arial,sans-serif;background:#eef2f7;color:#1f2933}}
main{{max-width:1100px;margin:24px auto;padding:0 16px}}
h1{{color:#1d4ed8;margin:0}} .muted{{color:#52606d}}
.bar{{margin:16px 0;display:flex;gap:8px;flex-wrap:wrap}}
button{{border:1px solid #cbd2d9;background:#fff;border-radius:6px;padding:5px 12px;cursor:pointer}}
button.on{{background:#1d4ed8;color:#fff;border-color:#1d4ed8}}
.card{{background:#fff;border-radius:10px;margin:8px 0;padding:10px 16px;
      box-shadow:0 1px 2px rgba(0,0,0,.06)}}
summary{{cursor:pointer;display:grid;grid-template-columns:200px 140px 110px 1fr;gap:10px;
        align-items:center}}
.name{{font-weight:600}} .kind,.desc{{color:#52606d;font-size:14px}}
.badge{{font-size:12px;border-radius:10px;padding:2px 8px;text-align:center}}
.ok{{background:#dcfce7;color:#166534}} .warn{{background:#fef3c7;color:#92400e}}
.late{{background:#fee2e2;color:#991b1b}} .none{{background:#f1f5f9;color:#64748b}}
dl{{display:grid;grid-template-columns:140px 1fr;gap:4px 12px;margin:14px 0}}
dt{{color:#52606d}} dd{{margin:0}}
.cols2{{display:grid;grid-template-columns:1fr 1fr;gap:16px}}
table{{border-collapse:collapse;width:100%;font-size:14px}}
th,td{{border:1px solid #e4e7eb;padding:4px 8px;text-align:left}} th{{background:#f5f7fa}}
code{{background:#f1f5f9;border-radius:4px;padding:0 4px;font-size:13px}}
</style></head>
<body><main>
<h1>Catalogue de données</h1>
<p class="muted">Plateforme qualité de l'air — {len(datasets)} jeux de données,
{len(lineage)} liens de lignée. Mis à jour automatiquement par le DAG
<code>catalog_refresh</code>{f", dernier rafraîchissement : {refreshed:%d/%m/%Y %H:%M} UTC"
if refreshed else ""}.</p>
<div class="bar"><button data-filter="" class="on">Tout</button>{buttons}</div>
{''.join(cards) or "<p>Catalogue vide : lancez le DAG catalog_refresh.</p>"}
</main>
<script>
document.querySelectorAll('button[data-filter]').forEach(b => b.onclick = () => {{
  document.querySelectorAll('button[data-filter]').forEach(x => x.classList.remove('on'));
  b.classList.add('on');
  document.querySelectorAll('.card').forEach(c =>
    c.style.display = !b.dataset.filter || c.dataset.kind === b.dataset.filter ? '' : 'none');
}});
</script></body></html>"""
