"""Partie 6: comparaison GraphFrames / GraphX, table par établissement, export et figure."""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import FancyArrowPatch
from pyspark.sql import functions as F

from src.common.spark_session import create_spark_session
from src.common.storage import load_config

MIN_LABELLED = 10  # volume minimal d'un arc dessiné et étiqueté
COLORS = {"GHT-Nord": "#00758f", "GHT-Atlantique": "#009640", "GHT-Sud": "#e76f51"}
TITLES = {"GHT-Nord": "GHT-Nord (Tanger)", "GHT-Atlantique": "GHT-Atlantique (Casablanca, Rabat)", "GHT-Sud": "GHT-Sud (Marrakech)"}
CENTERS = {"GHT-Nord": (0, 0), "GHT-Atlantique": (3.5, 0), "GHT-Sud": (7, 0)}
RADII = {"GHT-Nord": 1.15, "GHT-Atlantique": 1.45, "GHT-Sud": 1.15}

config = load_config()
out = config.gold_graph_analysis
spark = create_spark_session("UrgenceNet-Part6-Compare", config=config, master="local[2]")
spark.sparkContext.setLogLevel("ERROR")

gf = spark.read.parquet(f"{out}/graphframes_degrees")
gx = spark.read.parquet(f"{out}/graphx_metrics")
network = gx.where("scope = 'RESEAU'").select(
    "facility_id", F.col("in_degree").alias("gx_in"), F.col("out_degree").alias("gx_out"),
    F.col("component").alias("component"), F.col("pagerank_weighted").alias("pagerank_reseau"))
group = gx.where("scope <> 'RESEAU'").select(
    "facility_id", F.col("in_degree").alias("in_degree_groupe"), F.col("out_degree").alias("out_degree_groupe"),
    F.col("component").alias("component_groupe"), F.col("pagerank_weighted").alias("pagerank_groupe"),
    F.col("pagerank_unweighted").alias("pagerank_groupe_non_pondere"))
metrics = gf.join(network, "facility_id").join(group, "facility_id").cache()

rows = metrics.count()
diff = metrics.where("gf_in <> gx_in OR gf_out <> gx_out").count()
totals = metrics.agg(F.sum("gf_in"), F.sum("gx_in"), F.sum("gf_out"), F.sum("gx_out")).first()
print(f"COMPARAISON etablissements={rows} degres_differents={diff} sommes(gf_in,gx_in,gf_out,gx_out)={tuple(totals)}")
metrics.repartition("hospital_group").write.mode("overwrite").partitionBy("hospital_group").parquet(f"{out}/facility_metrics")
metrics.select("hospital_group", "facility_id", "facility_type", "gf_in", "gx_in", "gf_out", "gx_out",
               F.round("pagerank_groupe", 4).alias("pr_groupe"), F.round("pagerank_groupe_non_pondere", 4).alias("pr_non_pondere"),
               F.round("pagerank_reseau", 4).alias("pr_reseau"), "component").orderBy("hospital_group", F.desc("pr_groupe")).show(40, False)

pairs = (spark.read.parquet(f"{out}/edges").where("relationship = 'TRANSFERRED_TO'")
         .groupBy("src", "dst").count().toPandas())
anomalies = spark.read.parquet(f"{out}/anomalies").where("rule LIKE 'R5%'").groupBy("detail").count().toPandas()
nodes = metrics.select("facility_id", "hospital_group", "facility_type", "pagerank_groupe").toPandas()

pos = {}
for g, members in nodes.sort_values("facility_id").groupby("hospital_group"):
    cx, cy = CENTERS[g]
    for k, fid in enumerate(members.facility_id):
        a = np.pi / 2 - 2 * np.pi * k / len(members)
        pos[fid] = (cx + RADII[g] * np.cos(a), cy + RADII[g] * np.sin(a))

fig, ax = plt.subplots(figsize=(13, 5))
size = {r.facility_id: 260 + 2600 * r.pagerank_groupe for r in nodes.itertuples()}
top = pairs[pairs["count"] >= MIN_LABELLED]
radius = {f: np.sqrt(v) / 2 + 2 for f, v in size.items()}
for e in top.itertuples():
    ax.add_patch(FancyArrowPatch(pos[e.src], pos[e.dst], arrowstyle="-|>", mutation_scale=9, color="#5f6c78", alpha=0.55,
                                 lw=0.35 + e[3] / 9,
                                 connectionstyle="arc3,rad=0.16", shrinkA=radius[e.src], shrinkB=radius[e.dst], zorder=1))
    (x1, y1), (x2, y2) = pos[e.src], pos[e.dst]
    mx, my = (x1 + x2) / 2 + 0.08 * (y2 - y1), (y1 + y2) / 2 - 0.08 * (x2 - x1)
    ax.text(mx, my, str(e[3]), fontsize=6.5, ha="center", va="center", color="#283440",
            bbox=dict(boxstyle="round,pad=0.08", fc="white", ec="none", alpha=0.85), zorder=5)
for a in anomalies.itertuples():
    s, d = a.detail.split("->")
    ax.add_patch(FancyArrowPatch(pos[s], pos[d], arrowstyle="-|>", mutation_scale=8, color="#82001e", lw=0.8, ls="--",
                                 connectionstyle="arc3,rad=-0.12", alpha=0.75, shrinkA=radius[s], shrinkB=radius[d], zorder=1))
for r in nodes.itertuples():
    x, y = pos[r.facility_id]
    chu = r.facility_type == "CHU"
    ax.scatter(x, y, s=size[r.facility_id], color=COLORS[r.hospital_group], zorder=3,
               edgecolor="#82001e" if chu else "white", linewidth=1.8 if chu else 0.8)
    ax.text(x, y, r.facility_id, fontsize=6, ha="center", va="center", color="white", weight="bold", zorder=4)
for g, (cx, cy) in CENTERS.items():
    ax.text(cx, 1.95, TITLES[g], ha="center", fontsize=11, weight="bold", color=COLORS[g])
ax.plot([], [], color="#5f6c78", label=f"Transferts (arc étiqueté si volume >= {MIN_LABELLED})")
ax.plot([], [], color="#82001e", ls="--", label="Transfert inter-groupe hors CHU (anomalie)")
ax.scatter([], [], color="white", edgecolor="#82001e", linewidth=1.8, label="CHU (taille = PageRank du groupe)")
ax.legend(loc="lower center", ncol=3, fontsize=8.5, frameon=False, bbox_to_anchor=(0.5, -0.06))
ax.set_xlim(-1.6, 8.6); ax.set_ylim(-1.95, 2.2); ax.set_aspect("equal"); ax.axis("off")
target = Path("/workspace/reports/figures/partie6_transferts.png")
fig.savefig(target, dpi=200, bbox_inches="tight", facecolor="white")
# Même figure en TikZ, pour le rapport (aucune image à téléverser dans Overleaf).
short = {"GHT-Nord": "MySQLBlue", "GHT-Atlantique": "EMSIgreen", "GHT-Sud": "JavaOrange"}
tex = []
for r in nodes.sort_values("facility_id").itertuples():
    x, y = pos[r.facility_id]
    d = 0.42 + 1.6 * r.pagerank_groupe
    style = ",chu" if r.facility_type == "CHU" else ""
    tex.append(f"\\node[fac={short[r.hospital_group]}{style},minimum size={d:.2f}cm] ({r.facility_id[2:]}) at ({x * 1.9:.2f},{y * 1.9:.2f}) {{{r.facility_id[2:]}}};")
for e in top.itertuples():
    tex.append(f"\\draw[flux,line width={0.3 + e[3] / 14:.2f}pt] ({e.src[2:]}) to[bend left=14] node[vol] {{{e[3]}}} ({e.dst[2:]});")
for a in anomalies.itertuples():
    s, d = a.detail.split("->")
    tex.append(f"\\draw[anom] ({s[2:]}) to[bend right=8] ({d[2:]});")
target.with_suffix(".tex").write_text("\n".join(tex) + "\n")
print("FIGURE", target, "arcs_dessines", len(top), "anomalies", int(anomalies["count"].sum()))
spark.stop()
