"""Partie 6 (GraphFrames): graphe, contrôles, motifs, degrés, anomalies."""

from __future__ import annotations

import time

from graphframes import GraphFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.batch.dataframe_analysis import read_facilities_df
from src.common.spark_session import create_spark_session
from src.common.storage import load_config
from src.graph.transfer_graph import build_edges, build_vertices

PATIENT_TRANSFERS_MIN = 4      # transferts par patient
RECEIVED_SHARE_FACTOR = 2.0    # part reçue >= 2 x la part uniforme du groupe
DEGREE_SIGMA = 2.0             # degré > moyenne + 2 écarts-types
OUT_RATE_MAX = 0.25            # transferts sortants / admissions

config = load_config()
out = config.gold_graph_analysis
spark = create_spark_session("UrgenceNet-Part6-GraphFrames", config=config)
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir("/opt/spark/spark-events/graph-checkpoints")


def section(title):
    print(f"\n== {title}", flush=True)


def save(df, name):
    df.repartition("hospital_group").write.mode("overwrite").partitionBy("hospital_group").parquet(f"{out}/{name}")


events = spark.read.parquet(config.silver_urgences_history).cache()
facilities = read_facilities_df(spark, f"file://{config.facilities_local_path}").cache()
fac = facilities.select("facility_id", "hospital_group", F.col("type").alias("facility_type"), "name", "city")

section("Versions")
print("spark", spark.version, "| scala", spark.sparkContext._jvm.scala.util.Properties.versionNumberString())

# --- Cohérence des données, avant de construire le graphe -------------------
transfers = events.where("status = 'TRANSFERRED'")
known = [r.facility_id for r in facilities.select("facility_id").collect()]
total = transfers.count()
unknown = transfers.where(F.col("transfer_to").isNull() | ~F.col("transfer_to").isin(known))
self_transfers = transfers.where(F.col("transfer_to") == F.col("facility_id"))
section("Cohérence des transferts")
print(f"transferts={total} destination_inconnue={unknown.count()} auto_transferts={self_transfers.count()}")

vertices = build_vertices(events, facilities).cache()
edges = build_edges(events, facilities).cache()
save(vertices, "vertices")
save(edges, "edges")
graph = GraphFrame(vertices, edges)

section("Sommets par type et groupe")
vertices.groupBy("type").pivot("hospital_group").count().na.fill(0).orderBy("type").show(truncate=False)
print("sommets", vertices.count(), "identifiants_distincts", vertices.select("id").distinct().count())
section("Arêtes par type et groupe")
edges.groupBy("relationship").pivot("hospital_group").count().na.fill(0).orderBy("relationship").show(truncate=False)
print("arêtes", edges.count())
dangling = edges.join(vertices, edges.dst == vertices.id, "left_anti").count()
print("arêtes_pendantes", dangling)

# --- Transferts entre groupes ------------------------------------------------
moves = (
    edges.where("relationship = 'TRANSFERRED_TO'")
    .join(fac.select(F.col("facility_id").alias("dst"), F.col("hospital_group").alias("dst_group"),
                     F.col("facility_type").alias("dst_type")), "dst")
    .withColumn("inter_group", F.col("hospital_group") != F.col("dst_group"))
    .cache()
)
section("Contrôle des transferts entre groupes (autorisés vers un CHU seulement)")
moves.groupBy("inter_group").count().orderBy("inter_group").show()
moves.where("inter_group").groupBy("hospital_group", "dst_group", "dst_type").count().orderBy("hospital_group", "dst_group", "dst_type").show(40, False)
violations = moves.where("inter_group AND dst_type <> 'CHU'").cache()
print("violations", violations.count())
violations.select("hospital_group", "src", "dst", "dst_group", "dst_type", "visit_id").orderBy("src", "visit_id").show(30, False)

# --- Motifs ------------------------------------------------------------------
fac_vertices = vertices.where("type = 'facility'")
tedges = moves.select("src", "dst", "hospital_group", "visit_id", "patient_id", "event_time").cache()
transfer_graph = GraphFrame(fac_vertices, tedges)
pairs = tedges.groupBy("src", "dst").agg(F.count("*").alias("weight"))
pair_graph = GraphFrame(fac_vertices, pairs)

chains = pair_graph.find("(a)-[ab]->(b); (b)-[bc]->(c)").where("a.id <> c.id")
loops = pair_graph.find("(a)-[ab]->(b); (b)-[ba]->(a)").where("a.id < b.id")
patient_chains = transfer_graph.find("(a)-[e1]->(b); (b)-[e2]->(c)").where(
    "a.id <> c.id AND e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time").cache()
patient_loops = transfer_graph.find("(a)-[e1]->(b); (b)-[e2]->(a)").where(
    "e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time").cache()
admissions = GraphFrame(vertices.where("type IN ('patient','facility')"), edges.where("relationship = 'ADMITTED_AT'"))
multi = (
    admissions.find("(p)-[e1]->(f1); (p)-[e2]->(f2)").where("f1.id < f2.id")
    .select(F.col("p.id").alias("patient_id"), F.col("p.hospital_group").alias("hospital_group")).distinct().cache()
)
section("Motifs GraphFrames")
print("paires_de_transfert_distinctes", pairs.count())
print("chaines_A_B_C_entre_etablissements", chains.count())
print("boucles_A_B_A_entre_etablissements", loops.count())
print("chaines_A_B_C_meme_patient", patient_chains.count())
print("boucles_A_B_A_meme_patient", patient_loops.count())
print("patients_admis_dans_plusieurs_etablissements", multi.count())
chains.select(F.col("a.id").alias("A"), F.col("ab.weight").alias("A->B"), F.col("b.id").alias("B"),
              F.col("bc.weight").alias("B->C"), F.col("c.id").alias("C")).orderBy(F.desc(F.col("A->B") + F.col("B->C"))).show(5)
loops.select(F.col("a.id").alias("A"), F.col("b.id").alias("B"), F.col("ab.weight").alias("A->B"),
             F.col("ba.weight").alias("B->A")).orderBy(F.desc(F.col("A->B") + F.col("B->A"))).show(5)
for label, df in (("chaines meme patient", patient_chains), ("boucles meme patient", patient_loops)):
    print(label)
    df.select("e1.patient_id", F.col("a.id").alias("A"), F.col("b.id").alias("B"), F.col("e2.dst").alias("C"),
              F.col("e1.event_time").alias("t1"), F.col("e2.event_time").alias("t2")).orderBy("t1").show(10, False)

motifs = (
    patient_chains.select(F.col("a.hospital_group").alias("hospital_group"), F.lit("chaine_meme_patient").alias("motif"),
                          F.col("e1.patient_id").alias("patient_id"), F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"))
    .unionByName(patient_loops.select(F.col("a.hospital_group").alias("hospital_group"), F.lit("boucle_meme_patient").alias("motif"),
                 F.col("e1.patient_id").alias("patient_id"), F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("a.id").alias("c")))
    .unionByName(chains.select(F.col("a.hospital_group").alias("hospital_group"), F.lit("chaine_etablissements").alias("motif"),
                 F.lit(None).cast("string").alias("patient_id"), F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c")))
    .unionByName(loops.select(F.col("a.hospital_group").alias("hospital_group"), F.lit("boucle_etablissements").alias("motif"),
                 F.lit(None).cast("string").alias("patient_id"), F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("a.id").alias("c")))
)
save(motifs, "motifs")

# --- Degrés : chaque transfert est une arête (multigraphe) ------------------
t0 = time.perf_counter()
transfer_graph.inDegrees.collect()
transfer_graph.outDegrees.collect()
gf_seconds = time.perf_counter() - t0
degrees = (
    fac.join(transfer_graph.inDegrees.withColumnRenamed("id", "facility_id"), "facility_id", "left")
    .join(transfer_graph.outDegrees.withColumnRenamed("id", "facility_id"), "facility_id", "left")
    .na.fill(0, ["inDegree", "outDegree"])
)
degrees = degrees.cache()
section("Degrés GraphFrames (arête = un transfert)")
print(f"lignes={degrees.count()} temps_s={gf_seconds:.2f}")
degrees.select("facility_id", "hospital_group", "facility_type", "inDegree", "outDegree").orderBy(F.desc("inDegree")).show(8, False)
degrees.select("facility_id", "hospital_group", "facility_type", "inDegree", "outDegree").orderBy(F.desc("outDegree")).show(8, False)
save(degrees.withColumnRenamed("inDegree", "gf_in").withColumnRenamed("outDegree", "gf_out"), "graphframes_degrees")

# --- Anomalies ---------------------------------------------------------------
per_patient = tedges.groupBy("patient_id").agg(
    F.count("*").alias("n"), F.min_by("hospital_group", "event_time").alias("hospital_group"))
section("Transferts par patient")
per_patient.groupBy("n").count().orderBy("n").show()
intra = moves.where("NOT inter_group").groupBy(F.col("dst").alias("facility_id"), "hospital_group").agg(F.count("*").alias("received"))
share = (
    fac.join(intra, ["facility_id", "hospital_group"], "left").na.fill(0, ["received"])
    .withColumn("share", F.col("received") / F.sum("received").over(Window.partitionBy("hospital_group")))
    .withColumn("limit", F.lit(RECEIVED_SHARE_FACTOR) / F.count("*").over(Window.partitionBy("hospital_group")))
)
stats = degrees.agg(F.avg("inDegree"), F.stddev_pop("inDegree"), F.avg("outDegree"), F.stddev_pop("outDegree")).first()
in_limit, out_limit = stats[0] + DEGREE_SIGMA * stats[1], stats[2] + DEGREE_SIGMA * stats[3]
print(f"seuil_degre_entrant={in_limit:.1f} seuil_degre_sortant={out_limit:.1f}")
admitted = edges.where("relationship = 'ADMITTED_AT'").groupBy(F.col("dst").alias("facility_id")).agg(F.count("*").alias("admitted"))
out_rate = degrees.join(admitted, "facility_id").withColumn("rate", F.col("outDegree") / F.col("admitted"))


def rule(df, name, entity, value, limit, note):
    return df.select("hospital_group", F.lit(name).alias("rule"), F.col(entity).alias("entity"),
                     F.round(F.col(value).cast("double"), 4).alias("value"),
                     (limit if not isinstance(limit, (int, float)) else F.lit(float(limit))).cast("double").alias("threshold"),
                     note.alias("detail"))


anomalies = (
    rule(per_patient.where(F.col("n") >= PATIENT_TRANSFERS_MIN), "R1 patient >= 4 transferts", "patient_id", "n",
         PATIENT_TRANSFERS_MIN, F.lit(""))
    .unionByName(rule(share.where("share >= limit"), "R2 part recue >= 2x part uniforme", "facility_id", "share",
                      F.col("limit"), F.col("facility_type")))
    .unionByName(rule(degrees.where(F.col("inDegree") > in_limit), "R3 degre entrant eleve", "facility_id", "inDegree",
                      in_limit, F.col("facility_type")))
    .unionByName(rule(degrees.where(F.col("outDegree") > out_limit), "R3 degre sortant eleve", "facility_id", "outDegree",
                      out_limit, F.col("facility_type")))
    .unionByName(rule(out_rate.where(F.col("rate") > OUT_RATE_MAX), "R6 taux sortant > 25 %", "facility_id", "rate",
                      OUT_RATE_MAX, F.col("facility_type")))
    .unionByName(rule(patient_loops.select(F.col("a.hospital_group").alias("hospital_group"), F.col("e1.patient_id").alias("patient_id"),
                      F.concat_ws("->", "a.id", "b.id", "a.id").alias("path"), F.lit(1).alias("one")),
                      "R4 boucle meme patient", "patient_id", "one", 1, F.col("path")))
    .unionByName(rule(violations.withColumn("one", F.lit(1)), "R5 inter-groupe hors CHU", "patient_id", "one", 1,
                      F.concat_ws("->", "src", "dst")))
).cache()
section("Anomalies")
anomalies.groupBy("rule").pivot("hospital_group").count().na.fill(0).orderBy("rule").show(truncate=False)
anomalies.where("rule LIKE 'R1%' OR rule LIKE 'R2%' OR rule LIKE 'R3%' OR rule LIKE 'R4%' OR rule LIKE 'R6%'").orderBy("rule", F.desc("value")).show(60, False)
save(anomalies, "anomalies")

# Pertinence : un transfert est-il suivi d'une admission à l'arrivée ?
arrivals = edges.where("relationship = 'ADMITTED_AT'").select(
    "patient_id", F.col("dst").alias("arr_fac"), F.col("event_time").alias("arr_time"))
followed = tedges.join(arrivals, (tedges.patient_id == arrivals.patient_id) & (tedges.dst == arrivals.arr_fac)
                       & arrivals.arr_time.between(tedges.event_time, tedges.event_time + F.expr("INTERVAL 24 HOURS")), "left_semi").count()
section("Pertinence des règles")
print(f"transferts_suivis_d_une_admission_a_destination_sous_24h={followed} sur {total}")
spark.stop()
