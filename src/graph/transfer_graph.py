"""Partie 6: sommets et arêtes du graphe patients / établissements / services."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MULTI_GROUP = "MULTI-GROUPES"


def department_id(facility_col: str, department_col: str):
    """Service propre à un établissement: D-F-012-cardiologie."""
    ascii_name = F.translate(F.lower(F.col(department_col)), "éèêàç", "eeeac")
    return F.concat(F.lit("D-"), F.col(facility_col), F.lit("-"), F.regexp_replace(ascii_name, r"[^a-z0-9]+", "-"))


def build_edges(events: DataFrame, facilities: DataFrame) -> DataFrame:
    """Arêtes typées; hospital_group est celui de l'établissement source de l'événement."""
    groups = facilities.select("facility_id", "hospital_group")
    ev = events.join(F.broadcast(groups), "facility_id").withColumn(
        "dept_id", department_id("facility_id", "department")
    )

    def edges(df, src, dst, relationship, with_event=True):
        none = F.lit(None).cast("string")
        return df.select(
            F.col(src).alias("src"), F.col(dst).alias("dst"),
            F.lit(relationship).alias("relationship"),
            (F.col("visit_id") if with_event else none).alias("visit_id"),
            (F.col("patient_id") if with_event else none).alias("patient_id"),
            (F.col("event_time") if with_event else F.lit(None).cast("timestamp")).alias("event_time"),
            "hospital_group",
        )

    has_department = ev.select("facility_id", "dept_id", "hospital_group").distinct()
    return (
        edges(ev.where("status = 'ARRIVED'"), "patient_id", "facility_id", "ADMITTED_AT")
        .unionByName(edges(ev.where("status = 'CARE_STARTED'"), "patient_id", "dept_id", "TREATED_IN"))
        .unionByName(edges(has_department, "facility_id", "dept_id", "HAS_DEPARTMENT", with_event=False))
        .unionByName(edges(ev.where("status = 'TRANSFERRED'"), "facility_id", "transfer_to", "TRANSFERRED_TO"))
    )


def build_vertices(events: DataFrame, facilities: DataFrame) -> DataFrame:
    """Sommets id / type / hospital_group (préfixes P-, F- et D- : aucune collision)."""
    groups = facilities.select("facility_id", "hospital_group")
    ev = events.join(F.broadcast(groups), "facility_id")
    patients = ev.groupBy(F.col("patient_id").alias("id")).agg(
        F.when(F.countDistinct("hospital_group") == 1, F.first("hospital_group"))
        .otherwise(F.lit(MULTI_GROUP)).alias("hospital_group")
    ).select("id", F.lit("patient").alias("type"), "hospital_group", F.col("id").alias("name"))
    establishments = facilities.select(
        F.col("facility_id").alias("id"), F.lit("facility").alias("type"), "hospital_group", "name"
    )
    departments = ev.select(
        department_id("facility_id", "department").alias("id"),
        F.lit("department").alias("type"), "hospital_group", F.col("department").alias("name"),
    ).distinct()
    return patients.unionByName(establishments).unionByName(departments)
