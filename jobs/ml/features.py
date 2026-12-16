"""Feature engineering Spark pour le modele de disponibilite des bornes.

Cible : une borne sera-t-elle disponible (ni en session, ni en panne) au creneau
suivant (t + 30 min) ? Les features sont calculees au debut du creneau t
(uniquement avec de l'information passee ou contemporaine, sans fuite).

Fonction principale : compute_features(spark, grid_start_idx, grid_end_idx,
output_slot_idx=None, sample_pct=0) -> DataFrame
"""
from __future__ import annotations

import math
import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config import settings as S  # noqa: E402
from jobs.common import spark as SP  # noqa: E402

SLOT_SECONDS = 1800


def _load_sessions(spark):
    s = SP.read_delta(spark, S.silver("sessions_history"))
    return s.filter(F.col("status").isin("COMPLETED", "INTERRUPTED") & (F.col("end_ts") > F.col("start_ts"))) \
        .select(
            "session_id", "charge_point_id", "start_ts", "end_ts", "duration_min", "energy_kwh",
            (F.unix_timestamp("start_ts") / SLOT_SECONDS).cast("long").alias("start_idx"),
            F.greatest(
                (F.unix_timestamp("start_ts") / SLOT_SECONDS).cast("long"),
                ((F.unix_timestamp("end_ts") - 1) / SLOT_SECONDS).cast("long"),
            ).alias("end_idx"),
        )


def _time_band_expr(hour_col):
    return (F.when(hour_col < 6, "NUIT")
             .when(hour_col < 10, "MATIN")
             .when(hour_col < 16, "JOURNEE")
             .when(hour_col < 20, "SOIR")
             .otherwise("SOIREE"))


def compute_features(spark, grid_start_idx: int, grid_end_idx: int,
                     output_slot_idx: int | None = None, sample_pct: int = 0):
    """Calcule les features pour tous les creneaux [grid_start_idx, grid_end_idx].

    - output_slot_idx=None : mode entrainement (filtre heures d'ouverture + echantillonnage)
    - output_slot_idx=int  : mode scoring (uniquement ce creneau, toutes les bornes actives)
    """
    sessions = _load_sessions(spark).cache()

    # ---------------- referentiels des bornes actives ----------------------
    dim_cp = SP.read_delta(spark, S.gold("dim_charge_point")).filter(F.col("is_active") == F.lit(True))
    active = dim_cp.select("charge_point_id", "station_id", "station_name", "city",
                           "station_type", "power_kw", "power_class", "connector_type").cache()
    station_nb_points = active.groupBy("station_id").agg(F.count("*").alias("station_nb_points"))

    tariffs = SP.read_delta(spark, S.silver("dim_tariffs")) \
        .groupBy("power_class").agg(F.max("price_per_kwh").alias("price_per_kwh"))
    holidays = SP.read_delta(spark, S.silver("holidays")).select(F.col("date").alias("holiday_date"))

    # ---------------- grille borne x creneau --------------------------------
    slots = spark.range(grid_start_idx, grid_end_idx + 1).select(F.col("id").alias("slot_idx"))
    grid = active.select("charge_point_id", "station_id").join(F.broadcast(slots), how="cross").cache()

    # ---------------- activite : sessions demarrees par creneau ------------
    act = sessions.groupBy("charge_point_id", F.col("start_idx").alias("slot_idx")).agg(
        F.count("*").alias("sess_started"),
        F.sum("energy_kwh").alias("energy_started"),
    )
    grid = grid.join(act, ["charge_point_id", "slot_idx"], "left") \
        .fillna({"sess_started": 0, "energy_started": 0.0})

    w_point = Window.partitionBy("charge_point_id").orderBy("slot_idx")
    grid = grid \
        .withColumn("sessions_last_2h", F.sum("sess_started").over(w_point.rangeBetween(-4, -1)).cast("double")) \
        .withColumn("sessions_last_24h", F.sum("sess_started").over(w_point.rangeBetween(-48, -1)).cast("double")) \
        .withColumn("sessions_last_7d", F.sum("sess_started").over(w_point.rangeBetween(-336, -1)).cast("double")) \
        .withColumn("energy_last_24h", F.round(F.sum("energy_started").over(w_point.rangeBetween(-48, -1)), 3)) \
        .drop("sess_started", "energy_started")

    # ---------------- occupation par borne et creneau ----------------------
    occ = sessions.select("charge_point_id",
                          F.explode(F.sequence("start_idx", "end_idx")).alias("slot_idx")).distinct().cache()
    occ_now = occ.select("charge_point_id", "slot_idx", F.lit(1.0).alias("occupied_now"))
    occ_next = occ.select("charge_point_id", (F.col("slot_idx") - 1).alias("slot_idx"),
                          F.lit(1.0).alias("occupied_next"))
    grid = grid.join(occ_now, ["charge_point_id", "slot_idx"], "left") \
               .join(occ_next, ["charge_point_id", "slot_idx"], "left") \
               .fillna({"occupied_now": 0.0, "occupied_next": 0.0})

    # ---------------- pannes courantes / au creneau suivant ----------------
    faults = SP.read_delta(spark, S.silver("fault_intervals")) \
        .filter(F.col("fault_end_ts") > F.col("fault_start_ts"))
    fault_grid = faults.select(
        "charge_point_id",
        F.explode(F.sequence(
            (F.unix_timestamp("fault_start_ts") / SLOT_SECONDS).cast("long"),
            F.greatest((F.unix_timestamp("fault_start_ts") / SLOT_SECONDS).cast("long"),
                       ((F.unix_timestamp("fault_end_ts") - 1) / SLOT_SECONDS).cast("long")),
        )).alias("slot_idx"),
    ).distinct()
    f_now = fault_grid.select("charge_point_id", "slot_idx", F.lit(1.0).alias("faulted_now"))
    f_next = fault_grid.select("charge_point_id", (F.col("slot_idx") - 1).alias("slot_idx"),
                               F.lit(1.0).alias("faulted_next"))
    grid = grid.join(f_now, ["charge_point_id", "slot_idx"], "left") \
               .join(f_next, ["charge_point_id", "slot_idx"], "left") \
               .fillna({"faulted_now": 0.0, "faulted_next": 0.0})

    # ---------------- occupation et demande de la station ------------------
    occ_station = occ.join(F.broadcast(active.select("charge_point_id", "station_id")), "charge_point_id", "inner") \
        .groupBy("station_id", "slot_idx").agg(F.count("*").cast("double").alias("station_occupied_count"))
    sess_station = act.join(F.broadcast(active.select("charge_point_id", "station_id")), "charge_point_id", "inner") \
        .groupBy("station_id", "slot_idx").agg(F.sum("sess_started").cast("double").alias("station_sess_started"))
    station_grid = grid.select("station_id", "slot_idx").distinct() \
        .join(occ_station, ["station_id", "slot_idx"], "left") \
        .join(sess_station, ["station_id", "slot_idx"], "left") \
        .fillna({"station_occupied_count": 0.0, "station_sess_started": 0.0}) \
        .join(station_nb_points, "station_id", "left") \
        .withColumn("station_occupancy_rate",
                    F.round(F.col("station_occupied_count") / F.col("station_nb_points"), 4))
    w_station = Window.partitionBy("station_id").orderBy("slot_idx")
    station_grid = station_grid.withColumn(
        "station_sessions_24h",
        F.sum("station_sess_started").over(w_station.rangeBetween(-48, -1)).cast("double"),
    ).select("station_id", "slot_idx", "station_occupied_count", "station_occupancy_rate",
             "station_sessions_24h")
    grid = grid.join(station_grid, ["station_id", "slot_idx"], "left")

    # ---------------- profil historique de la borne (avant la grille) ------
    prior = sessions.filter(F.col("start_idx") < grid_start_idx)
    profile = prior.groupBy("charge_point_id").agg(
        F.avg("duration_min").alias("_avg_dur"),
        F.avg("energy_kwh").alias("_avg_energy"),
        F.avg(F.when(F.col("duration_min") > 60, 1.0).otherwise(0.0)).alias("_long_share"),
    )
    g = prior.agg(F.avg("duration_min").alias("g_dur"), F.avg("energy_kwh").alias("g_energy"),
                  F.avg(F.when(F.col("duration_min") > 60, 1.0).otherwise(0.0)).alias("g_share")).first()
    g_dur = float(g["g_dur"] or 45.0)
    g_energy = float(g["g_energy"] or 12.0)
    g_share = float(g["g_share"] or 0.35)
    grid = grid.join(F.broadcast(profile), "charge_point_id", "left") \
        .withColumn("point_avg_duration_min", F.round(F.coalesce(F.col("_avg_dur"), F.lit(g_dur)), 2)) \
        .withColumn("point_avg_energy_kwh", F.round(F.coalesce(F.col("_avg_energy"), F.lit(g_energy)), 2)) \
        .withColumn("point_long_session_share", F.round(F.coalesce(F.col("_long_share"), F.lit(g_share)), 4)) \
        .drop("_avg_dur", "_avg_energy", "_long_share")

    # ---------------- dimensions / calendrier -------------------------------
    grid = grid.join(F.broadcast(active), ["charge_point_id", "station_id"], "left") \
               .join(F.broadcast(station_nb_points), "station_id", "left") \
               .join(F.broadcast(tariffs), "power_class", "left")

    grid = grid.withColumn("slot_ts", F.timestamp_seconds(F.col("slot_idx") * SLOT_SECONDS)) \
        .withColumn("slot_date", F.to_date("slot_ts")) \
        .withColumn("hour", F.hour("slot_ts")) \
        .withColumn("day_of_week", ((F.dayofweek("slot_ts") + 5) % 7) + 1) \
        .withColumn("is_weekend", F.when(F.col("day_of_week") >= 6, F.lit(1.0)).otherwise(F.lit(0.0))) \
        .withColumn("is_holiday", F.lit(0.0)) \
        .withColumn("time_band", _time_band_expr(F.col("hour"))) \
        .withColumn("hour_sin", F.round(F.sin(2 * math.pi * F.col("hour") / 24.0), 5)) \
        .withColumn("hour_cos", F.round(F.cos(2 * math.pi * F.col("hour") / 24.0), 5)) \
        .withColumn("dow_sin", F.round(F.sin(2 * math.pi * F.col("day_of_week") / 7.0), 5)) \
        .withColumn("dow_cos", F.round(F.cos(2 * math.pi * F.col("day_of_week") / 7.0), 5)) \
        .withColumn("minutes_to_next_slot", F.lit(30.0))

    grid = grid.join(F.broadcast(holidays), grid["slot_date"] == holidays["holiday_date"], "left") \
        .withColumn("is_holiday", F.when(F.col("holiday_date").isNotNull(), F.lit(1.0)).otherwise(F.col("is_holiday"))) \
        .drop("holiday_date")

    # ---------------- cible : disponible a t + 30 min -----------------------
    grid = grid.withColumn(
        "label_available",
        F.when((F.col("occupied_next") == 0.0) & (F.col("faulted_next") == 0.0), F.lit(1.0)).otherwise(F.lit(0.0)),
    )

    # `city` figure a la fois comme attribut de contexte et comme feature
    # categorielle : on deduplique pour eviter DELTA_DUPLICATE_COLUMNS_FOUND.
    keep = list(dict.fromkeys(
        ["charge_point_id", "station_id", "station_name", "city", "slot_idx", "slot_ts", "slot_date",
         "label_available", "occupied_next", "faulted_next"] + S.FEATURE_COLS
    ))
    # Les features categorielles sont conservees telles quelles ; le modele applique StringIndexer.
    out = grid.select(*keep)

    if output_slot_idx is not None:
        out = out.filter(F.col("slot_idx") == F.lit(int(output_slot_idx)))
    else:
        # Heures d'ouverture 06:00 -> 22:30 et echantillonnage deterministe
        out = grid.filter((F.col("hour") >= S.ML_OPERATING_HOURS[0]) & (F.col("hour") < S.ML_OPERATING_HOURS[1])) \
            .filter(F.pmod(F.xxhash64("charge_point_id", "slot_idx"), 100) < sample_pct) \
            .select(*keep)
    return out


def current_slot_idx():
    """Index du creneau de 30 min en cours.

    Coherent avec `unix_timestamp(timestamp_naif)` de Spark en fuseau Europe/Paris :
    l'epoch UTC est divise par 1800.
    """
    import datetime as dt
    epoch = int(dt.datetime.now(dt.timezone.utc).timestamp())
    return epoch // SLOT_SECONDS


def slot_idx_to_datetime(slot_idx: int) -> "dt.datetime":
    """Convertit un index de creneau en heure locale naive (Europe/Paris)."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    epoch = int(slot_idx) * SLOT_SECONDS
    return dt.datetime.fromtimestamp(epoch, tz=dt.timezone.utc).astimezone(ZoneInfo("Europe/Paris")).replace(tzinfo=None)
