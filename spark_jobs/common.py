"""Shared Spark helpers: the session, quarantine and MERGE."""
from __future__ import annotations

import logging
import os
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.schemas import KEYS, PARTITIONS, SILVER

log = logging.getLogger("silver")

HOMEBREW_JAVA = "/opt/homebrew/opt/openjdk@17"


def get_spark(app_name: str, local: bool = True) -> SparkSession:
    """On the Mac this starts a small local Spark. On EMR, spark-submit supplies Delta and the sizing."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if local:
        from delta import configure_spark_with_delta_pip

        if Path(HOMEBREW_JAVA).exists():
            os.environ.setdefault("JAVA_HOME", HOMEBREW_JAVA)
        builder = configure_spark_with_delta_pip(
            builder.master("local[4]")
            .config("spark.driver.memory", "4g")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def blank_to_null(col: Column) -> Column:
    return F.when(F.trim(col) != "", F.trim(col))


def latest_per_key(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep the newest pull per key: ROW_NUMBER() OVER (PARTITION BY keys ORDER BY pulled_at DESC) = 1."""
    newest_first = Window.partitionBy(*keys).orderBy(F.desc("pulled_at"), F.desc("source_file"))
    return df.withColumn("_rn", F.row_number().over(newest_first)).where("_rn = 1").drop("_rn")


def split_valid(df: DataFrame, table: str, rules: dict[str, str]) -> tuple[DataFrame, DataFrame]:
    """Returns (good rows, quarantine rows). Each rule is a reason and the SQL condition a GOOD row meets.

    A condition that comes out null counts as failed, so a missing value can't slip through.
    """
    failed = F.array_compact(F.array(*[
        F.when(~F.coalesce(F.expr(condition), F.lit(False)), F.lit(reason)) for reason, condition in rules.items()
    ]))
    checked = df.withColumn("_reasons", failed)
    good = checked.where(F.size("_reasons") == 0).drop("_reasons")
    bad = checked.where(F.size("_reasons") > 0).select(
        F.lit(table).alias("source_table"),
        "source_file",
        F.to_json(F.struct(*KEYS[table])).alias("record_key"),
        F.explode("_reasons").alias("reason"),
        F.to_json(F.struct(*df.columns)).alias("raw_record"),
        "pulled_at",
    ).dropDuplicates(KEYS["quarantine"])
    return good, bad


def conform(df: DataFrame, table: str) -> DataFrame:
    """Put columns in the table's order and types, and complain clearly if one is missing."""
    df = df.withColumn("loaded_at", F.current_timestamp())
    wanted = df.sparkSession.createDataFrame([], SILVER[table]).schema
    missing = [f.name for f in wanted if f.name not in df.columns]
    if missing:
        raise ValueError(f"{table}: missing columns {missing}")
    return df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in wanted])


class Silver:
    """The silver tables under one lake folder, such as data/ or s3://bucket."""

    def __init__(self, spark: SparkSession, lake: str):
        self.spark = spark
        self.root = f"{lake.rstrip('/')}/silver"

    def name(self, table: str) -> str:
        return f"delta.`{self.root}/{table}`"

    def create(self, table: str) -> None:
        partition = f"PARTITIONED BY ({PARTITIONS[table]})" if table in PARTITIONS else ""
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.name(table)} ({SILVER[table]}) USING delta {partition}")

    def read(self, table: str) -> DataFrame:
        self.create(table)
        return self.spark.table(self.name(table))

    def merge(self, table: str, rows: DataFrame, season: str | None = None, when_matched: str | None = None,
              replace_games: bool = False) -> None:
        """Insert new keys and update keys we have a newer pull for. Running it twice changes nothing.

        season         also match on this literal season, so Delta skips the other partitions
        when_matched   replaces the default "newer pull wins" clause ("" = never update)
        replace_games  also delete rows that a game's newer pull no longer has
        """
        self.create(table)
        source = conform(rows, table).withColumn("_deleted", F.lit(False))
        if replace_games:
            source = source.unionByName(self._stale_rows(table, source, season))
        source.createOrReplaceTempView("new_rows")

        match = " AND ".join(f"t.{k} = s.{k}" for k in KEYS[table])
        if season:
            match = f"t.season = '{season}' AND {match}"
        if when_matched is None:
            when_matched = f"WHEN MATCHED AND s.pulled_at > t.pulled_at THEN UPDATE SET {self._assign(table)}"
        columns = self._columns(table)
        result = self.spark.sql(f"""
            MERGE INTO {self.name(table)} AS t
            USING new_rows AS s
            ON {match}
            {"WHEN MATCHED AND s._deleted THEN DELETE" if replace_games else ""}
            {when_matched}
            WHEN NOT MATCHED AND NOT s._deleted THEN
              INSERT ({", ".join(columns)}) VALUES ({", ".join(f"s.{c}" for c in columns)})
        """).first()
        log.info("%s: %d inserted, %d updated, %d deleted", table, result.num_inserted_rows,
                 result.num_updated_rows, result.num_deleted_rows)

    def _columns(self, table: str) -> list[str]:
        return self.read(table).columns

    def _assign(self, table: str) -> str:
        return ", ".join(f"t.{c} = s.{c}" for c in self._columns(table))

    def _stale_rows(self, table: str, source: DataFrame, season: str | None) -> DataFrame:
        """Rows we hold for a game that has a newer pull, where the newer pull doesn't have that key."""
        held = self.read(table)
        if season:
            held = held.where(F.col("season") == season)
        newer = source.groupBy("game_id").agg(F.max("pulled_at").alias("_new_pull"))
        return (held.join(newer, "game_id").where("pulled_at < _new_pull").drop("_new_pull")
                .join(source.select(*KEYS[table]), KEYS[table], "left_anti")
                .withColumn("_deleted", F.lit(True)))

    def quarantine(self, rows: DataFrame) -> None:
        rows = rows.persist()
        for r in rows.groupBy("source_table", "reason").count().collect():
            log.warning("quarantined from %s: %d rows, %s", r.source_table, r["count"], r.reason)
        self.merge("quarantine", rows, when_matched="")
        rows.unpersist()
