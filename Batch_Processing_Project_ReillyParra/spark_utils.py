from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

# Geographical constants
KM_PER_DEG_LAT = 110.574          
KM_PER_DEG_LON_EQUATOR = 111.320  
METERS_PER_FLOOR = 3.0           


class SparkUtils:
    """Reading, cleaning, deriving, joins and aggs"""

    def __init__(self, app_name: str = "overture-buildings-batch"):
        self.spark = (
            SparkSession.builder
            .appName(app_name)
            
            .config("spark.sql.parquet.enableNestedColumnVectorizedReader", "true")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .getOrCreate()
        )
        self.spark.sparkContext.setLogLevel("WARN")

    # Reading
    def read_parquet(self, path: str) -> DataFrame:
        """Read Geoparquet from s3"""
        return self.spark.read.parquet(path)

    @staticmethod
    def print_schema(df: DataFrame) -> None:
        """Print the whole schema"""
        df.printSchema()

    # Data cleaning
    @staticmethod
    def clean_buildings(df: DataFrame) -> DataFrame:
        selected = df.select(
            "id",
            F.col("bbox.xmin").alias("xmin"),
            F.col("bbox.xmax").alias("xmax"),
            F.col("bbox.ymin").alias("ymin"),
            F.col("bbox.ymax").alias("ymax"),
            "subtype",
            "class",
            "height",
            "num_floors",
            "is_underground",
            F.col("sources").getItem(0).getField("dataset").alias("primary_source"),
        )

        valid_bbox = (
            F.col("xmin").isNotNull() & F.col("xmax").isNotNull()
            & F.col("ymin").isNotNull() & F.col("ymax").isNotNull()
            & (F.col("xmin") <= F.col("xmax")) & (F.col("ymin") <= F.col("ymax"))
            & F.col("xmin").between(-180, 180) & F.col("xmax").between(-180, 180)
            & F.col("ymin").between(-90, 90) & F.col("ymax").between(-90, 90)
        )

        cleaned = (
            selected
            .filter(F.col("id").isNotNull())
            .filter(valid_bbox)
            .withColumn(
                "height",
                F.when((F.col("height") > 0) & (F.col("height") <= 1000),
                       F.col("height").cast("double")),
            )
            .withColumn(
                "num_floors",
                F.when((F.col("num_floors") > 0) & (F.col("num_floors") <= 200),
                       F.col("num_floors").cast("int")),
            )
            .withColumn("subtype", F.coalesce(F.col("subtype"), F.lit("unknown")))
            .withColumn("class", F.coalesce(F.col("class"), F.lit("unknown")))
            .withColumn("primary_source",
                        F.coalesce(F.col("primary_source"), F.lit("unknown")))
            .withColumn("is_underground",
                        F.coalesce(F.col("is_underground"), F.lit(False)))
            .dropDuplicates(["id"])
        )
        return cleaned

    # Deriving
    @staticmethod
    def derive_columns(df: DataFrame) -> DataFrame:
        lat_rad = F.radians((F.col("ymin") + F.col("ymax")) / 2)

        derived = (
            df
            .withColumn("centroid_lon", (F.col("xmin") + F.col("xmax")) / 2)
            .withColumn("centroid_lat", (F.col("ymin") + F.col("ymax")) / 2)
            .withColumn(
                "footprint_area_m2",
                ((F.col("xmax") - F.col("xmin")) * KM_PER_DEG_LON_EQUATOR * 1000 * F.cos(lat_rad))
                * ((F.col("ymax") - F.col("ymin")) * KM_PER_DEG_LAT * 1000),
            )
            .withColumn(
                "estimated_height_m",
                F.coalesce(F.col("height"), F.col("num_floors") * F.lit(METERS_PER_FLOOR)),
            )
            .withColumn(
                "has_height_info",
                F.when(F.col("estimated_height_m").isNotNull(), 1).otherwise(0),
            )
            .withColumn(
                "height_category",
                F.when(F.col("estimated_height_m").isNull(), "unknown")
                 .when(F.col("estimated_height_m") < 10, "low")
                 .when(F.col("estimated_height_m") < 35, "mid")
                 .when(F.col("estimated_height_m") < 150, "high")
                 .otherwise("skyscraper"),
            )
            .withColumn("cell_lat", F.floor(F.col("centroid_lat")).cast("int"))
            .withColumn("cell_lon", F.floor(F.col("centroid_lon")).cast("int"))
            .withColumn("cell_id", F.concat_ws("_", F.col("cell_lat"), F.col("cell_lon")))
            .withColumn("region", SparkUtils._region_expr("centroid_lat", "centroid_lon"))
        )
        return derived

    @staticmethod
    def _region_expr(lat_col: str, lon_col: str):
        lat, lon = F.col(lat_col), F.col(lon_col)
        return (
            F.when(lat.between(35, 72) & lon.between(-25, 40), "europe")
             .when(lat.between(12, 82) & lon.between(35, 180), "asia")
             .when(lat.between(-10, 12) & lon.between(90, 180), "asia")
             .when(lat.between(-35, 37.5) & lon.between(-20, 52), "africa")
             .when(lat.between(-50, 0) & lon.between(110, 180), "oceania")
             .when(lat.between(15, 84) & lon.between(-170, -50), "north_america")
             .when(lat.between(-56, 15) & lon.between(-92, -30), "latin_america_south")
             .otherwise("other")
        )

    # Joins
    def build_source_lookup(self) -> DataFrame:
        rows = [
            ("OpenStreetMap", "community", 0.9),
            ("Microsoft ML Buildings", "machine_learning", 0.7),
            ("Google Open Buildings", "machine_learning", 0.7),
            ("Esri Community Maps", "authoritative", 0.95),
            ("Instituto Geográfico Nacional (España)", "authoritative", 0.95),
            ("USGS Lidar", "authoritative", 0.95),
            ("unknown", "unknown", 0.0),
        ]
        schema = StructType([
            StructField("source_name", StringType(), False),
            StructField("source_type", StringType(), False),
            StructField("source_trust_score", DoubleType(), False),
        ])
        return self.spark.createDataFrame(rows, schema)

    @staticmethod
    def join_sources(df: DataFrame, lookup: DataFrame) -> DataFrame:
        #Left join
        joined = (
            df.join(F.broadcast(lookup),
                    df["primary_source"] == lookup["source_name"],
                    how="left")
              .drop("source_name")
              .withColumn("source_type", F.coalesce(F.col("source_type"), F.lit("other")))
              .withColumn("source_trust_score",
                          F.coalesce(F.col("source_trust_score"), F.lit(0.5)))
        )
        return joined

    # Filtering
    @staticmethod
    def filter_relevant(df: DataFrame, min_area_m2: float = 10.0) -> DataFrame:
        return (
            df.filter(~F.col("is_underground"))
              .filter(F.col("footprint_area_m2").between(min_area_m2, 1_000_000))
              .filter(F.col("region") != "other")
        )

    #Aggs
    @staticmethod
    def aggregate_by_cell(df: DataFrame) -> DataFrame:
        agg = (
            df.groupBy("region", "cell_id", "cell_lat", "cell_lon")
              .agg(
                  F.count("*").alias("building_count"),
                  F.sum("has_height_info").alias("buildings_with_height"),
                  F.round(F.avg("estimated_height_m"), 2).alias("avg_height_m"),
                  F.round(F.max("estimated_height_m"), 2).alias("max_height_m"),
                  F.round(F.avg("num_floors"), 2).alias("avg_floors"),
                  F.round(F.sum("footprint_area_m2") / 1e6, 4).alias("built_area_km2"),
                  F.round(F.avg("footprint_area_m2"), 2).alias("avg_footprint_m2"),
                  F.sum(F.when(F.col("source_type") == "machine_learning", 1)
                         .otherwise(0)).alias("ml_buildings"),
                  F.round(F.avg("source_trust_score"), 3).alias("avg_trust_score"),
                  F.sum(F.when(F.col("height_category").isin("high", "skyscraper"), 1)
                         .otherwise(0)).alias("tall_buildings"),
              )
        )
        cell_area_km2 = (
            F.lit(KM_PER_DEG_LAT * KM_PER_DEG_LON_EQUATOR)
            * F.cos(F.radians(F.col("cell_lat") + 0.5))
        )
        return (
            agg
            .withColumn("pct_with_height",
                        F.round(100 * F.col("buildings_with_height") / F.col("building_count"), 2))
            .withColumn("pct_ml_source",
                        F.round(100 * F.col("ml_buildings") / F.col("building_count"), 2))
            .withColumn("density_per_km2",
                        F.round(F.col("building_count") / cell_area_km2, 3))
            .withColumn("built_up_ratio_pct",
                        F.round(100 * F.col("built_area_km2") / cell_area_km2, 4))
        )

    @staticmethod
    def aggregate_by_region(df: DataFrame) -> DataFrame:
        return (
            df.groupBy("region", "source_type")
              .agg(
                  F.count("*").alias("building_count"),
                  F.round(100 * F.avg("has_height_info"), 2).alias("pct_with_height"),
                  F.round(F.avg("estimated_height_m"), 2).alias("avg_height_m"),
                  F.round(F.sum("footprint_area_m2") / 1e6, 2).alias("built_area_km2"),
              )
        )

    # Ordering
    @staticmethod
    def sort_by(df: DataFrame, *cols: str, ascending: bool = False) -> DataFrame:
        order = [F.col(c).desc() if not ascending else F.col(c).asc() for c in cols]
        return df.orderBy(*order)

    # Accions for Spark ui
    @staticmethod
    def show(df: DataFrame, n: int = 20, title: str = "") -> None:
        if title:
            print(f"\n===== {title} =====")
        df.show(n, truncate=False)

    @staticmethod
    def count(df: DataFrame, title: str = "") -> int:
        c = df.count()
        print(f"[count] {title}: {c:,}")
        return c

    # Persistence
    @staticmethod
    def write_parquet(df: DataFrame, path: str, partition_col: str) -> None:
        df.write.mode("overwrite").partitionBy(partition_col).parquet(path)

    def read_back(self, path: str, n: int = 20) -> None:
        out = self.spark.read.parquet(path)
        out.printSchema()
        out.show(n, truncate=False)
        out.groupBy("region").count().orderBy("region").show()

    def stop(self) -> None:
        self.spark.stop()
