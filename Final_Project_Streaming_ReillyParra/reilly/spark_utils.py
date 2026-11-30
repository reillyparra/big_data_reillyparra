import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    FloatType,
    BooleanType,
    DateType,
    TimestampType,
    ArrayType,
)


class SparkUtils:

    simple_types = {
        "string": StringType(),
        "int": IntegerType(),
        "long": LongType(),
        "double": DoubleType(),
        "float": FloatType(),
        "boolean": BooleanType(),
        "date": DateType(),
        "timestamp": TimestampType(),
    }

    def __init__(self, app_name, master="local[*]", shuffle_partitions=8, spark_jars=None, spark_packages=None):
        builder = (
            SparkSession.builder
            .appName(app_name)
            .master(master)
            .config("spark.ui.port", "4040")
            .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        )
        if spark_jars:
            builder = builder.config("spark.jars", spark_jars)
        if spark_packages:
            builder = builder.config("spark.jars.packages", spark_packages)
        self._spark = builder.getOrCreate()
        self._spark.sparkContext.setLogLevel("ERROR")

    # Session
    @property
    def spark(self):
        """The underlying SparkSession."""
        return self._spark

    def stop(self):
        """Close the Spark session."""
        self._spark.stop()

    # Schemas
    @staticmethod
    def get_spark_type(type_name, nested_columns=None):
        """Translate a type name like 'int', 'array_int' or 'struct' into a Spark type."""
        if type_name == "struct":
            return SparkUtils.generate_schema(nested_columns)

        if type_name.startswith("array_"):
            element_type_name = type_name.replace("array_", "", 1)
            return ArrayType(SparkUtils.simple_types[element_type_name])

        return SparkUtils.simple_types[type_name]

    @staticmethod
    def generate_schema(columns_info):
        """Build a StructType from a list of (name, type[, nested_columns]) tuples."""
        schema_fields = []

        for column_info in columns_info:
            column_name = column_info[0]
            type_name = column_info[1]
            nested_columns = column_info[2] if len(column_info) > 2 else None

            column_type = SparkUtils.get_spark_type(type_name, nested_columns)
            schema_fields.append(StructField(column_name, column_type, True))

        return StructType(schema_fields)

    # Reading
    def read_csv(self, path, schema, header=True, escape='"',
                 timestamp_format="yyyy-MM-dd HH:mm:ss", **options):
        
        return (
            self._spark.read
            .option("header", header)
            .option("escape", escape)
            .option("timestampFormat", timestamp_format)
            .options(**options)
            .schema(schema)
            .csv(path)
        )
    
    # Inspection
    @staticmethod
    def null_counts(df):
        """df of one row with number of nulls"""
        return df.select(
            [F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in df.columns]
        )