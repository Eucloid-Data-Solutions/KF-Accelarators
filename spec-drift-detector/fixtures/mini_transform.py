from pyspark.sql.functions import col, get_json_object, lower
from pyspark.sql.types import StringType, BooleanType, TimestampType, LongType, IntegerType


def filter_events(df):
    return df.filter(lower(col('action')) == 'client.add')


def extract_params_json(df):
    default_params = {"$.ip": "IpAddress", "$.tablet": "IsTablet"}
    cols = [get_json_object(col("params"), p).alias(n) for p, n in default_params.items()]
    custom = [get_json_object(col("params"), "$.apiKey").cast(StringType()).alias("ApiSyneriseId")]
    return df.select("*", *cols, *custom)


def convert_event_datetime(df):
    return df.withColumn("EventDateTime", (col("EventDateTime") / 1000).cast(TimestampType()))


def get_final_select(df):
    return df.select(
        col("CustomerAccountSyneriseId").cast(LongType()),
        col("EventDateTime").cast(TimestampType()),
        col("WorkspaceSyneriseId").cast(IntegerType()),
        col("ApiSyneriseId").cast(StringType()),
        col("IpAddress").cast(StringType()),
        col("IsTablet").cast(BooleanType()),
    )
