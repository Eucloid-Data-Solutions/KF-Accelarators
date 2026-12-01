from pyspark.sql.functions import col
from pyspark.sql.types import StringType


def get_final_select(df):
    return df.select(col("Foo").cast(StringType()), col("Bar").cast(StringType()))
