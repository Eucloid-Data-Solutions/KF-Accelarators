from pyspark.sql.functions import col


class DimMini:
    def transform(self):
        return self.a.join(self.b.alias('b'), col('a.k') == col('b.k'), 'left')
