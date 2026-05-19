from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext
    #构建structtype
    schema=StructType().add("data",StringType(),nullable=True)
    df=spark.read.format("text").schema(schema=schema).load("../data/input/sql/people.txt")
    df.printSchema()
    df.show()




