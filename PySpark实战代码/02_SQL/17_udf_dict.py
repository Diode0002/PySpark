import string

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
from pyspark.sql import functions as F
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").config("spark.sql.shuffle.partitions",2).getOrCreate()
    sc=spark.sparkContext

    #传入1，返回{“num”：1,"letters":"a"}
    rdd=sc.parallelize([[1],[2],[3]])
    df=rdd.toDF(["num"])
    #注册
    def process(data):
        return {"num":data,"letter":string.ascii_letters[data]}
    udf1=spark.udf.register("udf1",process,StructType().add("num",IntegerType(),nullable=True).add("letter",StringType(),nullable=True))

    df.selectExpr("udf1(num)").show(truncate=False)
    df.select(udf1(df['num'])).show(truncate=False)
