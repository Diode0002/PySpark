import string

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
from pyspark.sql import functions as F
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").config("spark.sql.shuffle.partitions",2).getOrCreate()
    sc=spark.sparkContext

    rdd=sc.parallelize([1,2,3,4,5],3)
    df=rdd.map(lambda x:[x]).toDF(["num"])
    #使用rdd的mapPartitions
    single_partition_rdd=df.rdd.repartition(1)
    def process(iter):
        sum=0
        for i in iter:
            sum+=i['num']
        return [sum] #返回值为list对象，patitions方法要求
    print(single_partition_rdd.map(process).collect())