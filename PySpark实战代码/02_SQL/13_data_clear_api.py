from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
from pyspark.sql import functions as F
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").config("spark.sql.shuffle.partitions",2).getOrCreate()
    sc=spark.sparkContext

    df=spark.read.format("csv").option("sep",";").option("header",True).load("../data/input/sql/people.csv")

    df.dropDuplicates().show()
    df.dropDuplicates(['age','job']).show()

    df.dropna().show()
    df.dropna(thresh=3).show()#有效行小于3就删除
    df.dropna(thresh=2,subset=['name','age']).show()#name age中有效行小于2就删除

    #缺失值填充
    df.fillna("loss").show()
    df.fillna("N/A",subset=['job']).show()
    df.fillna({"name":"未知","age":1,"job":"worker"}).show()