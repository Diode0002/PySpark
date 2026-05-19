from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
from pyspark.sql import functions as F
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext

    #sql风格
    rdd=sc.textFile("../data/input/words.txt").flatMap(lambda x:x.split(" ")).map(lambda x:[x])
    df=rdd.toDF(["word"])
    df.createTempView("words")
    spark.sql("select word,count(*) as cnt from words group by word order by cnt desc").show()

    #dsl
    df=spark.read.format("text").load("../data/input/words.txt")
    #withcolum
    df2=df.withColumn("value",F.explode(F.split(df['value']," ")))
    df2.groupBy("value").count().withColumnRenamed("value","word").withColumnRenamed("count","cnt").orderBy("cnt",ascending=False).show()

