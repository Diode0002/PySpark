from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
from pyspark.sql import functions as F
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").config("spark.sql.shuffle.partitions",2).getOrCreate()
    sc=spark.sparkContext

    #读取
    schema=StructType().add("user_id",StringType(),nullable=True).add(
        "movie_id",IntegerType(),nullable=True
    ).add(
        "rank",IntegerType(),nullable=True
    ).add(
        "ts",StringType(),nullable=True
    )
    df=spark.read.format("csv").option("sep","\t").option("header",False).option("encoding","utf-8").schema(schema=schema).load("../data/input/sql/u.data")

    #TODO1:用户平均分
    df.groupBy("user_id").avg("rank").withColumnRenamed("avg(rank)","avg_rank").withColumn("avg_rank",F.round("avg_rank",2)).orderBy("avg_rank",ascending=False).show()

    #TODO2:电影平均分
    df.createTempView("movie")
    spark.sql("select movie_id,round(avg(rank),2) as avg_rank from movie group by movie_id order by avg_rank desc ").show()

    #TODO3:大于平均分电影的数量
    print("大于平均分电影的数量：",df.where(df['rank'] > df.select(F.avg(df['rank'])).first()['avg(rank)']).count())

    #TODO4:高分电影中打分最多的用户此人打分的平均分
    user_id=df.where("rank>3").groupBy("user_id").count().withColumnRenamed("count","cnt").orderBy("cnt",ascending=False).limit(1).first()['user_id']
    df.filter(df["user_id"]==user_id).select(F.round(F.avg("rank"),2)).show()

    #TODO5：每个用户的平均打分最低最高
    df.groupBy("user_id").agg(
        F.round(F.avg("rank"),2).alias("avg_rank"),
        F.min("rank").alias("min_rank"),
        F.max("rank").alias("max_rank"),
    ).show()

    #TODO6:查询平均分超过100次的电影，的平均分排名top10
    df.groupBy("movie_id").agg(
        F.count("movie_id").alias("cnt"),
        F.round(F.avg("rank"),2).alias("avg_rank"),
    ).where("cnt>100").orderBy("avg_rank",ascending=False).limit(10).show()