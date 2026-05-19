from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext
    df=spark.read.format("csv").schema("id INT,subject STRING,score INT").load("../data/input/sql/stu_score.txt")

    id_column=df['id']
    subject_column=df['subject']

    #dsl
    df.select(["id","subject"]).show()
    df.select("id","subject").show()
    df.select(id_column,subject_column).show()

    #fliter api
    df.filter("score<99").show()
    df.filter(df['score']<99).show()
    #whereapi
    df.where("score<99").show()
    df.where(df['score']<99).show()

    #groupby api
    df.groupBy("subject").count().show()
    df.groupBy(df['subject']).count().show()





