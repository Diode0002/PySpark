from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType

if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext
    #基于rdd转换
    rdd=sc.textFile("../data/input/sql/people.txt").map(lambda x:x.split(",")).map(lambda x:(x[0],int(x[1])))

    df1=rdd.toDF(["name","age"])
    df1.printSchema()
    df1.show()

    #structtype
    schema=StructType().add("name",StringType(),nullable=True).add("age",IntegerType(),nullable=False)
    df2=rdd.toDF(schema=schema)
    df2.printSchema()
    df2.show()