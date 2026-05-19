from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType,IntegerType
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext
    #基于rdd转换
    rdd=sc.textFile("../data/input/sql/people.txt").map(lambda x:x.split(",")).map(lambda x:(x[0],int(x[1])))

    #构建表结构的描述对象：structType对象
    schema=StructType().add("name",StringType(),nullable=True).add("age",IntegerType(),nullable=False)
    #df转换
    df=spark.createDataFrame(rdd,schema=schema)
    df.printSchema()
    df.show()
