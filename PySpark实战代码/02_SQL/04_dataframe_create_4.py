from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
import pandas as pd
if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext
    #基于pandas的dataframe构建sparksql的dataframe对象
    pdf=pd.DataFrame(
        {
            "id":[1,2,3],
            "name":["a","b","c"],
            "age":[10,20,30],
        }
    )
    df=spark.createDataFrame(pdf)
    df.printSchema()
    df.show()



