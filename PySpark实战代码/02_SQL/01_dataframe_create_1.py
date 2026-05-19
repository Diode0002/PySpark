from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark=SparkSession.builder.appName("test").master("local[*]").getOrCreate()
    sc=spark.sparkContext
    #基于rdd转换
    rdd=sc.textFile("../data/input/sql/people.txt").map(lambda x:x.split(",")).map(lambda x:(x[0],int(x[1])))
    #参数一：被转换的rdd，参数二：指定列名，通过list指定
    df=spark.createDataFrame(rdd,schema=['name','age'])
    df.printSchema()

    df.show(20,False) #false不截断，全部显示
    df.createOrReplaceTempView("people")
    spark.sql("select * from people where age<30").show()