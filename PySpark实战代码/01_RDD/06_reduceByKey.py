from pyspark import SparkConf, SparkContext

if __name__ == "__main__":
    conf = SparkConf().setAppName("text").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    rdd=sc.parallelize([('a',1), ('a',1),('b',1),('b',1),('a',1)])
    print(rdd.reduceByKey(lambda x, y: x + y).collect())