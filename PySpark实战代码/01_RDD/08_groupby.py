from pyspark import SparkConf, SparkContext

if __name__ == "__main__":
    conf = SparkConf().setAppName("text").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    rdd=sc.parallelize([('a',1), ('a',1),('b',1),('b',1),('a',1)])
    result=rdd.groupBy(lambda t:t[0])
    print(result.map(lambda x: (x[0],list(x[1]))).collect())