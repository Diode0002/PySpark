from pyspark import SparkConf, SparkContext

if __name__ == "__main__":
    conf = SparkConf().setAppName("text").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    rdd1=sc.parallelize([1,1,3,3])
    rdd2=sc.parallelize(['a','b','a'])
    rdd3=rdd1.union(rdd2)
    print(rdd3.collect())