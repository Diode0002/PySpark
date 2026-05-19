from pyspark import SparkConf, SparkContext, rdd

if __name__ == "__main__":
    conf = SparkConf().setAppName("text").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    rdd=sc.textFile("../data/input/word.txt")
    print("默认分区数：",rdd.getNumPartitions())
    #默认分区数为2
    print("rdd内容：",rdd.collect())

