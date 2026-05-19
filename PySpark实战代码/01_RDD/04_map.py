from pyspark import SparkConf, SparkContext

if __name__ == "__main__":
    conf = SparkConf().setAppName("text").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    rdd=sc.parallelize([1,2,3,4,5,6],3)
    #1
    def add(data):
        return data*10
    print(rdd.map(add).collect())
    #2
    print(rdd.map(lambda data: data * 10).collect())