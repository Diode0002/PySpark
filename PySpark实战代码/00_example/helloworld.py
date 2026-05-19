# coding:utf8
from pyspark import SparkConf, SparkContext

conf = SparkConf().setMaster("local").setAppName("helloworld")
sc = SparkContext(conf=conf)
#file_rdd=sc.textFile("hdfs://node1:8020/words.txt")
file_rdd=sc.textFile("../data/input/word.txt")
words_rdd=file_rdd.flatMap(lambda line: line.split(" "))
words_with_one_rdd=words_rdd.map(lambda word: (word, 1))
result_rdd=words_with_one_rdd.reduceByKey(lambda x, y: x + y)
print(result_rdd.collect())