

from pyspark import SparkConf, SparkContext
from pyspark.storagelevel import StorageLevel
from defs import context_jieba
from defs import filter_words
from defs import append_words
from defs import extract_user_and_words
from operator import add
if __name__ == "__main__":
    conf = SparkConf().setMaster("local[*]").setAppName("test").set("spark.pyspark.python","/root/miniconda3/envs/pyspark/bin/python")
    sc = SparkContext(conf=conf)

    # 读数据
    file_rdd=sc.textFile("../../data/input/SogouQ.txt")
    #切分
    split_rdd = file_rdd.map(lambda x: x.split("\t"))
    #split_rdd多次使用
    split_rdd.persist(StorageLevel.DISK_ONLY)

    #TODO:用户需求的关键词
    #热点词
    #print(split_rdd.takeSample(True, 3))
    context_rdd=split_rdd.map(lambda x: x[2])
    words_rdd=context_rdd.flatMap(context_jieba)

    #print(words_rdd.collect())
    #异常内容处理
    filter_rdd=words_rdd.filter(filter_words)
    final_word_rdd=filter_rdd.map(append_words)
    result1=final_word_rdd.reduceByKey(lambda x, y: x + y).sortBy(lambda x:x[1],ascending=False,numPartitions=1).take(5)
    print("需求1结果：",result1)

    #TODO: 需求2：用户和关键词组合分析
    user_content_rdd=split_rdd.map(lambda x: (x[1],x[2]))
    #用户搜索内容分词
    user_word_with_one_rdd=user_content_rdd.flatMap(extract_user_and_words)
    result2=user_word_with_one_rdd.reduceByKey(lambda a,b:a+b).sortBy(lambda x:x[1],ascending=False,numPartitions=1).take(5)
    print("需求2结果：",result2)

    #TODO: 需求3：热门搜索时间分析
    time_rdd=split_rdd.map(lambda x: x[0])
    hour_rdd=time_rdd.map(lambda x:(x.split(":")[0],1))
    result3=hour_rdd.reduceByKey(add).sortBy(lambda x:x[1],ascending=False,numPartitions=1).collect()

    print("需求3：",result3)




