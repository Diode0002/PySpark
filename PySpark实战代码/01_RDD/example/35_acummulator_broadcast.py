from pyspark import SparkConf, SparkContext
import re
if __name__ == "__main__":
    conf=SparkConf().setAppName("test").setMaster("local[*]")
    sc=SparkContext(conf=conf)
    file_rdd=sc.textFile("../../data/input/accumulator_broadcast_data.txt")
    #特殊字符
    abnormal_char=[",",".","!","#","$","%"]
    broadcast=sc.broadcast(abnormal_char)
    acmlt=sc.accumulator(0)
    #去除空行
    line_rdd=file_rdd.filter(lambda line:line.strip())
    #去除空格
    data_rdd=line_rdd.map(lambda line:line.strip())
    #切分
    words_rdd=data_rdd.flatMap(lambda line:re.split("\s+",line))
    #保留正常单词，并计数非正常单词
    def filter_func(data):
        global acmlt
        abnormal_char=broadcast.value
        if data in abnormal_char:
            acmlt+=1
            return False
        else:
            return True

    normal_words_rdd=words_rdd.filter(filter_func)
    result_rdd=normal_words_rdd.map(lambda x:(x,1)).reduceByKey(lambda x,y:x+y)

    print("正常单词计数：",result_rdd.collect())
    print("特殊字符数量：",acmlt)