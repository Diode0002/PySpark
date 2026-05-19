from pyspark import SparkConf, SparkContext
import json
if __name__ == "__main__":
    conf = SparkConf().setAppName("text").setMaster("local[*]")
    sc = SparkContext(conf=conf)
    file_rdd=sc.textFile("../data/input/order.text")
    jsons_rdd=file_rdd.flatMap(lambda line: line.split("|"))
    dict_rdd=jsons_rdd.map(lambda json_str:json.loads(json_str))
    beijing_rdd=dict_rdd.filter(lambda d:d['areaName']=="北京")
    category_rdd=beijing_rdd.map(lambda x:x['areaName']+"_"+x['category'])
    result_rdd=category_rdd.distinct()
    print(result_rdd.collect())
