from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.storagelevel import StorageLevel

#各省销售统计
#top3的各省中有多好店铺达到日销1000+
#top3省份中各省支付类型的比例
"""
receivable：订单金额
storeProvince:店铺省份
dateTS:销售日期
payType：支付类型
storeID:店铺ID
"""

if __name__ == '__main__':
    spark=SparkSession.builder.appName("SparkSQL example").master("local[*]").config("spark.sql.shuffle.partitions",2).config("spark.sql.warehouse.dir","hdfs://node1:8020/user/hive/warehouse").config("hive.metastore.uris","thrift://node1:9083").getOrCreate()

    #读数据
    df=spark.read.format("json").load("../../data/input/mini.json").dropna(thresh=1,subset=['storeProvince']).filter("storeProvince != 'null'").filter("receivable<10000").select("storeProvince","storeID","receivable","dateTS","payType")

    #TODO1
    province_sale_df=df.groupBy("storeProvince").sum("receivable").withColumnRenamed("sum(receivable)","money").withColumn("money", F.round("money",2)).orderBy("money",ascending=False)
    province_sale_df.show(truncate=False)

    # province_sale_df.write.mode("overwrite").format("jdbc").option("url","jdbc:mysql://node1:3306/bigdata?useSSL=false&useUnicode=true&characterEncoding=utf8").option("dbtable","province_sale").option("user","root").option("password","123456").option("encoding","utf8").save()
    #
    # province_sale_df.write.mode("overwrite").saveAsTable("default.province_sale","parquet")

    #TODO2: top3的销售省份中，有夺少店铺达到日销1000+
    top3_p_df=province_sale_df.limit(3).select("storeProvince").withColumnRenamed("storeProvince","top3_province")
    top3_join=df.join(top3_p_df,on=df['storeProvince']==top3_p_df['top3_province'])
    top3_join.persist(StorageLevel.MEMORY_AND_DISK)
    provence_hot_store_count_df=top3_join.groupBy("storeProvince","storeID",
                      F.from_unixtime(df['dateTS'].substr(0,10),"yyyy-MM-dd").alias("day")).sum("receivable").withColumnRenamed("sum(receivable)","money").filter("money>1000").dropDuplicates(subset=["storeID"]).groupBy("storeProvince").count()
    provence_hot_store_count_df.show(truncate=False)

    #TODO3:各个省份平均订单价格
    top3_avg=top3_join.groupBy("storeProvince").avg("receivable").withColumnRenamed("avg(receivable)","money").withColumn("money",F.round("money",2)).orderBy("money",ascending=False)
    top3_avg.show(truncate=False)

    #TODO4:top3各个省份支付比例
    top3_join.createTempView("province_pay")
    def udf_func(percent):
        return str(round(percent * 100,2)) + "%"
    my_udf=F.udf(udf_func,StringType())
    pay_type_df=spark.sql("""
    select storeProvince,payType,(count(payType)/total) as percent from
    (select storeProvince,payType,count(1) over(partition by storeProvince) as total from province_pay) as sub
        group by storeProvince,payType,total
    """).withColumn("percent",my_udf("percent"))
    pay_type_df.show(truncate=False)

    top3_join.unpersist()
