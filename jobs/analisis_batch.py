from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = SparkSession.builder.appName("UAS-Dunnhumby").getOrCreate()

def baca(nama):
    d = (spark.read.option("header", True).option("inferSchema", True)
         .csv(f"{HDFS}/raw/{nama}"))
    return d.toDF(*[c.lower() for c in d.columns])

trx = baca("transaction_data.csv")
prod = baca("product.csv")
trx.printSchema()
prod.printSchema()
print("Jumlah baris awal:", trx.count())

# 1. Pembersihan data
bersih = (trx.dropDuplicates()
          .dropna(subset=["household_key", "basket_id", "product_id", "sales_value"])
          .filter((F.col("quantity") > 0) & (F.col("sales_value") > 0))
          .withColumn("jam", (F.col("trans_time") / 100).cast("int")))
print("Jumlah baris setelah bersih:", bersih.count())
bersih.write.mode("overwrite").parquet(f"{HDFS}/clean/transaksi_bersih")

# 2. Analisis 1 (Spark SQL): penjualan per departemen
bersih.join(prod, "product_id", "left").createOrReplaceTempView("data")
dept = spark.sql("""
    SELECT department,
           ROUND(SUM(sales_value), 2) AS total_penjualan,
           COUNT(*) AS jml_transaksi
    FROM data
    GROUP BY department
    ORDER BY total_penjualan DESC
    LIMIT 10
""")
dept.show(truncate=False)
dept.write.mode("overwrite").parquet(f"{HDFS}/output/penjualan_departemen")
dept.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/penjualan_departemen_csv")

# 3. Analisis 2 (DataFrame API): pola jam belanja
jam = (bersih.groupBy("jam")
       .agg(F.countDistinct("basket_id").alias("jml_keranjang"),
            F.round(F.sum("sales_value"), 2).alias("total"))
       .orderBy("jam"))
jam.show(30)
jam.write.mode("overwrite").parquet(f"{HDFS}/output/pola_jam")
jam.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/pola_jam_csv")

# 4. Analisis 3: pengaruh kupon terhadap nilai keranjang
keranjang = (bersih.groupBy("basket_id")
             .agg(F.sum("sales_value").alias("nilai_keranjang"),
                  F.sum("coupon_disc").alias("total_kupon"))
             .withColumn("pakai_kupon", F.col("total_kupon") < 0)
             .groupBy("pakai_kupon")
             .agg(F.round(F.avg("nilai_keranjang"), 2).alias("rata_rata_keranjang"),
                  F.count("*").alias("jml_keranjang")))
keranjang.show()
keranjang.write.mode("overwrite").parquet(f"{HDFS}/output/kupon_vs_keranjang")
keranjang.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/kupon_vs_keranjang_csv")

spark.stop()
