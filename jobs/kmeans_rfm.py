from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = SparkSession.builder.appName("UAS-KMeans-RFM").getOrCreate()

# Baca data bersih hasil job sebelumnya (Parquet)
bersih = spark.read.parquet(f"{HDFS}/clean/transaksi_bersih")
hari_akhir = bersih.agg(F.max("day")).first()[0]

# Hitung RFM per rumah tangga
rfm = (bersih.groupBy("household_key")
       .agg((F.lit(hari_akhir) - F.max("day")).alias("recency"),
            F.countDistinct("basket_id").alias("frequency"),
            F.sum("sales_value").alias("monetary")))
print("Jumlah rumah tangga:", rfm.count())
rfm.write.mode("overwrite").parquet(f"{HDFS}/output/rfm_per_rumah_tangga")

# Standarisasi fitur (skala recency, frequency, monetary sangat berbeda)
vec = VectorAssembler(inputCols=["recency", "frequency", "monetary"],
                      outputCol="fitur").transform(rfm)
skala = (StandardScaler(inputCol="fitur", outputCol="fitur_skala",
                        withMean=True, withStd=True)
         .fit(vec).transform(vec))

# Pilih jumlah klaster dengan silhouette score
evaluator = ClusteringEvaluator(featuresCol="fitur_skala")
for k in [2, 3, 4, 5, 6]:
    m = KMeans(k=k, seed=42, featuresCol="fitur_skala").fit(skala)
    print(f"k={k}  silhouette={evaluator.evaluate(m.transform(skala)):.4f}")

# Model akhir (ubah k setelah melihat silhouette di atas)
K = 4
model = KMeans(k=K, seed=42, featuresCol="fitur_skala").fit(skala)
hasil = model.transform(skala).withColumnRenamed("prediction", "klaster")

ringkas = (hasil.groupBy("klaster")
           .agg(F.count("*").alias("jml_rumah_tangga"),
                F.round(F.avg("recency"), 1).alias("rata_recency"),
                F.round(F.avg("frequency"), 1).alias("rata_frequency"),
                F.round(F.avg("monetary"), 2).alias("rata_monetary"),
                F.round(F.sum("monetary"), 2).alias("total_monetary"))
           .orderBy("klaster"))
ringkas.show()
ringkas.write.mode("overwrite").parquet(f"{HDFS}/output/segmen_rfm")
ringkas.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output/segmen_rfm_csv")

spark.stop()
