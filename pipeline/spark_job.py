import time, urllib.request
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("eclog").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = "ip string, uid string, ts string, method string, uri string, ver string, code int, bytes long, ref string, ua string"

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "web-logs")
       .option("startingOffsets", "latest")
       .option("maxOffsetsPerTrigger", 20000)
       .load())

df = (raw.select(F.from_csv(F.col("value").cast("string"), schema).alias("r")).select("r.*")
      .where(F.col("code").isNotNull())
      .withColumn("is_bot", F.lower(F.col("ua")).rlike("bot|crawler|spider|slurp"))
      .withColumn("country", F.regexp_extract("ip", "([A-Z]{2})$", 1))
      .withColumn("klass", F.concat((F.col("code") / 100).cast("int").cast("string"), F.lit("xx"))))

def esc(s):
    return s.replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")

def write(batch, batch_id):
    if batch.rdd.isEmpty():
        return
    ts = int(time.time())
    t = batch.agg(F.count("*").alias("n"),
                  F.sum("bytes").alias("b"),
                  F.sum(F.col("is_bot").cast("int")).alias("bots")).collect()[0]
    lines = ["traffic requests=%di,bytes=%di,bots=%di %d" % (t["n"], int(t["b"] or 0), int(t["bots"] or 0), ts)]
    for r in batch.groupBy("klass").count().collect():
        lines.append("status,class=%s count=%di %d" % (r["klass"], r["count"], ts))
    for r in batch.groupBy("country").count().collect():
        if r["country"]:
            lines.append("country,code=%s count=%di %d" % (r["country"], r["count"], ts))
    top = (batch.where(F.col("uri").startswith("/p-")).groupBy("uri").count()
           .orderBy(F.desc("count")).limit(5).collect())
    for r in top:
        lines.append("top_pages,uri=%s count=%di %d" % (esc(r["uri"]), r["count"], ts))
    req = urllib.request.Request("http://influxdb:8086/write?db=eclog&precision=s",
                                 data="\n".join(lines).encode(), method="POST")
    urllib.request.urlopen(req)
    print("batch", batch_id, "->", t["n"], "requests written")

(df.writeStream.foreachBatch(write)
   .option("checkpointLocation", "/tmp/ckpt")
   .trigger(processingTime="10 seconds")
   .start().awaitTermination())
