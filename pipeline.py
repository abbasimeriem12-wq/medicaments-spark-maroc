"""Pipeline Spark : Structured Streaming -> Spark SQL -> MLlib.
  python pipeline.py ingest 60    # écoute le dossier de flux pendant 60 s
  python pipeline.py analyse      # prétraitement SQL + ML + résultats
"""
import sys, os, json, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from config import *

os.makedirs(RESULTS, exist_ok=True)

def get_spark():
    return (SparkSession.builder.appName("Medicaments-Maroc").master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.ansi.enabled", "false").getOrCreate())

def save(df, name):
    df.toPandas().to_csv(f"{RESULTS}/{name}.csv", index=False)

# ---------------------------------------------------------------- 1. Streaming
def ingest(spark, timeout=60):
    schema = StructType([StructField(c, StringType()) for c in COLS])
    stream = spark.readStream.schema(schema).option("header", True).option("maxFilesPerTrigger", 1).csv(STREAM_DIR)
    log = []
    def on_batch(df, batch_id):                       # appelé à chaque micro-batch
        n = df.count()
        df.write.mode("append").parquet(BRONZE)
        log.append({"t": time.strftime("%H:%M:%S"), "lignes": n})
        json.dump(log, open(f"{RESULTS}/stream_log.json", "w"))
        print(f"micro-batch {batch_id} : {n} lignes")
    q = (stream.writeStream.foreachBatch(on_batch).option("checkpointLocation", CKPT)
         .trigger(processingTime="3 seconds").start())
    q.awaitTermination(timeout)
    q.stop()

# ---------------------------------------------------------------- 2. Spark SQL
def preprocess(spark):
    spark.read.parquet(BRONZE).createOrReplaceTempView("raw")
    num = lambda e: f"try_cast(regexp_replace(regexp_replace(trim({e}),' ',''),',','.') AS DOUBLE)"
    spark.sql(f"""
        SELECT DISTINCT trim(nom) nom, upper(trim(forme)) forme, upper(trim(substance)) substance,
               upper(trim(unite)) unite,
               CASE WHEN upper(substr(trim(type),1,1))='P' THEN 1 ELSE 0 END label,
               {num('ppv')} ppv, {num('ph')} ph, {num('br')} br, {num("replace(taux,'%','')")} taux,
               {num("regexp_extract(dosage,'([0-9]+[.,]?[0-9]*)',1)")} dosage_num
        FROM raw WHERE nom IS NOT NULL AND type IS NOT NULL""").createOrReplaceTempView("step1")
    clean = spark.sql("""
        SELECT *, ln(ppv) ln_ppv, coalesce(ph/ppv, 0) ph_ratio, coalesce(br/ppv, 0) br_ratio,
               ppv - coalesce(br,0)*coalesce(taux,0)/100 reste_a_charge,
               CASE WHEN coalesce(taux,0)>0 THEN 1 ELSE 0 END rembourse
        FROM step1 WHERE ppv IS NOT NULL AND ppv>0""").cache()
    clean.createOrReplaceTempView("clean")

    save(spark.sql("""SELECT CASE label WHEN 1 THEN 'Princeps' ELSE 'Générique' END type, count(*) nb,
        round(avg(ppv),2) ppv_moyen, round(percentile_approx(ppv,0.5),2) ppv_median,
        round(avg(reste_a_charge),2) reste_a_charge_moyen, round(avg(rembourse)*100,1) pct_rembourse
        FROM clean GROUP BY label"""), "agg_type")
    save(spark.sql("""SELECT substance, count(*) nb, round(avg(ppv),2) ppv_moyen, round(avg(label)*100,1) pct_princeps
        FROM clean GROUP BY substance ORDER BY nb DESC LIMIT 20"""), "agg_substance")
    save(spark.sql("""SELECT forme, count(*) nb, round(avg(ppv),2) ppv_moyen
        FROM clean GROUP BY forme ORDER BY nb DESC LIMIT 15"""), "agg_forme")
    # économie potentielle par substitution générique
    save(spark.sql("""SELECT substance, count(*) nb,
        round(avg(CASE WHEN label=1 THEN ppv END),2) ppv_princeps,
        round(avg(CASE WHEN label=0 THEN ppv END),2) ppv_generique,
        round((1-avg(CASE WHEN label=0 THEN ppv END)/avg(CASE WHEN label=1 THEN ppv END))*100,1) economie_pct
        FROM clean GROUP BY substance HAVING sum(label)>0 AND sum(1-label)>0
        ORDER BY economie_pct DESC LIMIT 50"""), "economie_generique")
    # prix atypiques : z-score du log-prix au sein (substance, forme)
    save(spark.sql("""SELECT nom, substance, forme, label, ppv, round(z,2) z_score FROM (
          SELECT *, (ln_ppv-avg(ln_ppv) OVER w)/stddev(ln_ppv) OVER w z, count(*) OVER w n_grp
          FROM clean WINDOW w AS (PARTITION BY substance, forme)) t
        WHERE n_grp>=5 AND abs(z)>2.5 ORDER BY abs(z) DESC LIMIT 200"""), "anomalies")
    return clean

# ---------------------------------------------------------------- 3. MLlib
def train(clean):
    d = clean.na.fill({"taux": 0.0, "dosage_num": 0.0, "forme": "NA", "unite": "NA"})
    train_df, test_df = d.randomSplit([0.8, 0.2], seed=42)
    pos = train_df.filter("label=1").count() / max(train_df.count(), 1)
    w = lambda df: df.withColumn("w", F.when(F.col("label") == 1, 1 - pos).otherwise(pos))
    train_df, test_df = w(train_df), w(test_df)

    stages = [StringIndexer(inputCol=c, outputCol=c + "_i", handleInvalid="keep") for c in ["forme", "unite"]]
    stages += [OneHotEncoder(inputCols=["forme_i", "unite_i"], outputCols=["forme_v", "unite_v"], handleInvalid="keep"),
               VectorAssembler(inputCols=["ln_ppv", "ph_ratio", "br_ratio", "taux", "dosage_num", "forme_v", "unite_v"],
                               outputCol="features"),
               RandomForestClassifier(labelCol="label", weightCol="w", numTrees=100, maxDepth=8, seed=42)]
    model = Pipeline(stages=stages).fit(train_df)
    pred = model.transform(test_df)

    mc = lambda m: MulticlassClassificationEvaluator(labelCol="label", metricName=m).evaluate(pred)
    metrics = {"AUC_ROC": BinaryClassificationEvaluator(labelCol="label").evaluate(pred),
               "accuracy": mc("accuracy"), "f1": mc("f1"),
               "precision": mc("weightedPrecision"), "recall": mc("weightedRecall"),
               "n_train": train_df.count(), "n_test": test_df.count()}
    json.dump(metrics, open(f"{RESULTS}/metrics.json", "w"), indent=2)
    save(pred.groupBy("label", "prediction").count().orderBy("label", "prediction"), "confusion")

    # clustering : gammes de prix
    v = VectorAssembler(inputCols=["ln_ppv", "ph_ratio"], outputCol="raw_f").transform(d)
    sc = StandardScaler(inputCol="raw_f", outputCol="f", withMean=True).fit(v).transform(v)
    km = KMeans(k=4, seed=42, featuresCol="f").fit(sc)
    seg = km.transform(sc).groupBy("prediction").agg(F.count("*").alias("nb"), F.round(F.avg("ppv"), 2).alias("ppv_moyen"),
                                                     F.round(F.avg("label") * 100, 1).alias("pct_princeps")).orderBy("ppv_moyen")
    save(seg, "segments_prix")
    return metrics

if __name__ == "__main__":
    spark = get_spark(); spark.sparkContext.setLogLevel("WARN")
    cmd = sys.argv[1] if len(sys.argv) > 1 else "analyse"
    if cmd == "ingest":
        ingest(spark, int(sys.argv[2]) if len(sys.argv) > 2 else 60)
    else:
        print(train(preprocess(spark)))
