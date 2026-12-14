"""Single-writer local Delta Lake lab."""
import argparse
from pathlib import Path
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window, functions as F, types as T

FIELDS = ['event_id','order_id','sequence','order_date','amount','status']
SCHEMA = T.StructType([T.StructField(n,T.StringType()) for n in FIELDS])
ROOT = Path(__file__).resolve().parent


def session():
    builder = (SparkSession.builder.master('local[2]').appName('medallion-lab')
        .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
        .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
        .config('spark.sql.shuffle.partitions','2')
        .config('spark.databricks.delta.snapshotPartitions','2')
        .config('spark.sql.session.timeZone','UTC'))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def merge(spark, df, path, key, updates=False):
    path = str(path)
    if not DeltaTable.isDeltaTable(spark,path):
        df.write.format('delta').mode('errorifexists').save(path)
        return
    builder = DeltaTable.forPath(spark,path).alias('t').merge(df.alias('s'),f't.{key} = s.{key}')
    if updates:
        builder = builder.whenMatchedUpdateAll(condition='s.seq > t.seq')
    builder.whenNotMatchedInsertAll().execute()


def process(spark, source, output):
    out = Path(output)
    raw = spark.read.option('header',True).option('mode','FAILFAST').option('enforceSchema',False).schema(SCHEMA).csv(str(source))
    raw = raw.select(*[F.trim(n).alias(n) for n in FIELDS])
    if raw.filter(F.col('event_id').isNull() | (F.col('event_id')=='')).limit(1).count():
        raise ValueError('Missing event ID: cannot establish immutable event identity')
    if raw.groupBy('event_id').count().filter('count > 1').limit(1).count():
        raise ValueError('Duplicate event ID in batch')
    bronze = out/'bronze'
    if DeltaTable.isDeltaTable(spark,str(bronze)):
        prior = spark.read.format('delta').load(str(bronze))
        changed = raw.alias('s').join(prior.alias('t'),'event_id').filter(
            ~F.struct(*[F.col('s.'+n) for n in FIELDS[1:]]).eqNullSafe(F.struct(*[F.col('t.'+n) for n in FIELDS[1:]])))
        if changed.limit(1).count():
            raise ValueError('Event ID already used with different payload')
    merge(spark,raw,bronze,'event_id')
    # Recompute from all Bronze events; retry can repair downstream tables.
    events = spark.read.format('delta').load(str(bronze))
    parsed = (events.withColumn('seq',F.expr('try_cast(sequence as bigint)'))
        .withColumn('day',F.to_date(F.try_to_timestamp('order_date',F.lit('yyyy-MM-dd'))))
        .withColumn('value',F.expr('try_cast(amount as decimal(18,2))')))
    invalid = (F.col('order_id').isNull() | (F.col('order_id')=='') |
        F.col('seq').isNull() | (F.col('seq')<1) | ~F.col('sequence').rlike('^[0-9]+$') |
        F.col('day').isNull() | ~F.col('order_date').rlike('^[0-9]{4}-[0-9]{2}-[0-9]{2}$') |
        F.col('value').isNull() | (F.col('value')<=0) | ~F.col('amount').rlike('^[0-9]{1,16}([.][0-9]{1,2})?$') |
        F.col('status').isNull() | ~F.col('status').isin('paid','cancelled'))
    checked = parsed.withColumn('invalid',invalid)
    checked.filter('invalid').drop('invalid').write.format('delta').mode('overwrite').save(str(out/'rejected'))
    valid = checked.filter('NOT invalid').drop('invalid')
    if valid.groupBy('order_id','seq').count().filter('count > 1').limit(1).count():
        raise ValueError('Ambiguous source sequence; resolve upstream before publishing')
    latest = (valid.withColumn('rn',F.row_number().over(Window.partitionBy('order_id').orderBy(F.desc('seq'))))
        .filter('rn=1').select('order_id','event_id','seq','day','value','status'))
    merge(spark,latest,out/'silver','order_id',updates=True)
    silver = spark.read.format('delta').load(str(out/'silver'))
    gold = silver.filter("status='paid'").groupBy('day').agg(F.count('*').alias('paid_orders'),F.sum('value').alias('revenue'))
    gold.write.format('delta').mode('overwrite').save(str(out/'gold'))
    return gold


if __name__ == '__main__':
    p=argparse.ArgumentParser()
    p.add_argument('source')
    p.add_argument('--output',default=str(ROOT/'output'))
    a=p.parse_args()
    spark=session()
    try:
        process(spark,a.source,a.output).orderBy('day').show()
    finally:
        spark.stop()
