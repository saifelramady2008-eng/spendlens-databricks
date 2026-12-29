# Databricks notebook source
"""SpendLens: detect injected cost spikes on synthetic cloud bills."""
from uuid import uuid4
from pyspark.sql import functions as F, Window

schema = 'spend_' + uuid4().hex[:12]
spark.sql(f'CREATE SCHEMA {schema}')
print(schema)
# 1,000 workloads over 120 days with different cost levels and weekly cycles.
keys = spark.range(120000).selectExpr(
    'id % 1000 AS workload','CAST(floor(id/1000) AS INT) AS day_id')
fixture = keys.selectExpr('*','workload % 2 AS cloud_id',
    '2000 + 300*(workload % 40) + 150*(day_id % 7) AS base_cents',
    'pmod(xxhash64(workload,day_id),301)-150 AS jitter',
    'day_id = 92 + (workload % 27) AND workload % 5 = 0 AS spike')
bills = fixture.selectExpr('cloud_id','workload','day_id','spike',
    'base_cents+jitter+IF(spike,2500,0) AS cents')
bills.write.format('delta').saveAsTable(schema + '.billing')
raw = spark.table(schema + '.billing')
assert raw.count() == raw.select('workload','day_id').distinct().count() == 120000

# Exclude the current day and keep labels out of scoring.
history = Window.partitionBy('workload').orderBy('day_id').rowsBetween(-28,-1)
scores = (raw.drop('spike')
          .withColumn('expected',F.avg('cents').over(history))
          .withColumn('sigma',F.stddev_samp('cents').over(history))
          .withColumn('samples',F.count('*').over(history))
          .where('day_id >= 90 AND samples = 28')
          .withColumn('alert',F.col('cents') > F.col('expected')+3*F.col('sigma'))
          .withColumn('fixed_alert',F.col('cents') > 14000))
scores.write.format('delta').saveAsTable(schema + '.scores')
scored = spark.table(schema + '.scores')
assert scored.count() == 30000
evaluation = scored.join(raw.select('workload','day_id','spike'),['workload','day_id'])
evaluation.createOrReplaceTempView('cost_eval')


def evaluate(rule):
    return tuple(spark.sql(f'''SELECT count_if({rule} AND spike),
        count_if({rule} AND NOT spike), count_if(NOT {rule} AND spike)
        FROM cost_eval''').first())


rolling, fixed = evaluate('alert'), evaluate('fixed_alert')
print('True positives, false positives, misses',rolling,fixed)
assert rolling[0]+rolling[2] == 200
assert rolling[0] > fixed[0] and rolling[1] < fixed[1]
summary = spark.sql('''SELECT cloud_id, day_id, sum(cents) AS spend_cents,
    count_if(alert) AS alerts,
    round(sum(IF(alert,cents-expected,0)),2) AS flagged_excess_cents
    FROM cost_eval GROUP BY cloud_id,day_id''')
summary.write.format('delta').saveAsTable(schema + '.daily')
assert summary.count() == 60
print('PASS | 120000 records | 30000 evaluation rows | 60 cloud-day summaries')
display(summary.orderBy(F.desc('flagged_excess_cents')))
