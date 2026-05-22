# Databricks notebook source
# MAGIC %md
# MAGIC DATASET_EXPLORATION

# COMMAND ----------

df = spark.table("workspace.default.Online_Retails")
df.show(10)
df.show(100)

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

df.count()

# COMMAND ----------

df.distinct().count()

# COMMAND ----------

df.printSchema()
df.schema

# COMMAND ----------

display(df.dtypes)
df.describe().display()

# COMMAND ----------

df.createOrReplaceTempView("online_retails")

result = spark.sql("""
    SELECT Country, COUNT(DISTINCT InvoiceNo) AS distinct_invoice_count
    FROM online_retails
    GROUP BY Country
""")

display(result)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT substring(InvoiceDate, 1, 7) as month,
# MAGIC sum(quantity * UnitPrice) as revenue
# MAGIC from workspace.default.online_retails
# MAGIC where quantity > 0
# MAGIC group by month
# MAGIC order by month

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC