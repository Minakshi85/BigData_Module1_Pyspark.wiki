``` python
# create schema
schema1 = 'prod_id int, prod_name string, cost int'

# read a csv file
df = spark.read.csv("path/to/file.csv", header= True, schema = schema1")
df = spark.read.format("csv").option("header", "True").schema(schema1).load("path/to/file.csv")

# filter data based on given condition
df.filter("state = 'NY'")
df.filter("status = 'SHIPPED'").count()

#select required columns from 
df.select("state", "city")

#import functions 
from pyspark.sql.functions import *

#group by
grouped = df.groupBy("state").agg(sum("quantity").alias("total_qty"))
df.groupBy("prod_id).count().show()

# join 
df.join.(df1, "id", "inner")

#write to disc
df.write.mode("overwrite").format("csv").save("path/to/file.csv")

#check the plan but don't write to disc
df.write.mode("overwrite").format("noop").save("path/to/file.csv")

#coalesce - to reduce number of partitions without shuffle
df.coalesce(2) # creates 2 partitions

#count distinct 
df.select("state").distinct().count()

# with column - change the existing column
df.withColum("prod_id", when(col("prod_id")<= 90, 1).otherwise(col("prod_id")))

#caching - It is lazy transformation. when an action is called cache is getting execute. It stores data in compressed form.
df.cache() - cache() will be deleted once session is ended

#unpersist -it is opposite action to caching
df.unpersist()


## Properties
#Broadcast join property
spark.sql.autoBroadcastJoinThreshold b

# AQE Adaptive Query Execution when data is skewed
spark.sql.adaptive.enable True
```