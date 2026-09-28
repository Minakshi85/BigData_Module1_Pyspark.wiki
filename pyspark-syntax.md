``` python
# create schema
schema1 = 'prod_id int, prod_name string, cost int'

# read a csv file
df = spark.read.csv("path/to/file.csv", header= True, schema = schema1")
df = spark.read.format("csv").option("header", "True").schema(schema1).load("path/to/file.csv")

#group by
grouped = df.groupBy("state").agg(sum("quantity").alias("total_qty"))

# join 
df.join.(df1, "id", "inner")

#write to disc
df.write.mode("overwrite").format("csv").save("path/to/file.csv")

#check the plan but don't write to disc
df.write.mode("overwrite").format("noop").save("path/to/file.csv")


















```