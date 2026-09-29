### Q1 
<img width="1758" height="740" alt="image" src="https://github.com/user-attachments/assets/25a7b11f-0131-44f5-be21-9f8f15fdc9e0" />
``` python
# create lists with given data
l1 = [(1,'Steve'),(2,'David'),(3,'Aryan'), (4,'Shree'), (5,'Helen')]
l2 = [(1, 'pyspark',90), (1, 'sql',100), (2, 'sql',70),(2, 'pyspark',60),(3, 'pyspark',20),(3, 'sql',30),(4, 'pyspark',50),(4, 'sql',50),(5, 'pyspark',45),(5, 'sql',45)]
# start pyspark session
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("toDF Example").getOrCreate()
# create dataframe
df1 = spark.createDataFrame(l1, ["id", "name"])
df2 = spark.createDataFrame(l2, ["id", "subject","marks"])
# display dataframes
#df1.show()
#df2.show()
# join both dataframes
df2_join = df2.join(df1, df2.id == df1.id).drop(df1.id)
#df2_join.show()
# group by on id and name to get percentage
from pyspark.sql.functions import *
df2_grouped = df2_join.groupBy("id","name").agg(avg("marks").alias("percentage"))
#df2_grouped
#logic for scores
df2_final = df2_grouped.select('*',
                              when(df2_grouped.percentage >= 70, "Distinction")
                              .when((df2_grouped.percentage >= 40) & (df2_grouped.percentage <= 49), 'Third Class')
                              .when((df2_grouped.percentage >= 50) & (df2_grouped.percentage <= 59), 'Second Class')
                              .when((df2_grouped.percentage >= 60) & (df2_grouped.percentage <= 69), 'First Class')
                              .otherwise('fail').alias('grade')
# final display of dataframe                            )
display((df2_final).orderBy('id'))
```

***

### Q2
<img width="670" height="210" alt="image" src="https://github.com/user-attachments/assets/b75ebb8d-30f9-4293-bec1-ad4f2aad8338" />
``` python
list1 = [('Alice','Badminton,Tennis'), ('Bob','Tennis, Cricket'), ('Julie','Cricket,Carrom')]
df = spark.createDataFrame(list1, ['name','hobbies'])
df_output = df.withColumn("Hobbies", explode(split(col("Hobbies"), ",")))
df_output
```

***

### Q3
<img width="991" height="178" alt="image" src="https://github.com/user-attachments/assets/cc17a3ab-5353-474e-bd9d-493f62c6ecf6" />
``` python
list1 = [('Gao','','Ap'), ('','AP', None), (None,'','bglr')]
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("toDF Example").getOrCreate()
df = spark.createDataFrame(list1,['city1','city2','city3'])
from pyspark.sql.functions import *
df1 = df.withColumn('firstnotnull', coalesce(
                             when(df.city1 == "", None).otherwise(df.city1),
                             when(df.city2 == "", None).otherwise(df.city2),
                             when(df.city3 == "", None).otherwise(df.city3)))
df1.select('firstnotnull').show()
```
```python
def hello_world():
    print("Hello, World!")
```