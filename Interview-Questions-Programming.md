### Q1 
<img width="800" height="300" alt="image" src="https://github.com/user-attachments/assets/25a7b11f-0131-44f5-be21-9f8f15fdc9e0" />

```python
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
<img width="500" height="150" alt="image" src="https://github.com/user-attachments/assets/b75ebb8d-30f9-4293-bec1-ad4f2aad8338" />

```python
list1 = [('Alice','Badminton,Tennis'), ('Bob','Tennis, Cricket'), ('Julie','Cricket,Carrom')]
df = spark.createDataFrame(list1, ['name','hobbies'])
df_output = df.withColumn("Hobbies", explode(split(col("Hobbies"), ",")))
df_output
```

***

### Q3
<img width="500" height="100" alt="image" src="https://github.com/user-attachments/assets/cc17a3ab-5353-474e-bd9d-493f62c6ecf6" />

```python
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
### Q4 Find the Highest Salary Employee Per Department
<img width="800" height="200" alt="image" src="https://github.com/user-attachments/assets/26464d21-fdae-4ac1-af27-ff7483eeb68e" />

``` python
# activate pyspark session
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("toDF Example").getOrCreate()
#create list n schema and create data frame
list1 =[(1,"A",1000,"IT"),(2,"B",1500,"IT"),(3,"C",2500,"IT"),(4,"D",3000,"HR"),(5,"E",2000,"HR"),(6,"F",1000,"HR")
       ,(7,"G",4000,"Sales"),(8,"H",4000,"Sales"),(9,"I",1000,"Sales"),(10,"J",2000,"Sales")]
schema1=["EmpId","EmpName","Salary","DeptName"]
df=spark.createDataFrame(list1,schema1)
#display(df)
# import window functions
from pyspark.sql.window import Window
from pyspark.sql.functions import * 
#create window for dec order
dec_window = Window.partitionBy("DeptName").orderBy(desc("Salary"))
final_df = df.withColumn("rank", dense_rank().over(dec_window))
#filter based on rank and drop rank column
final_df.filter(final_df.rank == 1).drop(final_df.rank).orderBy("EmpId").show()

# another method
df_rank=df.select('*',
                  dense_rank().over(Window.partitionBy(df.DeptName).orderBy(df.Salary.desc())).alias('rank')
                  )
display(df_rank.filter(df_rank.rank==1))
```
### Q5 
<img width="403" height="200" alt="image" src="https://github.com/user-attachments/assets/664a67c7-9b2f-45a1-9c9e-c2f96ccb4366" />
<img width="400" height="50" alt="image" src="https://github.com/user-attachments/assets/11755267-169d-4034-8c9b-eebc65d08803" />


# Q6 Remove duplicate records and keep latest records only
<img width="232" height="150" alt="image" src="https://github.com/user-attachments/assets/e590b810-bab6-4505-9c81-80a832f74fe5" />
<img width="228" height="100" alt="image" src="https://github.com/user-attachments/assets/ad670459-054a-4124-90bf-21707f60ae14" />


``` python
from pyspark.sql.functions import *
from pyspark.sql.window import Window

l1 = [
    (1,'Steve', '2026-04-03'),
    (2,'David', '2026-05-03'),
    (1,'Steve','2026-05-03'), 
    (2,'David', '2026-06-14'),
    (5,'Helen', '2026-07-17')
]
  
col1 = ['id','name','date']
df = spark.createDataFrame(l1, col1)
df.show()

dec_window = Window.partitionBy('id','name').orderBy(desc('date'))
df_final = df.withColumn("rank", dense_rank().over(dec_window))

df_final.filter(df_final.rank ==1 ).drop('rank').orderBy('id').show()
```
### Q7 - Cumulative Sum
<img width="231" height="185" alt="image" src="https://github.com/user-attachments/assets/dc5b6e3e-5c77-415b-989d-02cac262e0ff" />
<img width="231" height="185" alt="image" src="https://github.com/user-attachments/assets/5c2be84e-85a3-4274-a03e-fb4fcde7e9c9" />
<img width="231" height="185" alt="image" src="https://github.com/user-attachments/assets/521a7554-e419-4091-9843-45eb9aa53ed7" />

``` python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("toDF Example").getOrCreate()

l1 = [
    (1,'Steve', '2026-04-03'),
    (2,'David', '2026-05-03'),
    (1,'Steve','2026-05-03'), 
    (2,'David', '2026-06-14'),
    (5,'Helen', '2026-07-17')
]
  
col1 = ['id','name','date']
df = spark.createDataFrame(l1, col1)
df.show()

df_final = df.select('*', sum('amount').over(Window.partitionBy('id').orderBy(df.monthyear.asc())).alias("runningtotal")
)
df_final.orderBy('id')
```
### Q8 - Month over Month Change (MoM)
``` python
df_final = df.select('*',
                  lag('amount').over(Window.partitionBy(df.id).orderBy(df.monthyear.asc())).alias('prev_month')
                  ).withColumn('rev_diff', col('amount') - col('prev_month')).orderBy('id')
df_final.show()
```
