``` python
list1 = [
    (1,"Kapil", 34),
    (1,"Kapil", 34),
    (1,"Satish", 26),
    (2,"Kapil", 26)
]

df = spark.createDataFrame(list1).toDF("id","name","age")

df.show()
```
<img width="198" height="171" alt="image" src="https://github.com/user-attachments/assets/8ff379ae-c615-4343-8e5c-93efbea9862b" />

```
df_dup = df.distinct()

df_dup.show()

```
+---+------+---+
| id|  name|age|
+---+------+---+
|  2| Kapil| 26|
|  1| Kapil| 34|
|  1|Satish| 26|
+---+------+---+

To remove duplicates distinct() function can be used. It only works when two rows are exactly same.