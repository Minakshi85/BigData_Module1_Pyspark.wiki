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