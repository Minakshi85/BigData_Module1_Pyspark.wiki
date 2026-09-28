## 1. What is Lazy evaluation ? 
### Spark doesn't evaluate transformation such as filter, select, group by immediately when they are called. Instead it builds a logical plan (DAG)  directed acyclic graph and only executes when action is triggered such as show, write, collect, count. It helps in optimizing execution plan.
### Transformations -> lazy e.g. filter, select, group by
### Actions -> eager -> e.g. show, write, collect, count -> trigger execution
``` python
df.explain() #explain the plans
```
## 2. What are narrow and wide transformations ?
### A narrow transformation is one where each output depends on only one input partitions. There is no data movement between executors i.e. transformation does not require any shuffling. 
### e.g. map, select, filter, flatmap, union, withColumn etc.
### It is faster due to local processing, no shuffling and no data movement between nodes
### A wide transformation is one where output data depends on multiple input partitions and needs to shuffled and redistributed across multiple executors.
### e.g. groupBy , distinct, join, OrderBy, repartititon

## 3. What is shuffle in spark?
### It is process of data movement between executors in the cluster so that all the records with same key are show up in same partition. It creates 200 partition during process. e.g. groupBy , distinct, join, OrderBy, repartition
#### 1 job -> each action
#### stages - > 1 (depends on number of files) + (no of wide transformation) 

## 4. What is the difference between repartition and coalesce?
```python 
df.repartitions(2) # reparations before writing to disc . It requires shuffle and it is widetranformation.
df.coaleasce(2) # reparations before writing to disc .. it is not wide transformation. It combines existing partitions
```
### repartiton() - it can increase and decrease number of partitions based on requirement however it performs full data shuffle.
### coalesce() - it can only decrease the number of partitions. It doesn't do any shuffling it just combines existing partitions together. It is faster.

## 5. Explain broadcast join.
### It is a performance optimization technique where a small data frame usually < 10 MB (in general, depends on memory of the executor) of data gets replicated on all the worker nodes of the executors and it allows a faster join without costly process of shuffling data across the network.

## Data Skew
### Adaptive Query Execution (AQE)

## Caching
