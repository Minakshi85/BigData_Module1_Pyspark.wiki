## What is Lazy evaluation ? 
### Spark doesn't evaluate transformation such as filter, select, group by immediately when they are called. Instead it builds a logical plan (DAG)  directed acyclic graph and only executes when action is triggered such as show, write, collect, count. It helps in optimizing execution plan.
Transformations -> lazy e.g. filter, select, group by
Actions -> eager -> e.g. show, write, collect, count -> trigger execution