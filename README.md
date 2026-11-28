# Assignment 1 — Student Academic Performance Using Spark RDDs

Marks are scaled to 100 using assessments with a numeric score and a stated maximum. Department counts include all 176 students. The average uses the 162 students with marks. [Program output](output.txt)

## Transformations and actions

`filter`, `map`, `flatMap`, and `reduceByKey` define new RDDs. Actions such as `collect`, `mean`, and `max` trigger execution. The department count accumulator was 0 before `collect` and 176 after it.

## DAG and distributed execution

The department DAG goes from `ParallelCollectionRDD` to `MapPartitionsRDD` to `ShuffledRDD`. The first stage computes partial department counts within partitions. The shuffle groups partial counts by department, and the second stage sums them.

The driver schedules one task per partition in each stage. On a cluster, executors on worker machines run those tasks in parallel. This run used two partitions and two local threads.
