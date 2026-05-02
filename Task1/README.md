# Task 1: Employee Department Enrichment
## MapReduce with Distributed Cache

---

## Project Structure
- CacheDriver.java   -> Configures and submits the MapReduce job
- CacheMapper.java   -> Loads dept_lookup.txt into HashMap, enriches records
- CacheReducer.java  -> Sums total hours per department (also used as Combiner)

---

## Input Files
- employee_activity.log  -> Large input file (employeeId, hoursWorked)
- dept_lookup.txt        -> Small cache file (employeeId, departmentName)

---

## How to Build & Run

### Compile
```bash
javac -classpath $(hadoop classpath) -d . *.java
jar -cvf cache.jar *.class
```

### Upload Data to HDFS
```bash
hadoop fs -put employee_activity.log /user/cloudera/input/employee_activity.log
hadoop fs -put dept_lookup.txt /user/cloudera/input/dept_lookup.txt
```

### Run WITH Combiner
```bash
hadoop jar cache.jar CacheDriver \
  /user/cloudera/input/employee_activity.log \
  /user/cloudera/output/dept_hours_with_combiner \
  hdfs://localhost:8020/user/cloudera/input/dept_lookup.txt
```

### Run WITHOUT Combiner
Comment out the combiner line in CacheDriver.java:
```java
// job.setCombinerClass(CacheReducer.class);
```
Then recompile, re-jar, and run:
```bash
hadoop jar cache.jar CacheDriver \
  /user/cloudera/input/employee_activity.log \
  /user/cloudera/output/dept_hours_no_combiner \
  hdfs://localhost:8020/user/cloudera/input/dept_lookup.txt
```

---

## Sample Output
Admin Offices         10872845
Executive Office       1205550
IT/IS                 60419663
Production           252464811
Sales                 37460997
Software Engineering  13294243
UNKNOWN_              41758564

---

## Combiner Comparison

| Run                  | Output Result  |
|----------------------|----------------|
| With Combiner        | See output/output_with_combiner.txt |
| Without Combiner     | See output/output_without_combiner.txt |

Both runs produce **identical output** (verified with `diff`), confirming
that using CacheReducer as a Combiner is correct because summation is
both associative and commutative.

The Combiner reduces shuffle data volume by pre-aggregating hours locally
on each mapper node before sending results to the Reducer, improving
performance on large datasets.

---

## Design Decisions
- dept_lookup.txt loaded ONCE in setup() into HashMap for O(1) lookup per record
- Distributed Cache localizes dept_lookup.txt to each mapper task's working directory
- Lines with invalid/non-numeric hours are skipped with a WARNING log
- Decimal hour values are accepted and rounded to the nearest long
- Unknown employeeIds emit UNKNOWN_ instead of crashing the job
- Output directory is auto-deleted before each run for convenience
- numReduceTasks set to 1 to produce a single sorted output file (part-r-00000)
- CacheReducer reused as Combiner — no duplicate code needed

---

## Assumptions
- dept_lookup.txt is small enough to fit in each mapper's JVM memory
- employee_activity.log can be 1 GB or larger (tested successfully on 1.09 GB)
- Hours worked are expected to be integers; decimals are rounded
- Input format: employeeId,hoursWorked (comma-delimited)
- dept_lookup.txt format: employeeId,departmentName (comma-delimited)
- UNKNOWN_ entries in output indicate employeeIds missing from dept_lookup.txt