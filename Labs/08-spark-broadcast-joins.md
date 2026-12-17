# Lab 08 – Broadcast Joins and Join Strategy Optimization

| | |
| --- | --- |
| Duration | 45 minutes |
| Level | Advanced |
| Domain | Banking customer analytics |
| Prerequisite | Lab 00 infrastructure only; no other functional lab |
| Technologies | Java 17, Spark SQL / Dataset API, Maven, Docker Compose, Spark Web UI |
| Java class | `BroadcastJoinLab.java` |

## **Description**

A one-million-row transaction table must be labeled with each customer's region. The customer table has 1,000 unique keys. A shuffle join moves both sides across the cluster. A broadcast hash join sends only the small customer table to the executors. You will force both plans, prove the regional totals match, and compare the join operators in the Spark UI.

## **Learning outcomes**

- Identify fact and dimension tables and their join cardinality.
- Force a reproducible shuffle-based baseline and explicitly broadcast a small dimension.
- Interpret SortMergeJoin, BroadcastExchange and BroadcastHashJoin.
- Compare stage shuffle metrics and runtime, validating equivalent outputs.
- Explain when broadcasting is unsafe.

## **Files this lab creates**

- `src/main/java/com/training/spark/BroadcastJoinLab.java`
- Build output: `target/spark-java-training.jar` (existing Maven artifact, rebuilt).

## **Setup**

This lab uses the project and cluster from [Lab 00](00-setup-apache-spark-standalone-cluster.md). It does not use a class or a data file from any other lab. Both tables are generated inside Spark.

1. Open a terminal in the project folder:

   ```
   cd $HOME\spark-java-training
   ```

2. Start the cluster if it is stopped:

   ```
   docker compose up -d
   ```

3. Confirm `spark-master`, `spark-worker-1`, `spark-worker-2`, and `spark-client` are running:

   ```
   docker compose ps
   ```

4. Open http://localhost:8080 and confirm two alive workers and four advertised cores.
5. Stop any application still using port 4040.

If the cluster does not exist, complete Lab 00 first. Keep the Spark 4.3.0 and Java 17 versions already set in that lab.

## **1. Business scenario**

Every transaction carries a `customer_id` from 0 through 999. The customer table maps that id to a region. An inner join must return one million rows, because every fact key exists exactly once on the customer side. You will run that join as a sort-merge join and as a broadcast hash join. The regional report is the business check: both plans must print the same four rows.

## **2. Solution architecture**


```text
Baseline: Fact (1M) -- shuffle + sort --+
          Dimension (1K) -- shuffle --+--> Sort Merge Join --> Regional reports

Optimized: Dimension (1K) --> BroadcastExchange --> executor copies
           Fact (1M) ---------------------------> local hash lookup --> same reports
```

The driver builds query plans and submits actions. Executors process partitions. Spark Master allocates resources; it does not process transaction records.

## **Step 1 – Verify the Spark cluster**

From `spark-java-training`:

```
docker compose ps
```

```
docker compose exec spark-client /opt/spark/bin/spark-submit --version
```

The version line must report Spark 4.3.0. If a previous application is still listed at http://localhost:8080, wait until it finishes before you submit this lab.

## **Step 2 – Create the Java application**

From the project root:

```
New-Item -ItemType Directory -Force src/main/java/com/training/spark
```

Create `src/main/java/com/training/spark/BroadcastJoinLab.java` in your IDE, paste the complete code below and save it. Do not replace the existing `pom.xml` or Compose file.

```java
package com.training.spark;

import org.apache.spark.sql.*;
import org.apache.spark.storage.StorageLevel;
import java.util.List;
import static org.apache.spark.sql.functions.*;

public class BroadcastJoinLab {
    private static final java.io.BufferedReader INPUT =
        new java.io.BufferedReader(new java.io.InputStreamReader(System.in));

    private static Dataset<Row> report(Dataset<Row> joined) {
        return joined.groupBy("region")
                .agg(count("*").alias("transactions"),
                     sum("amount").alias("total_amount"))
                .orderBy("region");
    }

    private static List<Row> run(Dataset<Row> report, String label) {
        long start = System.nanoTime();
        List<Row> rows = report.collectAsList();
        System.out.printf("%s: %.3f s%n", label,
                (System.nanoTime() - start) / 1e9);
        rows.forEach(System.out::println);
        return rows;
    }

    private static void validate(List<Row> rows) {
        long count = 0, total = 0;
        for (Row row : rows) {
            count += row.getLong(1);
            total += row.getLong(2);
        }
        if (rows.size() != 4 || count != 1_000_000L
                || total != 500_500_000L)
            throw new IllegalStateException("Unexpected join output");
    }

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .appName("Lab08-Broadcast-Join").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        // Keep the baseline stable. Explicit broadcast hint still works.
        spark.conf().set("spark.sql.adaptive.enabled", "false");
        spark.conf().set("spark.sql.autoBroadcastJoinThreshold", "-1");

        Dataset<Row> facts = null, customers = null;
        try {
            facts = spark.range(0, 1_000_000, 1, 8)
                .selectExpr("id AS transaction_id",
                    "id % 1000 AS customer_id",
                    "id % 1000 + 1 AS amount")
                .persist(StorageLevel.MEMORY_AND_DISK());

            customers = spark.range(0, 1000)
                .selectExpr("id AS customer_id", "id % 4 AS region")
                .persist(StorageLevel.MEMORY_AND_DISK());

            System.out.println("Fact count: " + facts.count());
            System.out.println("Dimension count: " + customers.count());
            if (customers.select("customer_id").distinct().count() != 1000)
                throw new IllegalStateException("Dimension keys not unique");

            Dataset<Row> shuffle = facts.hint("merge")
                .join(customers.hint("merge"),
                      new String[]{"customer_id"}, "inner");

            Dataset<Row> broadcasted = facts.join(broadcast(customers),
                      new String[]{"customer_id"}, "inner");

            Dataset<Row> baseline = report(shuffle);
            Dataset<Row> optimized = report(broadcasted);
            System.out.println("BASELINE PLAN");
            baseline.explain(true);

            System.out.println("BROADCAST PLAN");
            optimized.explain(true);

            spark.sparkContext().setJobGroup("shuffle-warmup", "Shuffle warm-up", true);
            List<Row> a = run(baseline, "Shuffle warm-up");
            spark.sparkContext().setJobGroup("broadcast-warmup", "Broadcast warm-up", true);
            List<Row> b = run(optimized, "Broadcast warm-up");
            validate(a);
            if (!a.equals(b)) throw new IllegalStateException("Strategies differ");

            for (int i = 1; i <= 3; i++) {
                List<Row> sh, br;
                if (i % 2 == 1) {
                    spark.sparkContext().setJobGroup("shuffle-" + i, "Shuffle round " + i, true);
                    sh = run(baseline, "Shuffle round " + i);
                    spark.sparkContext().setJobGroup("broadcast-" + i, "Broadcast round " + i, true);
                    br = run(optimized, "Broadcast round " + i);
                } else {
                    spark.sparkContext().setJobGroup("broadcast-" + i, "Broadcast round " + i, true);
                    br = run(optimized, "Broadcast round " + i);
                    spark.sparkContext().setJobGroup("shuffle-" + i, "Shuffle round " + i, true);
                    sh = run(baseline, "Shuffle round " + i);
                }
                if (!a.equals(sh) || !a.equals(br))
                    throw new IllegalStateException("Results changed");
            }

            spark.sparkContext().clearJobGroup();
            System.out.println("VALIDATION PASSED: identical regional results");
            System.out.println("Inspect http://localhost:4040; press Enter to stop.");
            INPUT.readLine();
        } finally {
            if (facts != null) facts.unpersist(true);
            if (customers != null) customers.unpersist(true);
            spark.stop();
        }
    }
}
```

## **Step 3 – Build the application**

Maven runs in a container. You do not need Maven installed on Windows.

```
docker compose run --rm maven mvn package -DskipTests
```

Expected: `[INFO] BUILD SUCCESS`.

```
Get-ChildItem target\spark-java-training.jar
```

```
docker compose exec spark-client ls -lh /workspace/target/spark-java-training.jar
```

The same JAR must be visible on the host and inside `spark-client`.

## **Step 4 – Submit the application**

Run the following as a single PowerShell line. Keep the terminal open. This uses the existing standalone cluster, not local mode.

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.BroadcastJoinLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 /workspace/target/spark-java-training.jar
```

| Parameter | Purpose |
| --- | --- |
| `--class` | Entry point for this lab |
| `--master` | Existing Spark master on Docker network |
| `--executor-cores 2` | Two task slots per executor |
| `--total-executor-cores 4` | Four task slots across both workers |
| `spark.sql.shuffle.partitions=16` | Initial SQL shuffle partition count for this exercise |
| `spark.ui.port=4040` | Application monitoring UI |

Paste the command as one line. Leave the terminal open. Do not add `-T`. PowerShell does not continue a line that ends with `\`.

The program prints both plans, a warm-up, and three measured rounds, then waits at `press Enter to stop`. Complete Steps 5 through 12 before you press Enter. The cluster containers keep running after the program exits.

## **Step 5 – Inspect the fact and dimension data**

| Dataset | Row count | Key | Other columns |
| --- | ---: | --- | --- |
| Transactions (fact) | 1,000,000 | customer_id, repeated | transaction_id, amount |
| Customers (dimension) | 1,000 | customer_id, unique | region |

Each customer appears in exactly 1,000 transactions. All fact keys have a matching dimension key, so an inner join returns one million rows. A duplicate dimension key would multiply matching output rows; a missing key would drop matching facts in an inner join.

## **Step 6 – Understand the shuffle baseline**

The code disables automatic broadcasting and adaptive execution for this controlled comparison. The merge hint requests a sort-merge join on the equi-join key.

```java
facts.hint("merge").join(customers.hint("merge"),
    new String[]{"customer_id"}, "inner");
```

Look for these operators in the physical plan:

```text
SortMergeJoin [customer_id], [customer_id], Inner
  Sort
    Exchange hashpartitioning(customer_id, 16)
  Sort
    Exchange hashpartitioning(customer_id, 16)
```

The exact labels and surrounding operators vary. Both inputs are cached to ensure that repeated generation is not the main difference being measured.

## **Step 7 – Understand the broadcast hash join**

```java
facts.join(broadcast(customers),
    new String[]{"customer_id"}, "inner");
```

Spark builds a hashed representation of the small side, distributes it to executors, and probes it for rows of the large side. There is no fact-side repartition required specifically for this join. The final regional aggregation can still shuffle data.

Expected plan pattern:

```text
BroadcastHashJoin [customer_id], [customer_id], Inner, BuildRight
  InMemoryTableScan (transactions)
  BroadcastExchange (hashed relation)
    InMemoryTableScan (customers)
```

Note that broadcast hints influence planning even when automatic broadcast is disabled. This is a DataFrame join hint; it is different from a SparkContext broadcast variable used in lower-level code.

## **Step 8 – Validate expected business results**

| region | transactions | total_amount |
| ---: | ---: | ---: |
| 0 | 250000 | 124750000 |
| 1 | 250000 | 125000000 |
| 2 | 250000 | 125250000 |
| 3 | 250000 | 125500000 |
| Total | 1000000 | 500500000 |

Expected final marker: `VALIDATION PASSED: identical regional results`. Both strategies are tested against the exact same sorted aggregate output. The report consumes the joined region column, preventing a count-only shortcut from invalidating the comparison.

## **Step 9 – Inspect the Spark Web UI**

Keep the terminal open at the final prompt.

1. Open http://localhost:4040 → Jobs. Identify the warm-ups and the three benchmark rounds using their descriptions.
2. Open SQL/DataFrame. Select a shuffle query and locate SortMergeJoin and its input Exchanges.
3. Select a broadcast query and locate BroadcastHashJoin (BuildRight) and BroadcastExchange.
4. Inspect the join-related stages and record shuffle read/write; do not count the final aggregation shuffle as join shuffle.
5. In the SQL plan, inspect any broadcast size and timing metrics reported.
6. Open Executors and compare task duration, GC and available memory.

## **Step 10 – Record your benchmark**

| Round | Shuffle join (s) | Broadcast join (s) |
| --- | --- | --- |
| 1 | | |
| 2 | | |
| 3 | | |
| Mean | | |

| Evidence | Shuffle | Broadcast |
| --- | --- | --- |
| Join operator | SortMergeJoin | BroadcastHashJoin |
| Join-side shuffle read/write | Measure | Measure |
| Final aggregation shuffle | May occur | May occur |
| Small-side distribution | Hash shuffle | Broadcast |
| Output rows and sum | Same | Same |

Warm-ups and cache materialization are excluded from the three measured rounds. Query reuse and scheduler/JIT effects can still influence results. Compare physical evidence rather than claiming a fixed speedup.

## **Step 11 – Optional exercise: automatic broadcast and AQE**

Copy the class to a new optional experiment or change only these settings and rebuild:

```java
spark.conf().set("spark.sql.adaptive.enabled", "true");
spark.conf().set("spark.sql.autoBroadcastJoinThreshold", "10485760");
```

Replace the join definitions with one unhinted join:

```java
Dataset<Row> shuffle = facts.join(customers,
    new String[]{"customer_id"}, "inner");
```

Keep the explicit broadcast version for comparison. Inspect the final adaptive plan in Spark UI after materialization. Spark may choose broadcast based on statistics, but a particular strategy is not guaranteed. Restore original settings afterward.

## **Step 12 – Production best practices**

- Broadcast only a genuinely small build side; row count alone is not enough (row width, serialized data and hash structure matter).
- Consider both driver and executor memory; each participating executor needs access to the broadcast relation.
- Monitor broadcast size, timeout and garbage collection.
- Avoid blindly raising broadcast thresholds or forcing joins; check statistics, join type and memory capacity.
- A broadcast failure or memory pressure may make a shuffle strategy preferable.

## **Lab 08 – Completion checklist**

- [ ] Validated fact and dimension counts and unique join keys
- [ ] Identified sort-merge baseline
- [ ] Identified broadcast exchange and hash join
- [ ] Verified all four regional totals are unchanged
- [ ] Recorded three timing rounds and join shuffle evidence
- [ ] Explained broadcast memory tradeoffs

## **If a step fails**

Also see [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md).

| Symptom | Resolution |
| --- | --- |
| Maven command not recognized on Windows | Use the Maven container build command in Step 3. |
| JAR not found | Run the build in the project root and verify `/workspace/target/spark-java-training.jar`. |
| Main class not found | Check the filename, package, class name, and rebuild. |
| Workers unavailable / application waits | Check `docker compose ps`, Master UI and stop previous jobs. |
| UI does not open | Keep application running at its prompt; check that port 4040 is free and published by spark-client. |
| Out-of-memory or slow execution | Stop other labs, inspect Executors and Storage tabs; keep the baseline data size, or reduce it and recalculate expected totals. |


## **Cleanup**

Press Enter at the final prompt. The application releases its own resources. Do not shut down the shared cluster if moving to another lab. Verify with `docker compose ps`. No data directories need deletion.

## **Reference**

Spark 4.3.0 SQL performance tuning: https://spark.apache.org/docs/4.3.0/sql-performance-tuning.html

The regional totals match Lab 07 because `customer_id % 4` is the same as `transaction_id % 4` for this generator: 1,000 is divisible by 4. Each amount from 1 through 1,000 occurs 1,000 times, so the joined amount is 500,500,000. A broadcast plan is not guaranteed to be faster on this dataset. Compare the operators and the shuffle metrics.
