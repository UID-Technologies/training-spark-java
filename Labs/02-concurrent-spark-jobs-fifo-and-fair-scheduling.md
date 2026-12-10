# Lab 02 – Concurrent Spark Jobs, FIFO and FAIR Scheduling

| | |
| --- | --- |
| Duration | 40 minutes |
| Level | Advanced |
| Domain | Concurrent financial reporting |
| Prerequisite | Lab 00 cluster running, and Lab 01 concepts of ExecutorService |
| Technologies | Spark Java API, ExecutorService, FAIR scheduler, Spark Web UI |

## **Description**

The reporting platform builds three independent reports from the same transactions: regional revenue, top customers, and high-value payments. Today they run one after another. You will submit them together from three driver threads and compare Spark's FIFO scheduler with the FAIR scheduler.

Java threads only submit the Spark actions. They do not become Spark executors. The cluster still has four task slots, and the Spark scheduler decides which tasks occupy those slots.

## **Learning outcomes**

- Build three bounded Spark reports with the Java `Dataset` API.
- Submit those actions sequentially and concurrently from the driver.
- Confirm FIFO, then rerun the same JAR with `spark.scheduler.mode=FAIR`.
- Read overlapping jobs on the application UI.
- Explain that FAIR sharing can improve responsiveness without reducing the total of all three reports.

## **Files this lab creates**

- `conf/fairscheduler.xml`
- `src/main/java/com/training/spark/ConcurrentSparkJobsLab.java`

## **Setup**

This lab uses the project and the cluster from [Lab 00](00-setup-apache-spark-standalone-cluster.md).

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
5. Wait until any earlier Spark application has finished so port 4040 is free.

Build and submit from `spark-java-training`. The FAIR file must be on the driver at `/workspace/conf/fairscheduler.xml`, which is `conf/fairscheduler.xml` in the project folder.

## **1. Business scenario**

A financial organization processes millions of transactions daily.

The reporting platform generates three independent reports:

**Revenue Report**

Total successful transactions by region

**Customer Report**

Top customers by transaction value

**Risk Report**

High-value transaction summaries

Currently, all three reports are executed sequentially. The organization wants to submit these workloads concurrently and investigate how Spark shares execution resources.

## **2. Learning objectives**

- Use the native Java `Dataset<Row>` API.
- Generate and cache a common distributed dataset.
- Submit independent Spark jobs using ExecutorService.
- Understand FIFO and FAIR scheduling.
- Configure named scheduler pools.
- Monitor concurrent jobs and stages.
- Compare results and performance.

## **3. Solution architecture**

Java threads submit Spark jobs. Spark independently distributes the resulting tasks to its executor JVMs.

**Important distinction:** Java ExecutorService does not replace the Spark scheduler or executor JVMs. It enables the application driver to submit multiple Spark actions concurrently.

## **Step 1 – Verify the cluster is running**

Open a VS Code terminal.

Execute:

```
docker compose ps
```

Verify all four Spark containers are running.

Open:

[http://localhost:8080](http://localhost:8080)

Confirm two alive workers and four advertised execution cores.

Make sure the Lab 00 verification application has completed before proceeding.

## **Step 2 – Create the FAIR scheduler configuration**

Inside the `conf` folder, create:

```
fairscheduler.xml
```

Paste:

```
<?xml version="1.0"?>

<allocations>

    <pool name="revenue">
        <schedulingMode>FAIR</schedulingMode>
        <weight>1</weight>
        <minShare>0</minShare>
    </pool>

    <pool name="customer">
        <schedulingMode>FAIR</schedulingMode>
        <weight>1</weight>
        <minShare>0</minShare>
    </pool>

    <pool name="risk">
        <schedulingMode>FAIR</schedulingMode>
        <weight>1</weight>
        <minShare>0</minShare>
    </pool>

</allocations>
```

Save the file.

### **Understand the scheduler properties**

| Property       | Explanation                                                      |
| -------------- | ---------------------------------------------------------------- |
| pool name      | Identifies a workload                                            |
| schedulingMode | Controls scheduling within that pool                             |
| weight         | Relative resource-sharing priority                               |
| minShare       | Target minimum task slots when tasks and resources are available |

Initially, all three pools receive equal weights.

Spark FAIR scheduling applies to jobs inside one Spark application. It does not schedule separate applications fairly on the standalone master. Each lab run is one application.

Pool behaviour for Spark 4.3.0 is documented at https://spark.apache.org/docs/4.3.0/job-scheduling.html. Set the pool with `spark.scheduler.pool` on the driver thread that submits the action, and clear it afterwards. The Java program does both.

## **Step 3 – Create the Java Spark application**

Navigate to:

```
src/main/java/com/training/spark/
```

Create:

```
ConcurrentSparkJobsLab.java
```

The application is provided in sections below. Paste each section into the same file in the indicated order.

### **Step 3.1 – Imports and data structures**

```
package com.training.spark;

import org.apache.spark.SparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;

import java.io.BufferedReader;
import java.io.InputStreamReader;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import java.util.function.Supplier;

import static org.apache.spark.sql.functions.*;

public class ConcurrentSparkJobsLab {

    private static final BufferedReader INPUT =
            new BufferedReader(
                new InputStreamReader(System.in)
            );

    record Report(
            String name,
            String pool,
            Supplier<List<Row>> operation) {}

    record ReportResult(
            String name,
            List<Row> rows,
            double duration) {}

    record RunResult(
            Map<String, List<Row>> reports,
            double duration) {}

    private static void pause(String message)
            throws Exception {

        System.out.println("\n" + message);

        INPUT.readLine();
    }
```

**Explanation:** Records represent report definitions, individual report results and the combined execution result.

### **Step 3.2 – Generate synthetic transaction data**

Append:

```
    private static Dataset<Row> createTransactions(
            SparkSession spark,
            long numberOfRows) {

        return spark.range(
                    0,
                    numberOfRows,
                    1,
                    24
                )
                .selectExpr(
                    "id AS transaction_id",

                    "id % 10000 AS customer_id",

                    "CASE id % 5 "
                    + "WHEN 0 THEN 'North' "
                    + "WHEN 1 THEN 'South' "
                    + "WHEN 2 THEN 'East' "
                    + "WHEN 3 THEN 'West' "
                    + "ELSE 'Central' END AS region",

                    "((id * 37) % 50000) + 100 AS amount",

                    "CASE WHEN id % 11 = 0 "
                    + "THEN 'FAILED' "
                    + "ELSE 'SUCCESS' END AS status"
                );
    }
```

This dataset is generated entirely within Spark. No external files or database connections are required.

### **Transaction data structure**

| Column         | Type   | Example |
| -------------- | ------ | ------- |
| transaction_id | Long   | 1001    |
| customer_id    | Long   | 100     |
| region         | String | North   |
| amount         | Long   | 35000   |
| status         | String | SUCCESS |

### **Step 3.3 – Create three independent reports**

Append:

```
    private static List<Report> createReports(
            Dataset<Row> transactions) {

        Report revenue = new Report(
            "Regional Revenue",
            "revenue",
            () -> transactions
                .filter(col("status").equalTo("SUCCESS"))
                .groupBy("region")
                .agg(
                    sum("amount").alias("total_revenue"),
                    count("*").alias("transaction_count")
                )
                .orderBy("region")
                .collectAsList()
        );

        Report customer = new Report(
            "Customer Spending",
            "customer",
            () -> transactions
                .filter(col("status").equalTo("SUCCESS"))
                .groupBy("customer_id")
                .agg(
                    sum("amount").alias("total_spending")
                )
                .orderBy(
                    desc("total_spending"),
                    asc("customer_id")
                )
                .limit(10)
                .collectAsList()
        );

        Report risk = new Report(
            "High Value Transactions",
            "risk",
            () -> transactions
                .filter(
                    col("amount").gt(40000)
                    .and(
                        col("status").equalTo("SUCCESS")
                    )
                )
                .groupBy("region")
                .agg(
                    count("*").alias("high_value_count"),
                    sum("amount").alias("total_value")
                )
                .orderBy("region")
                .collectAsList()
        );

        return List.of(revenue, customer, risk);
    }
```

The three report actions use `collectAsList()` only after aggregation or a limit. This is acceptable because the returned result sets are small and bounded.

### **Step 3.4 – Create the report execution function**

Append:

```
    private static ReportResult executeReport(
            SparkContext context,
            Report report,
            String phase) {

        String groupId =
                phase + "-" + report.pool();

        context.setJobGroup(
                groupId,
                phase + ": " + report.name(),
                true
        );

        context.setLocalProperty(
                "spark.scheduler.pool",
                report.pool()
        );

        long start = System.nanoTime();

        try {

            System.out.printf(
                "STARTED: %s | Thread: %s%n",
                report.name(),
                Thread.currentThread().getName()
            );

            List<Row> rows =
                    report.operation().get();

            double seconds =
                    (System.nanoTime() - start)
                    / 1_000_000_000.0;

            System.out.printf(
                "COMPLETED: %s | %.3f seconds%n",
                report.name(),
                seconds
            );

            return new ReportResult(
                    report.name(),
                    rows,
                    seconds
            );

        } finally {

            context.clearJobGroup();

            context.setLocalProperty(
                "spark.scheduler.pool",
                null
            );
        }
    }
```

### **Understand job groups and scheduler pools**

`setJobGroup()` assigns a meaningful group and description to the Spark jobs.

`setLocalProperty("spark.scheduler.pool", ...)` assigns jobs submitted by the current driver thread to the selected pool.

Spark local properties are thread-specific. Set them inside the thread submitting the action, and clear them after completion to avoid accidental reuse.

### **Step 3.5 – Implement sequential report execution**

Append:

```
    private static RunResult runSequential(
            SparkContext context,
            List<Report> reports) {

        System.out.println(
                "\nSEQUENTIAL SPARK EXECUTION"
        );

        Map<String, List<Row>> results =
                new LinkedHashMap<>();

        long start = System.nanoTime();

        for (Report report : reports) {

            ReportResult result =
                    executeReport(
                        context,
                        report,
                        "sequential"
                    );

            results.put(
                    result.name(),
                    result.rows()
            );
        }

        double duration =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        return new RunResult(results, duration);
    }
```

Each report finishes before the next report begins.

### **Step 3.6 – Implement concurrent report execution**

Append:

```
    private static RunResult runConcurrent(
            SparkContext context,
            List<Report> reports)
            throws Exception {

        System.out.println(
                "\nCONCURRENT SPARK EXECUTION"
        );

        ExecutorService executor =
                Executors.newFixedThreadPool(
                    reports.size()
                );

        CountDownLatch ready =
                new CountDownLatch(reports.size());

        CountDownLatch startGate =
                new CountDownLatch(1);

        Map<String, List<Row>> results =
                new LinkedHashMap<>();

        try {

            List<Future<ReportResult>> futures =
                    new ArrayList<>();

            for (Report report : reports) {

                Callable<ReportResult> task = () -> {

                    ready.countDown();

                    startGate.await();

                    return executeReport(
                        context,
                        report,
                        "concurrent"
                    );
                };

                futures.add(executor.submit(task));
            }

            // Wait until all report threads are ready
            ready.await();

            long start = System.nanoTime();

            // Release all report threads together
            startGate.countDown();

            for (Future<ReportResult> future : futures) {

                ReportResult result = future.get();

                results.put(
                    result.name(),
                    result.rows()
                );
            }

            double duration =
                    (System.nanoTime() - start)
                    / 1_000_000_000.0;

            return new RunResult(
                    results,
                    duration
            );

        } finally {

            startGate.countDown();

            executor.shutdownNow();
        }
    }
```

**Explanation:** Three Java worker threads are created. The `CountDownLatch` allows the threads to begin submitting their reports at approximately the same time.

The number of Java submission threads does not determine the number of Spark execution cores. The Spark cluster still has four advertised task execution cores.

### **Step 3.7 – Create the main method**

Append the final section:

```
    public static void main(String[] args)
            throws Exception {

        long numberOfRows = args.length > 0
                ? Long.parseLong(args[0])
                : 1_000_000;

        SparkSession spark = SparkSession.builder()
                .appName("Concurrent-Financial-Reports")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        SparkContext context =
                spark.sparkContext();

        Dataset<Row> transactions = null;

        try {

            System.out.println(
                "Spark Version: " + spark.version()
            );

            System.out.println(
                "Spark Master: " + context.master()
            );

            System.out.println(
                "Scheduler Mode: "
                + context.getConf().get(
                    "spark.scheduler.mode",
                    "FIFO"
                )
            );

            transactions = createTransactions(
                    spark,
                    numberOfRows
            );

            transactions.show(10, false);

            transactions.printSchema();

            transactions.persist(
                    StorageLevel.MEMORY_AND_DISK()
            );

            long count = transactions.count();

            System.out.println(
                    "Total Transactions: " + count
            );

            List<Report> reports =
                    createReports(transactions);

            // Warm up each report before measurement
            System.out.println("\nWarming up reports...");

            for (Report report : reports) {

                executeReport(
                    context,
                    report,
                    "warmup"
                );
            }

            pause(
                "Open Spark UI at http://localhost:4040. "
                + "Press Enter to start sequential reports."
            );

            RunResult sequential =
                    runSequential(
                        context,
                        reports
                    );

            pause(
                "Inspect sequential jobs in Spark UI. "
                + "Press Enter for concurrent reports."
            );

            RunResult concurrent =
                    runConcurrent(
                        context,
                        reports
                    );

            if (!sequential.reports().equals(
                    concurrent.reports())) {

                throw new IllegalStateException(
                    "Report results do not match"
                );
            }

            System.out.println(
                    "\nFINAL PERFORMANCE SUMMARY"
            );

            System.out.printf(
                "Sequential Time: %.3f seconds%n",
                sequential.duration()
            );

            System.out.printf(
                "Concurrent Time: %.3f seconds%n",
                concurrent.duration()
            );

            System.out.printf(
                "Speedup: %.2fx%n",
                sequential.duration()
                / concurrent.duration()
            );

            System.out.println(
                    "Output Validation: PASSED"
            );

            concurrent.reports().forEach(
                (name, rows) -> {

                    System.out.println(
                            "\nREPORT: " + name
                    );

                    rows.forEach(System.out::println);
                }
            );

            pause(
                "Inspect Spark UI and record results. "
                + "Press Enter to stop the application."
            );

        } finally {

            if (transactions != null) {
                transactions.unpersist(true);
            }

            spark.stop();
        }
    }
}
```

Save the complete Java file.

## **Step 4 – Build the application**

Execute:

```
docker compose run --rm maven mvn package -DskipTests
```

Expected output:

```
BUILD SUCCESS
```

Verify:

```
Get-ChildItem target
```

## **Step 5 – Run the application using FIFO scheduling**

Execute the following command:

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.ConcurrentSparkJobsLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 --conf spark.scheduler.mode=FIFO /workspace/target/spark-java-training.jar 1000000
```

Run this in the VS Code terminal and leave that terminal open. The program waits for Enter. Do not add `-T` to `docker compose exec`. `-T` closes standard input, so the pause cannot see the key you press.

Paste the command as a single line. PowerShell does not continue a command when the line ends with `\`.


Wait for initialization, caching, and report warm-up to complete.

The terminal should display:

```
Scheduler Mode: FIFO

Total Transactions: 1000000

Open Spark UI at http://localhost:4040.
Press Enter to start sequential reports.
```

Do not press Enter yet.

## **Step 6 – Verify FIFO configuration**

Open:

[http://localhost:4040](http://localhost:4040)

1. Select **Environment**.
2. Locate the **Spark Properties** table.
3. Search for `spark.scheduler.mode`.
4. Confirm the value is `FIFO`.
5. Locate `spark.executor.cores`.
6. Confirm the value is `2`.
7. Select **Storage**.
8. Verify that the transaction dataset is persisted.
9. Select **Executors**.
10. Observe the distributed executors and allocated cores.

## **Step 7 – Execute sequential reporting**

Return to the terminal.

Press Enter.

Expected output pattern:

```
SEQUENTIAL SPARK EXECUTION

STARTED: Regional Revenue | Thread: main
COMPLETED: Regional Revenue

STARTED: Customer Spending | Thread: main
COMPLETED: Customer Spending

STARTED: High Value Transactions | Thread: main
COMPLETED: High Value Transactions
```

Each report is completed before the next one is submitted.

## **Step 8 – Analyze sequential Spark jobs**

Open the Spark Application UI.

1. Click **Jobs**.
2. Locate **Completed Jobs**.
3. Identify jobs with descriptions starting with `sequential`.
4. Expand **Event Timeline**, if collapsed.
5. Observe job start and completion times.
6. Click an individual Job ID.
7. Examine the associated stages.
8. Click a completed Stage ID.
9. Review task execution information.

Remember that one report may trigger multiple Spark jobs, especially when Adaptive Query Execution is enabled.

## **Step 9 – Execute concurrent reporting**

Return to the terminal and press Enter again.

Expected output pattern:

```
CONCURRENT SPARK EXECUTION

STARTED: Regional Revenue | Thread: pool-...-thread-1

STARTED: Customer Spending | Thread: pool-...-thread-2

STARTED: High Value Transactions | Thread: pool-...-thread-3
```

The completion order may vary.

## **Step 10 – Analyze concurrent Spark jobs**

1. Return to Spark Web UI.
2. Select **Jobs**.
3. Refresh the page.
4. Observe active jobs if they are still running.
5. Locate completed jobs with descriptions starting with `concurrent`.
6. Expand the event timeline.
7. Examine overlapping job execution.
8. Select **Stages**.
9. Observe stage and task execution durations.
10. Select **Executors**.
11. Examine task counts, total task time and GC time.

### **Sequential vs. concurrent job submission**

Concurrent submission can produce overlapping jobs, but the actual allocation of task slots is controlled by Spark.

## **Step 11 – Record the FIFO results**

The program should display:

```
FINAL PERFORMANCE SUMMARY

Sequential Time: ... seconds
Concurrent Time: ... seconds
Speedup: ...x

Output Validation: PASSED
```

Record:

| Metric               | FIFO observation |
| -------------------- | ---------------- |
| Number of records    | 1,000,000        |
| Sequential time      |                  |
| Concurrent time      |                  |
| Speedup              |                  |
| Job overlap observed |                  |
| Output validation    | PASSED / FAILED  |

Press Enter to stop the application.

## **Step 12 – Execute the application using FAIR scheduling**

We will now use the same application and data, but configure Spark's FAIR scheduler.

Execute:

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.ConcurrentSparkJobsLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 --conf spark.scheduler.mode=FAIR --conf spark.scheduler.allocation.file=file:///workspace/conf/fairscheduler.xml /workspace/target/spark-java-training.jar 1000000
```

If the driver log contains `Fair Scheduler configuration file not found`, Spark keeps using FIFO inside the application. Check that `conf/fairscheduler.xml` exists in the project folder and that the submission command contains `file:///workspace/conf/fairscheduler.xml`.


### **What changed?**

We added:

```
spark.scheduler.mode=FAIR
```

And:

```
spark.scheduler.allocation.file=file:///workspace/conf/fairscheduler.xml
```

A new Spark application is required because scheduler mode is initialized when the SparkContext is created.

## **Step 13 – Verify FAIR configuration**

When the application pauses:

1. Open [http://localhost:4040](http://localhost:4040).
2. Select **Environment**.
3. Find `spark.scheduler.mode`.
4. Confirm the value is `FAIR`.
5. Find `spark.scheduler.allocation.file`.
6. Confirm the value is `file:///workspace/conf/fairscheduler.xml`.
7. Select **Stages**.
8. Locate the FAIR scheduler pools section.

The configured pools should include `revenue`, `customer` and `risk`. Some pool details may become easier to inspect after the reports are submitted.

## **Step 14 – Execute sequential and concurrent reports**

1. Return to the terminal.
2. Press Enter to start sequential reporting.
3. Inspect the Jobs tab.
4. Return to the terminal.
5. Press Enter to start concurrent reporting.
6. Inspect Spark Web UI again.
7. Record the final timings.

### **How four task slots are shared**

This cluster advertises four task slots. FAIR scheduling assigns waiting tasks from the active pools across those slots. With three pools of equal weight, one pool can receive two slots while the other two receive one. The assignment changes as tasks finish. A pool with nothing left to run does not keep a slot reserved.

FAIR scheduling does not stop a task that has already started. It only changes which waiting task is launched next.

On the application UI, open **Jobs** and then **Stages**. Spark shows the FAIR pools on one of those pages after the concurrent reports have been submitted. The pool names to find are `revenue`, `customer`, and `risk`.

## **Step 15 – Compare FIFO and FAIR results**

| Metric                           | FIFO      | FAIR      |
| -------------------------------- | --------- | --------- |
| Dataset size                     | 1,000,000 | 1,000,000 |
| Sequential execution time        |           |           |
| Concurrent execution time        |           |           |
| Speedup                          |           |           |
| Output validation                |           |           |
| Resource-sharing observation     |           |           |
| Individual report responsiveness |           |           |

FAIR scheduling may improve responsiveness for competing workloads. It does not necessarily reduce the total execution time of all reports.

## **Step 16 – Optional advanced exercise: Configure pool priority**

Stop the running application by pressing Enter at its final prompt.

Open:

```
conf/fairscheduler.xml
```

Modify the risk report pool:

```
<pool name="risk">
    <schedulingMode>FAIR</schedulingMode>
    <weight>3</weight>
    <minShare>1</minShare>
</pool>
```

Keep the revenue and customer pools at weight 1.

Save the file.

Run the same FAIR submission command from Step 12 again.

### **Business interpretation**

The bank considers high-value transaction analysis more important than standard financial reporting.

Increasing the risk pool weight gives it relatively greater scheduling priority when workloads are competing for resources.

A weight of three does not guarantee exactly three CPU cores or a threefold performance improvement.

Observe whether the risk report receives better responsiveness.

## **Step 17 – Optional exercise with a larger dataset**

If jobs complete too quickly to inspect overlapping execution, increase the final command-line argument from:

```
1000000
```

To:

```
5000000
```

Run the FAIR submission command again.

Use this exercise only if the cluster has sufficient available memory and processing capacity.

## **Lab 02 – Completion checklist**

Mark each item in this file when you have completed it.

- [ ] The program printed `Total Transactions: 1000000`.
- [ ] Three reports were implemented: regional revenue, customer spending, and high-value transactions.
- [ ] Sequential execution completed on thread `main`.
- [ ] Concurrent execution showed three pool threads starting the reports.
- [ ] FIFO mode was confirmed on the Environment tab.
- [ ] FAIR mode and `file:///workspace/conf/fairscheduler.xml` were confirmed on the Environment tab.
- [ ] The pools `revenue`, `customer`, and `risk` were visible in the application UI.
- [ ] The program printed `Output Validation: PASSED`.
- [ ] You recorded FIFO and FAIR timings in the comparison table.

## **If a step fails**

Stop on the failing step. Do not skip ahead. Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md), then repeat the step from the command that failed.
