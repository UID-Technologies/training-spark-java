# Lab 03 – Spark Memory Management, JVM Profiling and Memory Leak Debugging

| | |
| --- | --- |
| Duration | 40 minutes |
| Level | Advanced |
| Domain | Production troubleshooting for a banking report |
| Prerequisite | Lab 00 cluster running |
| Technologies | Spark Java API, driver and executor JVMs, `jcmd`, `jstat`, Spark Web UI |

## **Description**

A reporting job is keeping cached datasets, retaining driver-side byte arrays, and pulling tens of thousands of rows back to the driver. You will reproduce each problem on a bounded sample, inspect the driver and the executor JVMs separately, and then release the retained data.

The samples stay small on purpose: 500,000 generated rows, five cached copies, and 100 MiB of driver byte arrays. The goal is to recognize the symptoms, not to exhaust the machine.

## **Learning outcomes**

- Separate driver-heap symptoms from executor-heap and Spark storage symptoms.
- Use the Storage and Executors tabs together with `jcmd` and `jstat`.
- Show why `collectAsList()` and a distributed `sum` can return the same total at very different driver cost.
- Release cached datasets with `unpersist` and make retained Java arrays eligible for collection.

## **Files this lab creates**

- `src/main/java/com/training/spark/MemoryDebuggingLab.java`
- `diagnostics/driver-heap-before.txt`
- `diagnostics/driver-heap-after.txt`
- `diagnostics/driver-histogram-before.txt`
- `diagnostics/driver-histogram-after.txt`

Run the `jcmd` and `jstat` commands in the second terminal, in the same PowerShell window where you set `$driverPid` or `$executor1Pid`. PowerShell substitutes those variables before Docker starts the command. A new terminal does not know the values.

If a saved diagnostic file is empty, run the same `jcmd` command without `Out-File` and read the error in the terminal.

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

Use two terminals in the project folder. Leave the first one on the running application. Use the second one for `docker stats`, `jcmd`, and `jstat`.

## **1. Business scenario**

A banking organization operates a Spark-based reporting platform. The application executes multiple transaction processing batches.

The engineering team has identified several problems:

- Increasing executor memory consumption.
- Unnecessary cached datasets.
- Increasing driver heap utilization.
- Excessive data collection at the driver.
- Potential Java object retention.
- Increased garbage collection activity.

You are assigned to investigate these issues, identify their root causes and implement corrective measures.

## **2. Learning objectives**

By the end of this lab, learners will be able to distinguish driver memory from executor memory, monitor Spark storage, inspect JVM heap and GC metrics, identify retained Java objects, optimize driver-side processing and release unnecessary cached datasets.

## **3. Understand Spark memory architecture**

Conceptual memory architecture. Execution and storage share Spark's unified memory region under defined memory management rules.

### **Driver vs. executor memory**

| Driver memory            | Executor memory                 |
| ------------------------ | ------------------------------- |
| Application Java objects | Distributed task processing     |
| Query plans and metadata | Shuffle operations              |
| Collected result sets    | Sorting and joins               |
| Scheduling information   | Cached partitions               |
| Driver-side collections  | Executor-side temporary objects |

A memory issue can occur independently in the driver JVM or an executor JVM. Diagnosing the correct process is essential.

## **Step 1 – Verify the Spark cluster**

Execute:

```
docker compose ps
```

Verify the master, two workers and client are running.

Ensure the previous Spark application has stopped.

## **Step 2 – Create the memory debugging application**

Navigate to:

```
src/main/java/com/training/spark/
```

Create a file named:

```
MemoryDebuggingLab.java
```

Paste the following code sections into the same file in order.

### **Step 2.1 – Import libraries and define retained collections**

```
package com.training.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;

import java.io.BufferedReader;
import java.io.InputStreamReader;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public class MemoryDebuggingLab {

    private static final BufferedReader INPUT =
            new BufferedReader(
                new InputStreamReader(System.in)
            );

    // Retains references to cached Spark datasets
    private static final List<Dataset<Row>> CACHED_DATASETS =
            new ArrayList<>();

    // Intentionally retains Java heap objects
    private static final List<byte[]> RETAINED_OBJECTS =
            new ArrayList<>();

    private static void pause(String message)
            throws Exception {

        System.out.println("\n" + message);

        System.out.println(
                "Press Enter to continue..."
        );

        INPUT.readLine();
    }
```

**Explanation:** Two collections are used to simulate different memory problems. One retains Spark datasets, while the other retains Java byte arrays inside the driver JVM.

### **Step 2.2 – Create JVM memory monitoring methods**

Append:

```
    private static void printHeap(String label) {

        MemoryMXBean memoryBean =
                ManagementFactory.getMemoryMXBean();

        MemoryUsage heap =
                memoryBean.getHeapMemoryUsage();

        MemoryUsage nonHeap =
                memoryBean.getNonHeapMemoryUsage();

        System.out.println(
                "\nJVM MEMORY: " + label
        );

        System.out.printf(
                "Used Heap: %.2f MiB%n",
                heap.getUsed() / 1024.0 / 1024.0
        );

        System.out.printf(
                "Committed Heap: %.2f MiB%n",
                heap.getCommitted() / 1024.0 / 1024.0
        );

        System.out.printf(
                "Maximum Heap: %.2f MiB%n",
                heap.getMax() / 1024.0 / 1024.0
        );

        System.out.printf(
                "Used Non-Heap: %.2f MiB%n",
                nonHeap.getUsed() / 1024.0 / 1024.0
        );
    }

    private static void printGcMetrics() {

        System.out.println("\nGC METRICS");

        ManagementFactory
            .getGarbageCollectorMXBeans()
            .forEach(gc -> {

                System.out.println(
                    "Collector: " + gc.getName()
                );

                System.out.println(
                    "Collection Count: "
                    + gc.getCollectionCount()
                );

                System.out.println(
                    "Collection Time: "
                    + gc.getCollectionTime()
                    + " ms"
                );
            });
    }
```

### **Understand the metrics**

| Metric         | Explanation                                  |
| -------------- | -------------------------------------------- |
| Used Heap      | Currently occupied JVM heap                  |
| Committed Heap | Heap capacity currently committed to the JVM |
| Maximum Heap   | Maximum allowed heap                         |
| Used Non-Heap  | JVM non-heap memory usage                    |
| GC Count       | Number of garbage collection events          |
| GC Time        | Cumulative garbage collection time           |

The values printed by these methods describe the **driver JVM**, because the methods execute inside the driver application.

Executor JVMs will be investigated separately.

### **Step 2.3 – Generate transaction data**

Append:

```
    private static Dataset<Row> generateTransactions(
            SparkSession spark,
            long rows) {

        return spark.range(
                    0,
                    rows,
                    1,
                    16
                )
                .selectExpr(
                    "id AS transaction_id",

                    "id % 10000 AS customer_id",

                    "id % 5 AS region_id",

                    "((id * 37) % 50000) + 100 AS amount",

                    "sha2(cast(id AS string), 256) "
                    + "AS transaction_reference"
                );
    }
```

The reference string increases the data footprint, making storage consumption easier to observe.

### **Step 2.4 – Simulate unnecessary caching**

Append:

```
    private static void simulateCacheRetention(
            Dataset<Row> base,
            int numberOfBatches) {

        System.out.println(
                "\nSIMULATING CACHE RETENTION"
        );

        for (int batch = 1;
                batch <= numberOfBatches;
                batch++) {

            Dataset<Row> batchData = base
                .withColumn(
                    "batch_id",
                    lit(batch)
                )
                .withColumn(
                    "processed_reference",
                    sha2(
                        concat_ws(
                            "-",
                            col("transaction_reference"),
                            lit(String.valueOf(batch))
                        ),
                        256
                    )
                )
                .persist(
                    StorageLevel.MEMORY_AND_DISK()
                );

            // Materialize persisted data
            long count = batchData.count();

            // Retain every cached DataFrame
            CACHED_DATASETS.add(batchData);

            System.out.printf(
                "Cached Batch: %d | Records: %d%n",
                batch,
                count
            );

            System.out.println(
                "Retained Datasets: "
                + CACHED_DATASETS.size()
            );
        }
    }
```

**Explanation:** Each processing batch creates a separate cached dataset. Because previous datasets are not unpersisted, Spark continues retaining their cached data where resources permit.

This demonstrates avoidable cache retention rather than proving a low-level JVM memory leak.

### **Step 2.5 – Simulate retained Java objects**

Append:

```
    private static void simulateJavaRetention() {

        System.out.println(
                "\nSIMULATING DRIVER OBJECT RETENTION"
        );

        for (int batch = 1; batch <= 5; batch++) {

            for (int i = 0; i < 20; i++) {

                // Each object contains 1 MiB
                byte[] object =
                        new byte[1024 * 1024];

                object[0] = 1;

                RETAINED_OBJECTS.add(object);
            }

            System.out.printf(
                "Batch %d: Retained Objects = %d%n",
                batch,
                RETAINED_OBJECTS.size()
            );

            printHeap(
                "After retained batch " + batch
            );
        }

        System.out.println(
                "Retained byte-array payload: 100 MiB"
        );
    }
```

This creates approximately 100 MiB of retained byte-array payload.

The workload is intentionally bounded to avoid crashing the learner's driver JVM.

### **Step 2.6 – Demonstrate inefficient driver-side processing**

Append:

```
    private static void compareCollectAndAggregate(
            Dataset<Row> base) {

        Dataset<Row> sample = base
            .filter(
                col("transaction_id").lt(50000)
            );

        printHeap("Before collectAsList");

        long start = System.nanoTime();

        List<Row> records = sample
                .select("amount")
                .collectAsList();

        long driverTotal = 0;

        for (Row record : records) {

            driverTotal += record.getLong(0);
        }

        double collectTime =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        System.out.println(
                "\nDRIVER-SIDE AGGREGATION"
        );

        System.out.println(
                "Collected Records: " + records.size()
        );

        System.out.println(
                "Total Amount: " + driverTotal
        );

        System.out.printf(
                "Duration: %.3f seconds%n",
                collectTime
        );

        printHeap("After collectAsList");

        // Remove reference to the collected records
        records = null;

        start = System.nanoTime();

        long distributedTotal = sample
                .agg(
                    sum("amount").alias("total_amount")
                )
                .first()
                .getLong(0);

        double distributedTime =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        System.out.println(
                "\nDISTRIBUTED AGGREGATION"
        );

        System.out.println(
                "Records Returned: 1"
        );

        System.out.println(
                "Total Amount: " + distributedTotal
        );

        System.out.printf(
                "Duration: %.3f seconds%n",
                distributedTime
        );

        if (driverTotal != distributedTotal) {

            throw new IllegalStateException(
                    "Aggregation results differ"
            );
        }

        System.out.println(
                "Result Validation: PASSED"
        );
    }
```

Both approaches process exactly the same input records.

The first collects 50,000 rows into Java objects on the driver. The second performs distributed aggregation and returns a single result.

### **Step 2.7 – Implement memory remediation**

Append:

```
    private static void releaseMemory() {

        System.out.println(
                "\nRELEASING CACHED DATASETS"
        );

        for (Dataset<Row> dataset : CACHED_DATASETS) {

            dataset.unpersist(true);
        }

        CACHED_DATASETS.clear();

        System.out.println(
                "Remaining Cached Dataset References: "
                + CACHED_DATASETS.size()
        );

        System.out.println(
                "\nRELEASING JAVA OBJECT REFERENCES"
        );

        RETAINED_OBJECTS.clear();

        System.out.println(
                "Remaining Retained Objects: "
                + RETAINED_OBJECTS.size()
        );
    }
```

`unpersist(true)` removes persisted dataset blocks and waits for their removal.

Clearing the Java collection removes references to the retained objects, making them eligible for garbage collection.

### **Step 2.8 – Implement the main method**

Append:

```
    public static void main(String[] args)
            throws Exception {

        long rows = args.length > 0
                ? Long.parseLong(args[0])
                : 500_000;

        int batches = args.length > 1
                ? Integer.parseInt(args[1])
                : 5;

        SparkSession spark = SparkSession.builder()
                .appName("Spark-Memory-Debugging")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        try {

            System.out.println(
                    "Spark Version: " + spark.version()
            );

            System.out.println(
                    "Driver PID: "
                    + ProcessHandle.current().pid()
            );

            Dataset<Row> base =
                    generateTransactions(spark, rows);

            base.show(5, false);

            System.out.println(
                    "Total Transactions: "
                    + base.count()
            );

            printHeap("Baseline");

            printGcMetrics();

            pause(
                "CHECKPOINT A: Inspect baseline memory "
                + "using Spark Web UI and JVM tools."
            );

            simulateCacheRetention(
                    base,
                    batches
            );

            printHeap("After Spark cache retention");

            pause(
                "CHECKPOINT B: Inspect cached datasets "
                + "and executor memory."
            );

            simulateJavaRetention();

            printGcMetrics();

            pause(
                "CHECKPOINT C: Inspect retained Java "
                + "objects using jcmd and jstat."
            );

            compareCollectAndAggregate(base);

            pause(
                "CHECKPOINT D: Compare driver-side "
                + "and distributed aggregation."
            );

            releaseMemory();

            printHeap(
                    "After removing references"
            );

            // Explicit GC is used only for this lab
            System.gc();

            Thread.sleep(1500);

            printHeap(
                    "After requesting garbage collection"
            );

            printGcMetrics();

            pause(
                "CHECKPOINT E: Verify remediation "
                + "using Spark UI and JVM tools."
            );

        } finally {

            releaseMemory();

            spark.stop();
        }
    }
}
```

Save the file.

The explicit `System.gc()` call is included for this controlled educational exercise. It should not be treated as a standard production memory management solution, and the JVM may ignore an explicit GC request.

## **Step 3 – Build the application**

Execute:

```
docker compose run --rm maven mvn package -DskipTests
```

Confirm:

```
BUILD SUCCESS
```

## **Step 4 – Submit the application to Spark**

Execute:

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.MemoryDebuggingLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 /workspace/target/spark-java-training.jar 500000 5
```

Run this in the VS Code terminal and leave that terminal open. The program waits for Enter. Do not add `-T` to `docker compose exec`. `-T` closes standard input, so the pause cannot see the key you press.

Paste the command as a single line. PowerShell does not continue a command when the line ends with `\`.


The last two parameters configure:

- 500,000 transaction records.
- Five cached processing batches.

The application pauses at five checkpoints.

Do not close the application until you have completed all inspections.

## **Part A – Establish the memory baseline**

### **Step 5 – Inspect Checkpoint A**

The terminal should display:

```
Spark Version: 4.3.0

Driver PID: ...

Total Transactions: 500000

JVM MEMORY: Baseline

Used Heap: ... MiB
Committed Heap: ... MiB
Maximum Heap: ... MiB

CHECKPOINT A: Inspect baseline memory
using Spark Web UI and JVM tools.
```

Record the driver PID printed by your application.

### **Step 6 – Inspect Spark Web UI**

Open:

[http://localhost:4040](http://localhost:4040)

1. Select **Storage**.
2. Confirm there are no explicitly persisted datasets yet.
3. Select **Executors**.
4. Identify the driver and two distributed executors.
5. Review storage memory.
6. Review active and completed tasks.
7. Review total task time and GC time.
8. Record the baseline values.

The Spark UI Storage Memory metric is not the same as total JVM heap utilization.

### **Step 7 – Inspect Docker memory statistics**

Open a second VS Code terminal using the **+** button in the Terminal panel.

Leave the first terminal running.

Execute:

```
docker stats --no-stream spark-client spark-master spark-worker-1 spark-worker-2
```

Expected columns:

```
NAME
CPU %
MEM USAGE / LIMIT
MEM %
NET I/O
BLOCK I/O
PIDS
```

Record the memory consumption of the client and both workers.

The worker container memory includes the worker daemon, executor JVMs and other processes.

### **Step 8 – Identify the driver JVM**

In the second terminal, execute:

```
docker compose exec spark-client jcmd -l
```

Example:

```
123 org.apache.spark.deploy.SparkSubmit ...
456 jdk.jcmd/sun.tools.jcmd.JCmd ...
```

The actual process IDs will differ.

Find the SparkSubmit JVM associated with `MemoryDebuggingLab`.

Use the actual driver PID in the following PowerShell command:

```
$driverPid = Read-Host "Enter the Spark driver PID"
```

Enter the PID when prompted.

Do not use `$PID` as the variable name because PowerShell reserves it.

### **Step 9 – Inspect driver JVM heap**

Execute:

```
docker compose exec spark-client jcmd $driverPid GC.heap_info
```

Expected output includes heap capacity and currently used heap information.

Save the baseline diagnostic output:

```
docker compose exec spark-client jcmd $driverPid GC.heap_info | Out-File diagnostics/driver-heap-before.txt
```

### **Step 10 – Examine garbage collection**

Execute:

```
docker compose exec spark-client jstat -gcutil $driverPid 1000 5
```

This command takes five GC measurements at one-second intervals.

Common fields:

| Field   | Meaning                                     |
| ------- | ------------------------------------------- |
| S0 / S1 | Survivor space utilization, when applicable |
| E       | Eden space utilization                      |
| O       | Old generation utilization                  |
| M       | Metaspace utilization                       |
| YGC     | Young GC count                              |
| YGCT    | Young GC time                               |
| FGC     | Full GC count                               |
| FGCT    | Full GC time                                |
| GCT     | Total GC time                               |

The exact fields depend on the JVM and garbage collector.

## **Part B – Investigate unnecessary cache retention**

### **Step 11 – Execute the cache retention scenario**

Return to the first terminal.

Press Enter.

The application will create five distinct cached datasets.

Expected output:

```
SIMULATING CACHE RETENTION

Cached Batch: 1 | Records: 500000
Retained Datasets: 1

Cached Batch: 2 | Records: 500000
Retained Datasets: 2

Cached Batch: 3 | Records: 500000
Retained Datasets: 3

Cached Batch: 4 | Records: 500000
Retained Datasets: 4

Cached Batch: 5 | Records: 500000
Retained Datasets: 5

CHECKPOINT B
```

### **Step 12 – Inspect the Spark Storage tab**

Open Spark Web UI.

1. Select **Storage**.
2. Refresh the page.
3. Identify the newly persisted datasets.
4. Observe the storage level.
5. Observe the number of cached partitions.
6. Observe the memory size.
7. Observe the disk size.
8. Click one of the dataset or RDD identifiers.
9. Inspect partition-level storage information.

Illustrative Storage tab after caching

### **Persisted RDDs**

| Dataset | Storage level | Partitions |
| ------- | ------------- | ---------- |
| Batch 1 | Memory + Disk | 16 total   |
| Batch 2 | Memory + Disk | 16 total   |
| Batch 3 | Memory + Disk | 16 total   |
| Batch 4 | Memory + Disk | 16 total   |
| Batch 5 | Memory + Disk | 16 total   |

Actual cache identifiers, storage sizes and cached partition counts vary with available resources and execution behaviour.

If memory becomes insufficient, Spark may place persisted blocks on disk or evict some cached blocks according to its storage policies.

### **Step 13 – Inspect executor memory**

1. Select **Executors**.
2. Observe storage memory for each executor.
3. Compare memory utilization with Checkpoint A.
4. Observe GC time.
5. Examine completed task counts.

Record the memory and disk storage values.

### **Step 14 – Identify executor JVM processes**

In the second terminal, execute:

```
docker compose exec spark-worker-1 jcmd -l
```

Expected output pattern:

```
... org.apache.spark.deploy.worker.Worker
... org.apache.spark.executor.CoarseGrainedExecutorBackend
... jdk.jcmd/sun.tools.jcmd.JCmd
```

Identify the JVM whose class contains:

```
CoarseGrainedExecutorBackend
```

Do not select the worker daemon process.

Store the executor PID:

```
$executor1Pid = Read-Host "Enter executor PID from worker 1"
```

Inspect its JVM heap:

```
docker compose exec spark-worker-1 jcmd $executor1Pid GC.heap_info
```

Inspect GC statistics:

```
docker compose exec spark-worker-1 jstat -gcutil $executor1Pid 1000 5
```

Repeat for Worker 2:

```
docker compose exec spark-worker-2 jcmd -l
```

```
$executor2Pid = Read-Host "Enter executor PID from worker 2"
```

```
docker compose exec spark-worker-2 jcmd $executor2Pid GC.heap_info
```

**Learning point:** Each Spark executor has its own JVM heap. Inspecting the driver JVM alone is insufficient for diagnosing distributed executor memory issues.

### **Step 15 – Record executor memory observations**

| Metric                | Baseline | After caching |
| --------------------- | -------- | ------------- |
| Retained datasets     | 0        | 5             |
| Executor 1 heap usage |          |               |
| Executor 2 heap usage |          |               |
| Spark storage memory  |          |               |
| Spark disk storage    |          |               |
| GC time               |          |               |

## **Part C – Investigate Java object retention**

### **Step 16 – Execute the Java memory retention scenario**

Return to the first terminal.

Press Enter.

Expected output:

```
SIMULATING DRIVER OBJECT RETENTION

Batch 1: Retained Objects = 20

Batch 2: Retained Objects = 40

Batch 3: Retained Objects = 60

Batch 4: Retained Objects = 80

Batch 5: Retained Objects = 100

Retained byte-array payload: 100 MiB

CHECKPOINT C
```

Observe how used driver heap changes across the five batches.

### **Understand why memory grows**

Garbage collection cannot reclaim Java objects that remain reachable through active references.

In a long-running production application, continuously retaining objects that are no longer needed can result in a memory leak.

### **Step 17 – Inspect the driver class histogram**

In the second terminal, execute:

```
docker compose exec spark-client jcmd $driverPid GC.class_histogram
```

A typical histogram has the following columns:

```
num     #instances     #bytes     class name
```

Look for:

```
[B
```

`[B` is the JVM representation of a byte array.

Because our retained objects are byte arrays, their memory consumption should contribute noticeably to this class entry.

Other components of Spark also use byte arrays, so the complete `[B` value includes more than the objects introduced by this lab.

### **Step 18 – Save the histogram before remediation**

Execute:

```
docker compose exec spark-client jcmd $driverPid GC.class_histogram | Out-File diagnostics/driver-histogram-before.txt
```

Open the file in VS Code:

1. Expand the `diagnostics` folder.
2. Click `driver-histogram-before.txt`.
3. Search for `[B`.
4. Record its instance count and byte size.

Class histogram collection may introduce significant overhead and can trigger garbage collection. Use this command only in the isolated training environment.

### **Step 19 – Observe GC metrics again**

Execute:

```
docker compose exec spark-client jstat -gcutil $driverPid 1000 5
```

Compare with the baseline.

A genuine memory leak is not identified from a single high-memory observation. It requires evidence such as retained objects, increasing post-GC heap usage across repeated comparable workloads and investigation of reference paths.

### **Memory behaviour to expect**

These are the patterns to look for. They are not pass/fail numbers, because heap size depends on the JVM.

- Used heap rises while the 100 byte arrays remain reachable.
- After `RETAINED_OBJECTS.clear()` and a garbage collection, used heap can fall.
- Committed heap and the container's memory reading can stay high. The JVM often keeps allocated heap for later reuse.
- Spark Storage should drop the five cached datasets after `unpersist`. Executor heap does not have to return to the baseline immediately.

## **Part D – Optimize excessive driver-side data collection**

### **Step 20 – Execute the comparison**

Return to the first terminal.

Press Enter.

The application will compare two implementations.

### **Inefficient implementation**

```
List<Row> records = sample
        .select("amount")
        .collectAsList();

long total = 0;

for (Row record : records) {
    total += record.getLong(0);
}
```

This approach transfers 50,000 rows to the driver and then performs the calculation using Java.

### **Optimized implementation**

```
long total = sample
        .agg(sum("amount"))
        .first()
        .getLong(0);
```

This approach performs the aggregation in Spark and returns one result to the driver.

### **Data movement comparison**

| Approach | Rows returned to the driver | Where the sum is calculated |
| --- | --- | --- |
| `collectAsList()` | 50,000 | Java code in the driver |
| `agg(sum("amount"))` | 1 | Spark executors |

Both sides of the comparison use the same 50,000-row sample, so the numeric total must match.

### **Step 21 – Verify the expected results**

The output should include:

```
DRIVER-SIDE AGGREGATION

Collected Records: 50000

Total Amount: 1254975000

DISTRIBUTED AGGREGATION

Records Returned: 1

Total Amount: 1254975000

Result Validation: PASSED

CHECKPOINT D
```

The total is deterministic for the generated 50,000-row sample.

The printed total has no thousands separators. `1254975000` is 1,254,975,000.

That number is fixed by the generator. For ids 0 through 49,999, `amount = ((id * 37) modulo 50000) + 100`. Because 37 and 50,000 share no common factors, `(id * 37) modulo 50000` takes each value from 0 through 49,999 once. Their sum is `49999 * 50000 / 2 = 1,249,975,000`. Adding 100 for each of the 50,000 rows adds 5,000,000. The combined total is 1,254,975,000.

### **Step 22 – Compare both approaches**

| Metric                     | Driver-side collection | Distributed aggregation               |
| -------------------------- | ---------------------- | ------------------------------------- |
| Rows transferred to driver | 50,000                 | 1                                     |
| Processing location        | Java driver            | Spark executors and final aggregation |
| Driver memory pressure     | Higher                 | Lower                                 |
| Scalability                | Limited                | Better for large datasets             |
| Actual execution time      | Record result          | Record result                         |
| Calculation result         | Identical              | Identical                             |

For small datasets, the driver-side calculation may occasionally appear competitive. The primary advantage of distributed aggregation is reducing data movement and avoiding unnecessary driver memory pressure as data volume increases.

## **Part E – Apply memory remediation**

### **Step 23 – Release unnecessary cached datasets**

Return to the first terminal.

Press Enter.

The application executes:

```
for (Dataset<Row> dataset : CACHED_DATASETS) {
    dataset.unpersist(true);
}

CACHED_DATASETS.clear();
```

Expected output:

```
RELEASING CACHED DATASETS

Remaining Cached Dataset References: 0
```

### **Step 24 – Release retained Java objects**

The application also executes:

```
RETAINED_OBJECTS.clear();
```

Expected output:

```
RELEASING JAVA OBJECT REFERENCES

Remaining Retained Objects: 0
```

The objects are now eligible for garbage collection because the collection no longer retains them.

### **Step 25 – Observe JVM memory after remediation**

The application prints:

```
JVM MEMORY: After removing references

Used Heap: ... MiB

JVM MEMORY: After requesting garbage collection

Used Heap: ... MiB

GC METRICS

CHECKPOINT E
```

The used heap may decrease following garbage collection.

The committed heap and Docker process memory may remain high because the JVM can retain allocated memory for reuse.

## **Step 26 – Verify the Spark Storage tab**

Open:

[http://localhost:4040](http://localhost:4040)

1. Select **Storage**.
2. Refresh the page.
3. Verify the previously cached datasets are removed.
4. Select **Executors**.
5. Observe the storage memory values.
6. Compare with the earlier observations.

The JVM may still retain other Spark-related objects, broadcast blocks or allocated heap memory. The objective is to verify that the explicitly retained datasets have been unpersisted.

### **Step 27 – Inspect the driver heap after remediation**

In the second terminal:

```
docker compose exec spark-client jcmd $driverPid GC.heap_info
```

Save the result:

```
docker compose exec spark-client jcmd $driverPid GC.heap_info | Out-File diagnostics/driver-heap-after.txt
```

### **Step 28 – Inspect the class histogram after remediation**

Execute:

```
docker compose exec spark-client jcmd $driverPid GC.class_histogram | Out-File diagnostics/driver-histogram-after.txt
```

In VS Code:

1. Open the `diagnostics` folder.
2. Right-click `driver-histogram-before.txt`.
3. Select **Select for Compare**.
4. Right-click `driver-histogram-after.txt`.
5. Select **Compare with Selected**.
6. Locate the `[B` class in both files.
7. Compare the instance count and allocated bytes.

Because other Spark activity also creates objects, the exact reduction does not have to equal 100 MiB. The intentionally retained arrays should no longer be held by our collection.

### **Step 29 – Review final GC statistics**

Execute:

```
docker compose exec spark-client jstat -gcutil $driverPid 1000 5
```

### **Step 30 – Record final Docker statistics**

Execute:

```
docker stats --no-stream spark-client spark-worker-1 spark-worker-2
```

Complete the following table.

| Metric                  | Baseline | Before remediation | After remediation |
| ----------------------- | -------- | ------------------ | ----------------- |
| Retained Spark datasets | 0        | 5                  | 0                 |
| Retained Java arrays    | 0        | 100                | 0                 |
| Retained array payload  | 0        | 100 MiB            | Released          |
| Driver used heap        |          |                    |                   |
| Executor 1 used heap    |          |                    |                   |
| Executor 2 used heap    |          |                    |                   |
| Spark storage memory    |          |                    |                   |
| Disk storage            |          |                    |                   |
| Container memory        |          |                    |                   |

### **Step 31 – Stop the Spark application**

Return to the first terminal.

Press Enter.

The application releases its resources and stops.

Verify the cluster remains running:

```
docker compose ps
```

Open Spark Master UI:

[http://localhost:8080](http://localhost:8080)

The application should move from Running Applications to Completed Applications.

## **Part F – Optional advanced JVM profiling using Java Flight Recorder**

Perform this activity if time permits or as an independent assignment. Start the memory lab again using the submission command in Step 4 and leave it running at one of its checkpoints.

### **Step 32 – Start a JFR recording**

Identify the new driver PID:

```
docker compose exec spark-client jcmd -l
```

```
$driverPid = Read-Host "Enter the new Spark driver PID"
```

Start a 60-second recording:

```
docker compose exec spark-client jcmd $driverPid JFR.start name=SparkMemoryProfile settings=profile duration=60s filename=/tmp/spark-profile.jfr
```

While recording, return to the first terminal and proceed through the cache retention and Java object retention steps.

Keep the Spark application running until the recording finishes.

### **Step 33 – Verify the recording**

After the recording duration has completed:

```
docker compose exec spark-client ls -lh /tmp/spark-profile.jfr
```

Copy the recording to the local diagnostics folder:

```
docker cp spark-client:/tmp/spark-profile.jfr ./diagnostics/spark-profile.jfr
```

### **Step 34 – Inspect the JFR summary**

Execute:

```
docker compose exec spark-client jfr summary /tmp/spark-profile.jfr
```

This command displays the recorded JVM event types and event counts.

For graphical analysis, learners can optionally install [JDK Mission Control](https://adoptium.net/jmc/) and open `spark-profile.jfr`.

Relevant analysis areas include:

- Garbage collection activity.
- Java allocation events.
- Thread activity.
- CPU utilization.
- JVM performance events.

## **Lab 03 – Production troubleshooting guide**

| Problem                  | Investigation                             | Possible solution                                  |
| ------------------------ | ----------------------------------------- | -------------------------------------------------- |
| Driver OOM               | Driver heap and class histogram           | Reduce unnecessary collection and retained objects |
| Executor OOM             | Executor heap, stages and partition sizes | Optimize partitions and transformations            |
| High storage usage       | Spark Storage tab                         | Remove unnecessary persisted datasets              |
| High GC time             | jstat, JFR and Spark Executors tab        | Reduce allocation and retention pressure           |
| Growing retained objects | Compare class histograms and heap dumps   | Remove unnecessary object references               |
| Excessive disk spilling  | Stage task metrics                        | Optimize partition sizes and workload              |
| High container memory    | Docker statistics and JVM diagnostics     | Investigate heap, native and process memory        |

## **Lab 03 – Completion checklist**

Mark each item in this file when you have completed it.

- [ ] Baseline driver heap was recorded at Checkpoint A.
- [ ] Executor JVMs were identified with `jcmd -l` on both workers, using `CoarseGrainedExecutorBackend` and not the worker daemon.
- [ ] Five cached datasets were created.
- [ ] The Storage tab showed those datasets.
- [ ] The driver retained 100 byte arrays, about 100 MiB of payload.
- [ ] A class histogram was saved before remediation.
- [ ] GC statistics were inspected with `jstat`.
- [ ] `collectAsList` and the distributed sum both printed `1254975000`.
- [ ] The program printed `Result Validation: PASSED`.
- [ ] Cached datasets were unpersisted and the Storage tab no longer lists them.
- [ ] Retained Java references dropped to 0.
- [ ] Heap and histogram output after remediation was saved and compared.

## **If a step fails**

Stop on the failing step. Do not skip ahead. Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md), then repeat the step from the command that failed.
