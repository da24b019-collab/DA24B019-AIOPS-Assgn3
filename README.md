# DA3408 Assignment 3 — Executions

## 1. Setup

### Environment

```bash
cd ~/Downloads/Assgn3
source ~/taxi-env/bin/activate
export SPARK_HOME=$HOME/spark-4.2.0-bin-hadoop3
export SPARK_LOCAL_IP=192.168.0.176
```

Used for all Spark and Ray executions.

## 2. Spark Cluster

### Master

```bash
$SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master \
    --host 192.168.0.176 \
    --port 7077 \
    --webui-port 8080
```

### Worker 1

```bash
$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker \
    spark://192.168.0.176:7077 \
    --host 192.168.0.176 \
    --port 7078 \
    --webui-port 8081
```

### Worker 2

```bash
$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker \
    spark://192.168.0.176:7077 \
    --host 192.168.0.176 \
    --port 7079 \
    --webui-port 8082
```

### Verify Workers

```bash
curl -s http://192.168.0.176:8080 | grep -o "Workers ([0-9]*)"
```

Expected:

```text
Workers (2)
```

### Local Validation

```bash
python spark_clean.py \
    --master local[*] \
    --trips-dir data/trips \
    --zones data/taxi_zone_lookup.csv \
    --output output/spark_local_4 \
    --results-json results/spark_local_4.json \
    --partitions 4 \
    --no-broadcast
```

## 3. Ray Cluster

### Head

```bash
ray stop --force
```

```bash
ray start --head \
    --node-ip-address=192.168.0.176 \
    --port=6379 \
    --dashboard-host=0.0.0.0 \
    --dashboard-port=8265 \
    --num-cpus=12
```

### Worker 1

```bash
source ~/taxi-env/bin/activate
export RAY_AUTH_MODE=token
export RAY_AUTH_TOKEN=$(cat ~/.ray/auth_token)

ray start --address='192.168.0.176:6379' --num-cpus=4
```

### Worker 2

```bash
source ~/taxi-env/bin/activate
export RAY_AUTH_MODE=token
export RAY_AUTH_TOKEN=$(cat ~/.ray/auth_token)

ray start --address='192.168.0.176:6379' --num-cpus=4
```

### Verify Cluster

```bash
ray status
```

Final configuration: 12 CPUs on the head and 4 CPUs on each worker.

## 4. Benchmarks

### Spark Distributed Benchmark

```bash
python spark_clean.py \
    --master spark://192.168.0.176:7077 \
    --trips-dir data/trips \
    --zones data/taxi_zone_lookup.csv \
    --output output/spark_benchmark \
    --results-json results/spark_benchmark.json \
    --partitions 36 \
    --driver-memory 2g \
    --executor-memory 3g \
    --no-broadcast
```

Result: Stage 1 = 61.07 s, Stage 2 = 101.40 s, Stage 3 = 34.06 s, Total = 211.75 s.

### Ray Distributed Benchmark

```bash
python ray_clean.py \
    --address auto \
    --trips-dir data/trips \
    --zones data/taxi_zone_lookup.csv \
    --output output/ray_benchmark \
    --results-json results/ray_benchmark.json \
    --partitions 4
```

Result: Stage 1 = 50.69 s, Stage 2 = 4.24 s, Stage 3 = 3.10 s, Total = 58.79 s.

### Compare Results

```bash
python compare_results.py \
    output/spark_benchmark \
    output/ray_benchmark
```

Expected final output:

```text
RESULT: PIPELINES MATCH
```



### Ray Cluster Dashboard

Open:

```text
http://192.168.0.176:8265
```

### Spark Cluster Dashboard

Open:

```text
http://192.168.0.176:8080
```
