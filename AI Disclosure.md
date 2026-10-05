# AI Disclosure — DA3408 Assignment 3 (Spark vs. Ray)

## 1. Tools Used

- Claude
- ChatGPT

## 2. How They Were Used

- **Code translation:** I used AI to help translate and structure the same preprocessing pipeline in Spark (`spark_clean.py`) and in Ray Data (`ray_clean.py`), so that both do equivalent steps.
- **Benchmarking workflow:** I used AI to help organise the benchmarking steps and the comparison script.
- **Report and README formatting:** I used AI to rewrite my report in a simpler writing style, convert it to LaTeX, and format my execution notes as `README.md`.
- **Not used for:** I set up the Spark and Ray clusters and the network configuration myself. I ran all the experiments myself on the actual clusters.

## 3. Impact

AI sped up writing the matching Spark and Ray code and tidying the documents. The design of the pipeline, the cluster setup, the runs and the conclusions are my own work. I reviewed the AI-generated code and checked it by running it. I confirmed that both pipelines give the same output (11,754,030 rows, `RESULT: PIPELINES MATCH`).

