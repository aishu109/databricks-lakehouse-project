# Delta Lake medallion architecture lab

A local, Databricks-oriented learning project using open-source Spark and Delta Lake. Synthetic order changes flow through Bronze (immutable event IDs), Silver (latest valid order state), and Gold (daily revenue).

```mermaid
flowchart LR
  A[CSV change events] --> B[Bronze Delta]
  B --> C[Silver Delta MERGE]
  B --> D[Rejected records]
  C --> E[Gold daily revenue]
```

## Local execution
Python 3.11, Java 17, and internet access for Maven dependencies.
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python pipeline.py data/batch_1.csv
python pipeline.py data/batch_2.csv
python pipeline.py data/batch_2.csv
python -m unittest discover -s tests -v
```
The second batch includes a newer update, an out-of-order update, an invalid row and a new order. The identical rerun leaves logical results unchanged. Bronze retains original events; Silver updates only when source sequence increases; Gold is rebuilt from current Silver state. See docs/interview.md.

This is a single-writer lab using local paths. Do not run concurrent writers or reuse event IDs for different payloads. Cross-table writes are not atomic; rerunning the same batch repairs downstream state. It has no managed Databricks workspace, Unity Catalog, cloud storage, streaming, or production deployment. Use a separate path and runtime in a managed workspace, as described in docs/interview.md. No employer data.

Reference: https://docs.delta.io/releases/
