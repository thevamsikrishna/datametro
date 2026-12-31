---
title: A modern self-hosted stack: MinIO, Trino, Airflow
level: advanced
minutes: 60
summary: Build a small lakehouse with Docker Compose from object storage, Iceberg, Trino and Airflow, load it safely, and judge what it takes to run one for real.
---

## The problem

A hospital group has patient data that must stay in its own building. The Hadoop cluster is old and few people can run it. The team wants what cloud users have: cheap storage, SQL over files, and scheduled pipelines, on servers they own.

The common answer has four parts:

| Need | Cloud example | Self-hosted |
|---|---|---|
| Object storage | S3 | An S3-compatible server |
| Table format and catalog | Iceberg with Glue | Iceberg with a REST catalog |
| SQL engine | Athena | **Trino** |
| Scheduler | MWAA | **Airflow** |

The parts are separate products. You can replace one without rebuilding the others, because they talk through open standards: the S3 API, Iceberg and SQL.

## First, the truth about MinIO

For years "self-hosted S3" meant **MinIO**, and many articles and job ads still say so. The situation has changed:

- The open-source project on GitHub is **archived**. Its README says it is no longer maintained.
- Before that, MinIO stopped publishing ready-made community builds. Old images and binaries get no security fixes.
- The company now offers **AIStor**: a free edition for a single server under its own licence, and a paid edition for clusters.
- The old code is under the **AGPL v3** licence. Ask your legal team before you put it inside a product.

If you meet a MinIO cluster at work, find out its version and plan a way forward. For a new system, compare maintained S3-compatible servers, for example Ceph, SeaweedFS (Apache 2.0 licence), or a vendor product.

This lesson uses **SeaweedFS**. It starts with one command and has an Iceberg catalog built in. The ideas are the same for any S3-compatible store: for Trino, mostly the address and keys change.

> **Tip:** "S3-compatible" is never complete. Test the exact operations your tools use: large uploads, conditional writes, deleting many objects.

## How the parts work together

```flow
{"title":"A query and a load","nodes":[{"id":"af","label":"Airflow","col":0,"row":0,"detail":"Starts the load for one day, waits, retries, records the result. It sends SQL to Trino. The data itself never passes through Airflow."},{"id":"tr","label":"Trino","col":1,"row":0,"detail":"A **coordinator** plans the query and **workers** do it. In this lab one container is both. Trino stores no tables itself."},{"id":"cat","label":"Iceberg catalog","col":2,"row":0,"detail":"Knows which metadata file is the current one for each table. A commit changes that pointer in one step, so readers see the old or the new table, never half."},{"id":"s3","label":"Object storage","col":2,"row":1,"detail":"Holds the Parquet data files and the Iceberg metadata files. Lose this and you lose everything."},{"id":"an","label":"Analyst","col":0,"row":1,"detail":"Connects with a BI tool or the Trino command line. Needs no storage keys."},{"id":"pg","label":"PostgreSQL","col":1,"row":1,"detail":"Airflow's own database: runs, task states, connections. Not your analytics data."}],"edges":[["af","tr","SQL"],["an","tr","SQL"],["tr","cat","which files?"],["tr","s3","read and write"],["cat","s3","metadata"],["af","pg","state"]]}
```

## Build it with Docker Compose

You need Docker and about 8 GB of free memory. Create a folder with this layout:

```text
lab/
  .env
  compose.yaml
  airflow/Dockerfile
  trino/lake.properties
  dags/load_orders_day.py
```

**`.env`** holds the secrets. Keep it out of Git. Choose your own values.

```text
S3_ACCESS_KEY=lab_admin
S3_SECRET_KEY=change-me-long-random
PG_PASSWORD=change-me-too
```

**`compose.yaml`**. All versions are fixed, so the lab does not change by itself.

```yaml
services:
  storage:
    image: chrislusf/seaweedfs:4.59
    command: ["mini", "-dir=/data"]
    environment:
      AWS_ACCESS_KEY_ID: ${S3_ACCESS_KEY:?set in .env}
      AWS_SECRET_ACCESS_KEY: ${S3_SECRET_KEY:?set in .env}
      S3_TABLE_BUCKET: warehouse        # creates an Iceberg table bucket
    ports: ["127.0.0.1:8333:8333"]      # S3 API, reachable from this computer only
    volumes: ["storage:/data"]
    healthcheck:
      test: ["CMD-SHELL", "curl -s -o /dev/null http://localhost:8333/"]
      interval: 5s
      retries: 20

  trino:
    image: trinodb/trino:484
    mem_limit: 3g                       # Trino takes 80% of what it can see
    environment:
      S3_ACCESS_KEY: ${S3_ACCESS_KEY}
      S3_SECRET_KEY: ${S3_SECRET_KEY}
    ports: ["127.0.0.1:8080:8080"]
    volumes: ["./trino/lake.properties:/etc/trino/catalog/lake.properties:ro"]
    depends_on:
      storage: {condition: service_healthy}

  postgres:
    image: postgres:17
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: ${PG_PASSWORD:?set in .env}
      POSTGRES_DB: airflow
    volumes: ["pg:/var/lib/postgresql/data"]
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 5s
      retries: 20

  airflow:
    build: ./airflow
    command: standalone                 # all Airflow parts in one container: lab only
    environment:
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg://airflow:${PG_PASSWORD}@postgres/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
      AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS: "true"   # no login: lab only
      AIRFLOW_CONN_TRINO: '{"conn_type":"trino","host":"trino","port":8080,"login":"airflow","extra":{"catalog":"lake"}}'
    ports: ["127.0.0.1:8081:8080"]
    volumes: ["./dags:/opt/airflow/dags:ro"]
    depends_on:
      postgres: {condition: service_healthy}
      trino: {condition: service_healthy}

volumes:
  storage:
  pg:
```

Inside Compose, containers find each other by service name: `trino`, `storage`, `postgres`. `localhost` inside a container means the container itself.

**`airflow/Dockerfile`** adds the Trino package. Naming the Airflow version stops pip from changing it.

```dockerfile
FROM apache/airflow:3.4.1
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-trino
```

**`trino/lake.properties`** creates a catalog called `lake`, after the file name. `${ENV:...}` reads a value from the container's environment.

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://storage:8181
iceberg.rest-catalog.warehouse=s3://warehouse
iceberg.rest-catalog.security=SIGV4
fs.s3.enabled=true
s3.endpoint=http://storage:8333
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:S3_ACCESS_KEY}
s3.aws-secret-key=${ENV:S3_SECRET_KEY}
```

`s3.path-style-access` puts the bucket name in the path and not in the host name. Most self-hosted stores need it. The region is not real here, but requests are signed with it, so it must be set.

Start and test:

```bash
docker compose up -d --build
docker compose ps
docker compose exec trino trino --execute "SHOW CATALOGS"
```

> **Note:** These files follow the current documentation of each product. They were checked for valid syntax but not started on a machine while writing this lesson. If a container stops, `docker compose logs <service>` gives the reason.

## Load a day, safe to repeat

Trino's image contains a sample catalog, `tpch`, with generated orders. We use it as the source system. Create the target first:

```sql
CREATE SCHEMA IF NOT EXISTS lake.sales;

CREATE TABLE IF NOT EXISTS lake.sales.orders (
  order_id    BIGINT,
  customer_id BIGINT,
  status      VARCHAR,
  amount      DECIMAL(12,2),
  order_date  DATE
) WITH (partitioning = ARRAY['month(order_date)']);
```

Iceberg calls this a **hidden partition**: the table is divided by month, but people only filter on `order_date`.

Now the DAG in `dags/load_orders_day.py`:

```python
from datetime import timedelta

from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.sdk import DAG, Param

SOURCE = "tpch.tiny.orders"
TARGET = "lake.sales.orders"

with DAG(
    dag_id="load_orders_day",
    schedule=None,                       # started by hand in this lab
    params={"day": Param("1996-01-02", type="string", format="date")},
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    max_active_runs=1,
):
    merge = SQLExecuteQueryOperator(
        task_id="merge_day",
        conn_id="trino",
        sql=f"""
        MERGE INTO {TARGET} t
        USING (
            SELECT orderkey, custkey, orderstatus,
                   CAST(totalprice AS DECIMAL(12,2)) AS amount, orderdate
            FROM {SOURCE}
            WHERE orderdate = DATE '{{{{ params.day }}}}'
        ) s
        ON t.order_id = s.orderkey
        WHEN MATCHED THEN UPDATE
            SET customer_id = s.custkey, status = s.orderstatus,
                amount = s.amount, order_date = s.orderdate
        WHEN NOT MATCHED THEN INSERT (order_id, customer_id, status, amount, order_date)
            VALUES (s.orderkey, s.custkey, s.orderstatus, s.amount, s.orderdate)
        """,
    )

    check = SQLCheckOperator(
        task_id="check_day",
        conn_id="trino",
        sql=f"""
        SELECT
          (SELECT count(*) FROM {TARGET} WHERE order_date = DATE '{{{{ params.day }}}}') > 0,
          (SELECT count(*) FROM {TARGET} WHERE order_date = DATE '{{{{ params.day }}}}')
            = (SELECT count(*) FROM {SOURCE} WHERE orderdate = DATE '{{{{ params.day }}}}')
        """,
    )

    merge >> check
```

`SQLCheckOperator` fails if any value in the first row is false, zero or empty. Run it twice for the same day:

```bash
docker compose exec airflow airflow dags unpause load_orders_day
docker compose exec airflow airflow dags trigger load_orders_day --conf '{"day": "1996-01-02"}'
docker compose exec trino trino --execute \
  "SELECT order_date, count(*), sum(amount) FROM lake.sales.orders GROUP BY 1"
```

The numbers must be the same after the second run. That is the reason for `MERGE` by key. A plain `INSERT` would double the day.

```steps
{"title":"What if it fails halfway?","steps":[{"title":"Workers write data files","text":"New Parquet files appear in storage. No reader sees them, because no metadata mentions them."},{"title":"Trino crashes here","text":"The files are left over (**orphan files**). The table is unchanged. Airflow marks the task as failed and tries again."},{"title":"The retry commits","text":"The catalog changes its pointer to the new metadata in one step. Now readers see the full day."},{"title":"Cleaning up later","text":"Remove old versions and orphan files on a schedule. Both refuse periods under 7 days by default, to protect running queries.","code":"ALTER TABLE lake.sales.orders EXECUTE optimize;\nALTER TABLE lake.sales.orders EXECUTE expire_snapshots(retention_threshold => '7d');\nALTER TABLE lake.sales.orders EXECUTE remove_orphan_files(retention_threshold => '7d');"}]}
```

## In production

The lab runs on one computer. A real system needs much more, and this is the true price of self-hosting.

- **Storage:** several servers, protection against lost disks and servers, and a copy in another building. Protection against broken disks does not protect against a wrong delete.
- **Trino:** one coordinator plus workers. The coordinator is a single point of failure, so plan a fast restart. Set **resource groups** so one analyst cannot use all memory.
- **Airflow:** never `standalone`. Run the scheduler, API server and DAG processor separately, with a Celery or Kubernetes executor, a real login, and a backed-up PostgreSQL.
- **Security:** TLS everywhere, company login for Trino and Airflow, storage keys per service with only the needed rights, and secrets in a vault. This lab has none of that.
- **Upgrades:** each part has its own release rhythm. Read the notes: Trino, for example, removed the old `hive.s3.*` settings in favour of `fs.s3.enabled` and `s3.*`.
- **People:** somebody must be on call for four systems. If nobody can be, a managed service or a supported product may cost less in the end.

> **Interview:** "Why Trino on Iceberg and not just PostgreSQL?" For a few hundred gigabytes, PostgreSQL may well be the better answer. This stack pays off when data is large, several engines share it, or compute must grow separately from storage.

## Common mistakes

- **Using `localhost` between containers.** Symptom: connection refused. Fix: use the service name, such as `http://storage:8333`.
- **Images tagged `latest`.** Symptom: the stack breaks after a restart. Fix: fix the version and upgrade on purpose.
- **Moving data through Airflow.** Symptom: workers run out of memory. Fix: let Trino or Spark move data; Airflow only starts them.
- **Copying old Trino settings.** Symptom: "Configuration property was not used" and no start. Fix: use the documentation for your version.
- **Never running maintenance.** Symptom: storage grows and queries slow down while row counts stay the same. Fix: schedule `optimize` and `expire_snapshots`.
- **Deleting files in the bucket by hand.** Symptom: queries fail with missing files. Fix: change Iceberg tables only through an engine.

## Practice

```exercise
{"task":"An order was deleted in the source after you loaded its day. Rerunning the DAG does not remove it from the lake. Why? Change the load so a rerun makes the day exactly equal to the source.","hint":"What does MERGE do with target rows that have no match in the source? Can you do it so that readers never see an empty day?","solution":"MERGE as written only updates and inserts. Rows that exist only in the target are left alone, and the count check then fails.\n\nOption 1: delete them before the MERGE:\nDELETE FROM lake.sales.orders\nWHERE order_date = DATE '1996-01-02'\n  AND order_id NOT IN (SELECT orderkey FROM tpch.tiny.orders\n                       WHERE orderdate = DATE '1996-01-02');\n\nThe DELETE and the MERGE are two commits, but readers never see an empty day: first the extra rows go, then changes arrive.\n\nOption 2: DELETE the whole day, then INSERT it. Simpler, but between the two commits the day is empty.\n\nBefore either one, check that the source really has rows for that day. An empty source would delete everything.","lang":"sql"}
```

```exercise
{"task":"Analysts report: Trino lists the table, but SELECT fails with an error about access to S3. Give the order of your checks.","hint":"Which part answered the first request, and which part answers the second?","solution":"Listing tables needs only the catalog, so the catalog connection works. Reading needs storage.\n1. Read the full error: docker compose logs trino. Is it 403 (rights), 404 (missing) or a timeout (network)?\n2. For 403: keys, the region used for signing, the clock on the server, and the rights of this key on this bucket.\n3. For 404 or an unknown host: s3.endpoint and s3.path-style-access.\n4. For a timeout: test from inside the Trino container: docker compose exec trino curl -s -o /dev/null -w '%{http_code}' http://storage:8333/\n5. In a cluster, repeat this from a worker. The coordinator may have access when the workers do not.","lang":"text"}
```

## Check yourself

```quiz
[{"q":"What is the state of the open-source MinIO project at the end of 2026?","options":["Active, with monthly releases","Its GitHub repository is archived and no longer maintained","It was renamed to SeaweedFS"],"answer":1,"why":"MinIO now offers AIStor under its own licence. SeaweedFS is an independent project."},{"q":"What makes an Iceberg commit safe for readers?","options":["The catalog switches to new metadata in one step","Trino locks the bucket during a write","Airflow pauses other DAGs"],"answer":0,"why":"Readers follow the current pointer, so they see the version before or after. Files without a commit are invisible."},{"q":"Where does Trino keep the table data?","options":["In the coordinator's memory","In PostgreSQL","Nowhere itself: data stays in object storage"],"answer":2,"why":"Trino is only an engine. PostgreSQL in this stack belongs to Airflow."},{"q":"Why does the DAG use MERGE and not INSERT?","options":["MERGE is always faster","A retry or rerun does not create duplicates","Iceberg does not support INSERT"],"answer":1,"why":"MERGE matches on order_id, so a repeated run updates the same rows. INSERT works in Iceberg but would add them again, and is usually cheaper."},{"q":"A container uses http://localhost:8333 to reach the storage container. What happens?","options":["It works, because Compose shares localhost","It works only if the port is published","It fails, because localhost is the calling container itself"],"answer":2,"why":"Each container has its own localhost. Publishing a port helps your computer, not other containers. Use the service name."}]
```

```cards
[{"q":"S3-compatible","a":"Storage that answers the same API as Amazon S3, so S3 tools work with another address. Rarely complete."},{"q":"Trino coordinator and workers","a":"The coordinator plans queries, the workers read and process data."},{"q":"Iceberg catalog","a":"Keeps the pointer to the current metadata of each table and changes it in one step."},{"q":"Path-style access","a":"The bucket name is in the URL path and not in the host name. Needed by most self-hosted stores."},{"q":"Hidden partition","a":"Iceberg divides the table by a rule such as month(order_date). Users filter on the normal column."},{"q":"Orphan files","a":"Data files from failed writes that no table version uses. Removed with remove_orphan_files."},{"q":"airflow standalone","a":"All Airflow parts in one process group. For learning, not for production."},{"q":"MinIO today","a":"Open-source repository archived. The company offers AIStor instead."}]
```

## Sources

- [MinIO repository and its maintenance notice](https://github.com/minio/minio)
- [SeaweedFS: Trino and Iceberg](https://github.com/seaweedfs/seaweedfs/wiki/Trino-Iceberg-Integration)
- [Trino: Iceberg connector](https://trino.io/docs/current/connector/iceberg.html)
- [Trino: S3 file system](https://trino.io/docs/current/object-storage/file-system-s3.html)
- [Airflow: production deployment](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/production-deployment.html)
- [Airflow: building a custom image](https://airflow.apache.org/docs/docker-stack/build.html)
