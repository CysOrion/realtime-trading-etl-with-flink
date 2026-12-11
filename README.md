# Real-Time Trading ETL with Flink SQL

This repo demostrates a real-time etl pipeline that captures PostgreSQL changes with Debezium and Kafka, then uses Flink SQL to build a trade fact table and calculate bid and ask price bars from synthetic trading data.

```mermaid
flowchart LR
    generator[Mock Data Generator] --> source[(source_db)]
    source -->|WAL changes| debezium
    subgraph cdc[Change Data Capture]
        debezium[Debezium] --> kafka[Kafka]
    end
    kafka -->|CDC events| flink[Flink SQL]
    flink -->|JDBC| warehouse[(warehouse_db)]
```


## Streamlit Demo App
Use the streamlit app to see the visual presentation of the source tables and pipeline results.

**Source DB Tables**
![alt text](./doc/images/source_db_page.png)


## Pipelines

**Trade fact table**

[`fct_trade.sql`](flink/pipelines/fct_trade.sql) uses stateful joins to combine deal, order, and position changes from simulated trades. It produces one row per matched deal so you can query all three together from a single table.

![Trade fact table](./doc/images/fct_trade.png)

**Event-time tick price bars**

[`mart_tick_price.sql`](flink/pipelines/mart_tick_price.sql) uses 5- and 10-second event-time tumbling windows with a two-second watermark. For each symbol and window, it computes open, high, low, and close (OHLC) for both bid and ask, along with spread statistics and tick count. Streamlit displays bid candlesticks and spread statistics.

![Streamlit Warehouse DB page](./doc/images/tick_prices.png)



## Run the Demo

From the repository root, download the Flink dependencies into `flink/lib/`.

```bash
wget -P flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar
wget -P flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/2.2.1/flink-sql-avro-confluent-registry-2.2.1.jar
wget -P flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc-core/4.1.0-2.2/flink-connector-jdbc-core-4.1.0-2.2.jar
wget -P flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc-postgres/4.1.0-2.2/flink-connector-jdbc-postgres-4.1.0-2.2.jar
wget -P flink/lib/ https://repo.maven.apache.org/maven2/io/openlineage/openlineage-sql-java/1.55.0/openlineage-sql-java-1.55.0.jar
wget -P flink/lib/ https://repo.maven.apache.org/maven2/io/openlineage/openlineage-java/1.55.0/openlineage-java-1.55.0.jar
wget -P flink/lib/ https://jdbc.postgresql.org/download/postgresql-42.7.15.jar
```

Use the checked-in `.env` for the default Compose setup. If you change the local PostgreSQL connection settings, update `SOURCE_DB_URL` and `WAREHOUSE_DB_URL` in that file.

Start the services.

```bash
docker compose up -d
```

Before starting the generator, check that PostgreSQL is accepting TCP connections and that the Debezium connector and its task both report `RUNNING`. If either service is still starting, retry the checks.

```bash
docker compose exec -T pg pg_isready -h 127.0.0.1 -U postgres
curl -fsS http://127.0.0.1:8083/connectors/dbz/status
```

Install the Python dependencies and start the data generator. Leave it running while you explore the demo.

```bash
python -m venv venv
venv/bin/pip install -r requirements.txt
venv/bin/python data_generator.py
```

In a second terminal at the repository root, submit the Flink pipelines.

```bash
docker compose run --rm sql-client sql-client.sh -f /mnt/pipelines/fct_trade.sql
docker compose run --rm sql-client sql-client.sh -f /mnt/pipelines/mart_tick_price.sql
```

Check the submitted jobs in the Flink Web UI: `http://localhost:8081`
![Trade fact table job graph](./doc/images/flink_fct_trade.png)


Start the Streamlit app.

```bash
venv/bin/python -m streamlit run visualization.py
```

### Walk through the results

1. In **Source DB**, pick a `position_id` and use it to find the related orders and deals.
2. In **Warehouse DB**, filter `fct_trade` by the same `position_id` and match the rows to the source by `deal_id`.
3. In **Warehouse DB → Tick Price**, choose a symbol and compare its 5-second and 10-second bid candles and spreads.
