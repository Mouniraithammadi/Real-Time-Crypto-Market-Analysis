# Part 2 : Storage — Apache Hudi Lakehouse

Documentation de la couche de stockage **Bronze / Silver / Gold** basée sur **Apache Hudi 0.14.1** et **Spark 3.4.1**.

## 1. Prérequis & Environnement local (`.venv`)

Pour l'autocomplétion IDE et le développement local :

```bash
python -m venv .venv
# Linux / macOS
source .venv/bin/activate
# Windows (PowerShell)
.venv\Scripts\Activate.ps1

pip install -r spark/requirements.txt
```

## 2. Démarrer l'infrastructure Docker

Le `docker-compose.yml` fournit `zookeeper`, `kafka` (`kafka:29092` en interne, `localhost:9092` sur l'hôte) et `spark` (`apache/spark:3.4.1`) avec le cache Ivy persistant (`spark-ivy2:/root/.ivy2`).

```bash
docker compose up -d
```

## 3. Exécuter les tests Hudi (`tests/test_hudi_storage.py`)

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \
  tests/test_hudi_storage.py
```

## 4. Lancer les jobs de stockage

### Bronze (`COPY_ON_WRITE`, `insert`)
```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  spark/bronze_job.py
```

### Silver (`MERGE_ON_READ`, `upsert`, compaction inline désactivée)
```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  spark/silver_job.py
```

### Gold (initialisation des tables `indicators` et `alerts`)
```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.4-bundle_2.12:0.14.1 \
  spark/gold_schema.py
```
