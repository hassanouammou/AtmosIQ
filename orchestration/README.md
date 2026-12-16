# Orchestration & Dashboard (Airflow + Grafana)

| Service    | URL                    | Identifiants   |
|------------|------------------------|----------------|
| Airflow    | http://localhost:8081  | admin / admin  |
| Grafana    | http://localhost:3000  | admin / admin  |
| PostgreSQL | localhost:5432         | atmos / atmos (base `meteo`) |

## Lancer
    cd orchestration
    docker compose up -d

Premier demarrage : attendre 1 a 2 minutes qu'Airflow soit pret.

## Donnees fictives (pour construire le dashboard)
    docker exec atmos-postgres psql -U atmos -d meteo -f /sql/seed_fake.sql

## Contenu
- `dags/meteo_daily.py` : DAG quotidien — Bronze -> Silver -> Gold, qualite
  depuis Bronze, prevision depuis Silver, chargement PostgreSQL et vues.
- `spark_jobs/load_postgres.py` : charge les sorties Parquet Data Processing
  et les tables Gold dans PostgreSQL.
- `sql/views_real.sql` : expose les vues PostgreSQL lues par Grafana.
- `sql/init.sql` : schema initial PostgreSQL.
- `sql/seed_fake.sql` : donnees de test
- `grafana/provisioning/` : source de donnees Grafana (Postgres)

Le DAG ecrit les sorties Data Processing sous `s3a://silver/quality/`.
Le conteneur Spark doit pouvoir joindre MinIO, Kafka, PostgreSQL et le socket
Docker utilise par Airflow. Verifier les logs Airflow et les tables PostgreSQL
pour confirmer une execution complete; les donnees de `seed_fake.sql` sont
uniquement des donnees de demonstration.

## Arreter
    docker compose down        # garde les donnees
    docker compose down -v     # supprime aussi les volumes