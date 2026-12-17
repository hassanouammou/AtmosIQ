# AtmosIQ

AtmosIQ est une plateforme Big Data dédiée à la collecte et à l’analyse de
mesures météorologiques. Le projet réunit l’ingestion de données par MQTT et
Kafka, leur stockage avec MinIO et Apache Hudi, des traitements Spark pour la
qualité et les agrégations, ainsi que des composants d’orchestration et de
visualisation.

## Vue d’ensemble

Le parcours visé pour les données est le suivant :

1. Un simulateur rejoue des mesures météo réelles ou synthétiques et les publie
   sur MQTT.
2. Une passerelle relaie les messages vers le topic Kafka `meteo`.
3. Le module Storage archive les messages bruts dans MinIO (zone **Bronze**),
   puis utilise Spark et Hudi pour produire des données validées (**Silver**)
   et des agrégats (**Gold**).
4. Le module Data Processing analyse les données Bronze ou Silver : contrôles
   qualité, détection d’anomalies, statistiques et prévision de température.
   Son traitement streaming surveille également les messages Kafka.
5. Airflow, PostgreSQL et Grafana fournissent les composants d’orchestration et
   de visualisation.

Les modules sont développés séparément. Le DAG quotidien traite le flux partagé
Bronze/Silver ; le DAG manuel `meteo_replay` est configuré pour publier un rejeu
Kafka identifié dans PostgreSQL et Grafana. L'exécution de ce nouveau DAG et le
rejeu complet de 2,3 millions de mesures par Kafka restent à valider de bout en bout.

## Modules

| Module | Rôle |
|---|---|
| [Ingestion MQTT](./ingestion/mqtt/) | Rejeu ou simulation de mesures météo et publication via Mosquitto. |
| [Passerelle MQTT-Kafka](./ingestion/bridge.py) | Transmission des messages MQTT vers Kafka. |
| [Data Storage](./data-storage/) | Stockage Bronze dans MinIO, validation et agrégations avec Spark/Hudi. |
| [Data Processing](./data_processing/) | Contrôles qualité, anomalies, statistiques batch/streaming et prévision MLlib. |
| [Orchestration et dashboard](./orchestration/) | Composants Airflow, PostgreSQL et Grafana. |

## Technologies

- Python et PySpark
- MQTT / Mosquitto et Apache Kafka
- MinIO, stockage compatible S3
- Apache Spark et Apache Hudi
- Apache Airflow, PostgreSQL et Grafana
- Docker Compose pour les environnements de chaque module

## Démarrage

Les modules ont leurs propres fichiers Docker Compose et leurs prérequis.
Lancez uniquement les services nécessaires au scénario voulu et suivez la
documentation du module. Il n’y a pas de commande Compose unique qui démarre
et configure tout le pipeline de bout en bout.

- Pour le simulateur et le rejeu MQTT, consultez le
  [guide Ingestion](./ingestion/mqtt/README.md).
- Pour importer le dataset complet, lancer MinIO/Spark et consulter les résultats,
  consultez le [guide Data Storage](./data-storage/README.md).
- Pour les traitements Spark, consultez les scripts et tests du dossier
  [Data Processing](./data_processing/).
- Pour Airflow et Grafana, consultez le
  [guide Orchestration](./orchestration/README.md).

Les sorties de qualité et de prévision du DAG quotidien sont écrites sous
`silver/quality/`. Le DAG `meteo_replay` les isole sous
`silver/quality/replays/<replay_id>/` et lit les chemins Bronze, Silver et Gold
du même rejeu.

## Structure du dépôt

```text
ingestion/          Sources météo, MQTT et passerelle Kafka
data-storage/       Consommation Kafka, MinIO et jobs Spark/Hudi
data_processing/    Qualité, analyses, streaming et prévision
orchestration/      DAG Airflow, PostgreSQL et configuration Grafana
```

Le petit jeu CSV fourni sert aux démonstrations et aux tests; il ne représente
pas un historique suffisant pour évaluer la qualité d’un modèle de prévision.

## Résultats

### Data Storage — dataset Intel Berkeley

Le module [`data-storage/`](./data-storage/README.md) archive les données dans
**MinIO**, les valide avec **Spark** et organise les tables avec **Apache Hudi**.
Il accepte les messages Kafka et permet aussi de traiter directement le dataset
Intel Berkeley complet, fourni dans `ingestion/mqtt/data/data.txt.gz`.

```text
Dataset décompressé → Bronze → Silver → Gold → Exports CSV et JSON
```

Résultats vérifiés du traitement complet du dataset :

| Couche | Résultat |
|---|---|
| Bronze | 2 313 156 mesures lisibles archivées en 232 lots, avec le fichier source complet. |
| Silver | 1 903 158 mesures validées enregistrées dans une table Hudi. |
| Gold | Statistiques pour 58 identifiants : température moyenne, humidité moyenne et nombre de mesures. |

Les contrôles Silver rejettent 409 998 mesures. Les lignes rejetées ou illisibles
restent conservées dans Bronze. Les 58 identifiants incluent 5 valeurs absentes
du référentiel des capteurs, signalées dans le rapport.

Consulter les [statistiques CSV](./data-storage/results/station_statistics.csv)
et le [rapport de traitement](./data-storage/results/processing_report.json).
Ce traitement batch lit le dataset directement. Il est distinct du rejeu Kafka ;
les captures du dashboard et les métriques MLlib ci-dessous proviennent encore
du jeu de démonstration.

**Bronze — fichier source, lots de mesures et manifeste d'import.**

![Dataset Intel Berkeley archivé dans Bronze](./data-storage/docs/screenshots/bronze-dataset.png)

**Silver — table Apache Hudi contenant les mesures validées.**

![Table Silver et métadonnées Hudi dans MinIO](./data-storage/docs/screenshots/silver-hudi.png)

**Gold — statistiques et rapport téléchargeables dans MinIO.**

![Exports CSV et JSON des résultats Gold](./data-storage/docs/screenshots/gold-reports.png)

Pour afficher les résultats exportés depuis la racine du dépôt :

```powershell
.\data-storage\storage.ps1 results
```

Un flux utilisant le dataset comme source est aussi disponible :

```powershell
.\data-storage\storage.ps1 kafka -MaxRows 1000 -Rate 100
.\data-storage\storage.ps1 kafka-results
```

Il relie **dataset Intel → MQTT → Kafka → MinIO Bronze → Silver/Gold**.
La validation sur 1 000 mesures réelles a produit **999 mesures Silver et 1 rejet**,
avec contrôle des contenus transportés et des offsets Kafka.
Le [rapport du rejeu](./data-storage/results/kafka/processing_report.json) et les
[instructions du flux](./data-storage/README.md#recevoir-un-flux-kafka) permettent
de reproduire cette exécution. Ce rejeu de 1 000 mesures est distinct du parcours
complet déjà stocké en batch. Pour envoyer les résultats Data Processing du
dataset complet vers PostgreSQL/Grafana sans rejouer 2,3 millions de messages
Kafka, lancer le DAG manuel `meteo_full_dataset`, décrit dans le
[guide Orchestration](./orchestration/README.md#afficher-le-dataset-complet).
Son exécution Airflow reste à valider.

### Orchestration Airflow
Le DAG `meteo_daily` (@daily) traite le flux partagé Bronze/Silver. Le DAG manuel
`meteo_replay` est prévu pour traiter un `replay_id` produit par le rejeu Kafka.
Le DAG manuel `meteo_full_dataset` utilise les tables batch complètes et peut
charger les statistiques, prévisions et vues Grafana du dataset Intel Berkeley.
Ces nouveaux DAGs n'ont pas encore été exécutés de bout en bout ; les captures
ci-dessous montrent les données du dashboard de démonstration.

![Airflow DAG meteo_daily](docs/screenshots/airflow_dag_graph.png)

### Dashboard Grafana
3 stations suivies, 4 mesures, aucune anomalie détectée, température moyenne de 19,4 °C.

![Dashboard Grafana - vue d'ensemble](docs/screenshots/grafana_dashboard_top.png)
![Dashboard Grafana - qualité et métriques MLlib](docs/screenshots/grafana_dashboard_bottom.png)

### Métriques du modèle de prévision (MLlib)

| Métrique | Modèle | Baseline |
|----------|--------|----------|
| MAE      | 0,417  | 0,636    |
| RMSE     | 0,525  | 0,861    |
| R²       | 0,941  | -        |

> Ces valeurs sont calculées sur le petit jeu de démonstration (4 mesures) : elles illustrent le fonctionnement du pipeline mais ne sont pas représentatives.
