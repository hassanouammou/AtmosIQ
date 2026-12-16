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

Les modules ont des environnements Docker Compose distincts. Le DAG Airflow
décrit le parcours quotidien et appelle les jobs Spark et le chargement
PostgreSQL; une exécution réelle dépend toutefois des services, chemins et
connecteurs disponibles dans l'environnement de déploiement.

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
- Pour les traitements Spark, les paramètres, les limites et les tests,
  consultez le [guide Data Processing](./GUIDE_PEDAGOGIQUE.md) et le
  [README détaillé du module](./README_DATA_PROCESSING.md).
- Pour Airflow et Grafana, consultez le
  [guide Orchestration](./orchestration/README.md).

Les exécutions manuelles peuvent écrire leurs résultats sous
`gold/data_processing`, séparément des agrégats Storage `gold/meteo`. Le DAG
écrit les sorties destinées au chargeur PostgreSQL sous
`s3a://silver/quality/`. Vérifiez les connecteurs Spark, Hudi, Kafka et
S3A/MinIO de l’environnement avant d'exécuter ces traitements.

### Source Data Processing : Bronze pour la qualité, Silver pour la prévision

Le job qualité lit **Bronze** afin d'annoter aussi les événements invalides
avant leur filtrage par Storage. La prévision lit **Silver**, qui contient les
mesures déjà validées. Le DAG applique ces deux choix et écrit les sorties
Data Processing sous `s3a://silver/quality/`, chemin attendu par le chargeur
PostgreSQL. Silver reste filtrée : elle ne remplace donc pas Bronze pour
l'audit des rejets, et le modèle doit encore confirmer qu'il a assez de paires
pour s'entraîner.

Le code source du simulateur peut envoyer le timestamp sous `ts`; le job
Storage courant accepte `ts` ou `timestamp` et écrit un champ `timestamp`
normalisé dans Silver. La version réellement déployée doit conserver ce
contrat.

## Structure du dépôt

```text
ingestion/          Sources météo, MQTT et passerelle Kafka
data-storage/       Consommation Kafka, MinIO et jobs Spark/Hudi
data_processing/    Qualité, analyses, streaming et prévision
orchestration/      DAG Airflow, PostgreSQL et configuration Grafana
README_DATA_PROCESSING.md
GUIDE_PEDAGOGIQUE.md
QUESTIONS_SOUTENANCE.md
QUESTIONS_SOUTENANCE_EQUIPE.md
QUESTIONS_SOUTENANCE_EQUIPE.md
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
Ce traitement batch lit le dataset directement ; les résultats Airflow, Grafana
et MLlib présentés ci-dessous proviennent de leur jeu de démonstration distinct.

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

### Orchestration Airflow
Le DAG `meteo_daily` (@daily) définit sept tâches en chaîne : vérification de
Bronze, Bronze→Silver, Silver→Gold, qualité/statistiques depuis Bronze,
prévision depuis Silver, chargement PostgreSQL et création des vues. Vérifier
les logs Airflow et les données PostgreSQL après chaque changement de source ou
de schéma; la présence du DAG ne garantit pas à elle seule une exécution
réussie dans tous les environnements.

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
> Vérifier leur provenance et le nombre d'exemples de test avant de les
> présenter : le CSV de cinq lignes fourni ne suffit pas à produire ces scores
> avec les seuils actuels de `temperature_forecast.py`.
