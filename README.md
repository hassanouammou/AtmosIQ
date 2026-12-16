# AtmosIQ — Data Processing

## Périmètre

Cette branche contient les traitements PySpark qui complètent le pipeline
existant. Elle ne modifie ni l'ingestion MQTT/Kafka, ni les jobs Hudi Bronze →
Silver → Gold du membre Data Storage, ni les DAG Airflow et le dashboard.

Les scripts de traitement peuvent lire le CSV fourni pour une démonstration
locale, les messages JSON de Bronze pour contrôler les données avant filtrage,
ou la table Hudi Silver pour analyser les mesures validées. Les résultats
produits par cette branche sont écrits séparément sous `gold/data_processing`
si MinIO est utilisé; ils ne remplacent pas `gold/meteo`.

## Audit de l'existant

- La branche `data-processing` avait un seul script batch qui filtrait les
  températures, l'humidité et la pression, puis calculait des moyennes par
  station. Son CSV d'exemple contient cinq lignes, dont des valeurs manquantes
  et hors limites.
- La branche `data-storage` fournit `kafka_to_minio.py`,
  `spark_to_hudi.py` et `spark_gold.py`. Les deux derniers déclarent Spark
  3.5.x et Hudi 1.0.2 dans leur documentation. Les scripts écrivent une table
  Silver et une agrégation Gold par station; la compose Storage ne lance que
  MinIO, donc Spark doit être fourni séparément.
- La validation Storage élimine certaines mesures hors limites de Silver sans
  enregistrer leurs motifs. Lire Silver seul ne permet donc pas de reconstituer
  ces anomalies; le job de qualité doit lire Bronze. Pour la prévision, Silver
  est préférable car Storage a déjà filtré les mesures et écrit une table
  Hudi; le job de prévision filtre lui aussi les valeurs de base.
- Le simulateur publie `ts`, tandis que le script Bronze→Silver sélectionne
  `timestamp`. Le JSON de test Storage, lui, utilise `timestamp`. Le traitement
  de cette branche accepte les deux noms, mais la compatibilité complète exige
  que l'équipe aligne le schéma à la frontière Bronze→Silver.
- L'ingestion publie sur le topic Kafka `meteo` (Kafka 3.8.0 dans la compose
  d'ingestion). Le DAG Airflow et le chargement PostgreSQL sont des
  placeholders; leurs tables de dashboard ne correspondent pas encore aux
  sorties réellement disponibles. Aucun pipeline Spark Structured Streaming
  n'était présent.
- Les Compose ingestion, storage et orchestration sont séparés; aucun Compose
  global Spark n'est livré. La compose orchestration publie Airflow sur le
  port hôte 8081, alors que son README annonce 8080; ce point reste à vérifier
  avec le propriétaire de cette branche.

## Fichiers

| Fichier | Rôle |
|---|---|
| `data_processing/common.py` | Session Spark, configuration S3A/MinIO, schémas explicites et lecteurs CSV/JSON/Hudi. |
| `data_processing/quality_and_processing.py` | Qualité, traçabilité, anomalies temporelles, statistiques SQL et indicateurs par station. |
| `data_processing/temperature_forecast.py` | Préparation des labels futurs, séparation temporelle, régression linéaire MLlib et métriques. |
| `data_processing/streaming_processing.py` | Détection continue des valeurs invalides sur Kafka; les mesures valides restent dans le pipeline Bronze existant. |
| `data_processing/sample_weather.csv` | Petit jeu de démonstration, insuffisant pour mesurer un modèle. |
| `data_processing/tests/test_processing.py` | Tests ciblés sur les contrôles, statistiques et labels de prévision. |
| `GUIDE_PEDAGOGIQUE.md` | Explication détaillée des traitements et de leurs limites. |
| `QUESTIONS_SOUTENANCE.md` | Questions/réponses et exercices de préparation. |
| `QUESTIONS_SOUTENANCE_EQUIPE.md` | Banque de questions transversales sur l'architecture de l'équipe. |

## Choix des sources pour Data Processing

Le code accepte `--source bronze` et `--source silver`; le défaut reste `csv`
pour préserver l'exemple local. Le choix dépend du résultat recherché :

- **Qualité et traçabilité des rejets : Bronze.** Cette source conserve les
  messages avant les filtres Storage, ce qui permet d'annoter les lignes
  invalides et de produire les métriques qualité.
- **Prévision : Silver de préférence.** Cette source contient les mesures
  validées par Storage et est lue comme une table Hudi. Le job exige toujours
  suffisamment de paires features/cible; Silver ne garantit pas à lui seul un
  historique suffisant.

Exemples pour un environnement Spark configuré avec les connecteurs et
variables MinIO nécessaires :

```powershell
spark-submit data_processing/quality_and_processing.py `
  --source bronze `
  --input s3a://bronze/meteo/ `
  --output-base s3a://gold/data_processing

spark-submit data_processing/temperature_forecast.py `
  --source silver `
  --input s3a://silver/meteo/ `
  --output-base s3a://gold/data_processing `
  --model-path s3a://gold/data_processing/temperature_model
```

Le premier job conserve les lignes rejetées dans ses résultats annotés; ses
statistiques météo sont calculées sur les lignes qu'il classe valides. Le
second job entraîne uniquement si le volume de paires et la taille du jeu de
test atteignent les seuils configurés. Il faut mesurer les volumes réels et
vérifier le statut produit avant d'annoncer des métriques.

Cette recommandation ne remplace pas l'alignement du schéma entre simulateur
(`ts`) et job Storage (`timestamp`), ni la mise à jour des commandes du DAG
Airflow par l'équipe responsable de l'orchestration.

## Prérequis et versions

- Python avec PySpark installé, un JDK compatible avec la version Spark retenue,
  et `spark-submit`.
- Le code suit l'API Spark 3.5.x documentée par Data Storage. Pour lire Hudi,
  ajoutez le bundle Spark 3.5/Scala 2.12 correspondant à Hudi 1.0.2 et les
  connecteurs Hadoop S3A compatibles avec le Hadoop embarqué dans votre Spark.
- Le job streaming requiert le connecteur Kafka `spark-sql-kafka-0-10` de la
  même version Spark. Le client Kafka de l'ingestion est Kafka 3.8.0.
- Les fichiers fournis ne déclarent pas de version précise de patch Spark,
  Hadoop, Scala ou Java et aucune image Spark/Hudi n'est livrée dans
  `storage/docker-compose.yml`. Il faut donc vérifier les versions de
  l'environnement Spark de l'équipe avant d'ajouter des coordonnées de
  dépendances à une image commune.

Si l'équipe confirme que son runtime est précisément Spark 3.5.5, un
environnement Python local peut installer le client correspondant ainsi :

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install pyspark==3.5.5
```

Sinon, remplacez `3.5.5` par le patch exact du runtime Spark, ou utilisez
l'environnement Spark déjà installé. Cette commande n'installe ni le bundle
Hudi, ni le connecteur Kafka, ni le connecteur Hadoop S3A nécessaires aux jobs
qui utilisent ces services.

Pour un essai local du CSV, aucun accès MinIO ni bundle Hudi/Kafka n'est requis:

```powershell
spark-submit --master "local[*]" data_processing/quality_and_processing.py `
  --source csv `
  --input data_processing/sample_weather.csv `
  --output-base output/data_processing
```

Le dossier de sortie sera créé par Spark. Les chemins de sortie batch sont
`quality_records`, `anomalies`, `quality_metrics`, `hourly_statistics` et
`station_statistics`, au format Parquet.

## Exécution avec MinIO/Hudi

Lancer les services de stockage selon le README Storage, puis configurer dans
la session PowerShell les variables MinIO requises. Ne mettez pas de vrais
identifiants dans les scripts ou dans les commits:

```powershell
$env:MINIO_ROOT_USER = "<utilisateur MinIO>"
$env:MINIO_ROOT_PASSWORD = "<mot de passe MinIO>"
$env:MINIO_ENDPOINT = "http://localhost:9000"
```

Sur une machine qui a Spark 3.5.x et les connecteurs compatibles configurés:

```powershell
spark-submit --master "local[*]" `
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2 `
  data_processing/quality_and_processing.py `
  --source bronze `
  --input s3a://bronze/meteo/ `
  --output-base s3a://gold/data_processing
```

La qualité doit être calculée depuis Bronze pour conserver les mesures
invalides et leurs motifs. Pour une analyse des seules mesures validées:

```powershell
spark-submit --master "local[*]" `
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2 `
  data_processing/quality_and_processing.py `
  --source silver `
  --input s3a://silver/meteo/ `
  --output-base s3a://gold/data_processing
```

Les coordonnées Maven ci-dessus sont un exemple à aligner sur le patch Spark,
la version Scala et Hadoop réellement installés. Ces bundles ne sont pas
configurés dans les Docker Compose actuels. `MINIO_ENDPOINT` doit désigner
l'adresse accessible depuis le processus Spark; dans un conteneur du réseau
Storage, utilisez le nom DNS du service MinIO plutôt que `localhost`.

## Prévision MLlib

La cible est la température de la prochaine observation valide de la même
station (un pas d'observation, par défaut), et non la température actuelle ni
un horizon fixe en minutes. Les features sont la température et l'humidité
courantes, l'heure encodée par sinus/cosinus et l'identifiant de station
encodé en catégorie. La séparation train/test est chronologique et fondée sur
l'instant de la cible. La référence est la dernière température observée.

```powershell
spark-submit --master "local[*]" `
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2 `
  data_processing/temperature_forecast.py `
  --source silver `
  --input s3a://silver/meteo/ `
  --output-base s3a://gold/data_processing `
  --model-path s3a://gold/data_processing/temperature_model
```

Le job exige au moins 10 paires features/cible (seuil configurable avec
`--minimum-examples`) et au moins deux exemples de test. En dessous, il écrit
un statut `insufficient_history` et **n'entraîne pas** de modèle. L'inspection
du CSV fourni compte 5 lignes, dont 2 respectent les contrôles de température,
d'humidité et de timestamp; elles appartiennent à deux stations, donc il y a
0 paire de prévision. Il s'agit d'un décompte du fichier source, pas d'un test
Spark exécuté. Aucun score MAE/RMSE/R² réel ne peut être annoncé sur ce jeu.
Quand l'historique sera suffisant, le job écrira `forecast_status` et
`forecast_metrics` en JSON, `forecast_predictions` en Parquet et le modèle
sauvegardé à `--model-path`.

## Structured Streaming Kafka

Le job streaming lit le topic `meteo` avec un groupe de consommateurs distinct
de `kafka_to_minio.py`. Il ne réécrit pas les données valides et ne remplace
pas Bronze : il ne publie que les messages avec erreurs de schéma/valeurs dans
un dossier JSON append-only. Les seuils de température et d'humidité sont
paramétrables.

```powershell
spark-submit --master "local[*]" `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 `
  data_processing/streaming_processing.py `
  --bootstrap-servers localhost:9094 `
  --topic meteo `
  --starting-offsets earliest `
  --output output/data_processing/streaming_anomalies `
  --checkpoint checkpoint/data_processing_streaming
```

Utilisez un chemin de checkpoint persistant en exploitation et ne le supprimez
pas lors d'un redémarrage normal. `localhost:9094` convient à un Spark lancé
sur l'hôte; depuis le réseau Docker d'ingestion, utilisez l'adresse interne
Kafka. Les variations brusques, valeurs figées et agrégations de qualité
nécessitent un historique par station; elles restent traitées par le job
batch plutôt que par une fenêtre streaming fragile.

## Seuils et paramètres

Les valeurs par défaut du job batch sont `-40..60 °C`, `0..100 %` d'humidité,
`870..1085 hPa` si la pression est fournie, un saut de température supérieur à
`15 °C` entre deux observations ordonnées, et cinq températures identiques
consécutives pour signaler une valeur potentiellement figée. Les arguments
`--min-temperature`, `--max-temperature`, `--min-humidity`, `--max-humidity`,
`--min-pressure`, `--max-pressure`, `--jump-threshold-c` et `--stuck-count`
permettent de les adapter.

Ces seuils sont des filtres génériques de projet, pas une calibration
scientifique applicable à toutes les stations. Un indicateur d'anomalie
signale une mesure à examiner; il ne prouve pas une panne matérielle. Une
station est seulement étiquetée `potentially_problematic` si elle a au moins
trois anomalies, ou au moins cinq mesures et une proportion d'anomalies d'au
moins 20 %.

## Tests

```powershell
python -m unittest discover -s data_processing/tests -v
```

Les tests nécessitent PySpark et une installation Java/Spark fonctionnelle.
Ils couvrent les valeurs hors limites, données manquantes, timestamps
incorrects, doublons, saut brusque, valeur figée, métriques par heure et
construction de la cible future. Vérifiez également le statut
`insufficient_history` sur le petit CSV avant d'interpréter la prévision.

## Intégration proposée (sans modifier les fichiers partagés)

1. Confirmer avec Data Storage que les événements Bronze exposent un champ
   temporel stable (`ts` ou `timestamp`) et le même nom dans Silver.
   `spark_to_hudi.py` doit sélectionner le champ réellement publié par le
   simulateur avant que la lecture Hudi soit validée de bout en bout.
2. Si la pression est nécessaire en aval, la conserver dans Silver: le job
   actuel du membre Storage ne la sélectionne pas.
3. La responsable Airflow peut appeler le job batch Bronze pour la qualité,
   puis le job Silver pour les statistiques, puis `temperature_forecast.py`
   après vérification de l'historique. Il reste à remplacer les placeholders
   du DAG et à charger les sorties dans PostgreSQL.
4. Les sorties Parquet/JSON de cette branche ne sont pas encore les tables
   PostgreSQL `gold_mesures_horaires`, `gold_previsions` et
   `gold_capteurs_statut` attendues par le SQL du dashboard. L'adaptation du
   schéma et le chargement PostgreSQL doivent être décidés avec l'équipe
   orchestration-dashboard.
5. Ne lancez pas à la fois un second pipeline de transformation Silver: le job
   batch ici lit Bronze uniquement pour créer la traçabilité qualité; la
   validation et l'écriture Hudi Silver restent à Data Storage.

## Limites actuelles

- Pas d'historique réel partagé suffisamment documenté pour démontrer des
  performances de prévision; le CSV d'exemple est volontairement trop petit.
- La table Hudi Silver existante ne conserve pas les mesures rejetées et omet
  la pression.
- Le détecteur streaming couvre les erreurs locales à chaque message; les
  doublons et comportements temporels sont évalués dans le batch.
- Aucun DAG, chargement PostgreSQL, dashboard ou Docker Compose Spark global
  n'est ajouté dans cette branche.
- Il faut tester les versions et les chemins sur le cluster/deployment de
  l'équipe avant l'intégration finale.
