# Guide pédagogique — Data Processing d'AtmosIQ

Ce guide décrit le code présent dans cette branche. Il distingue les éléments
qui existent déjà dans les branches de l'équipe des traitements ajoutés ici.
Les chemins de données, les noms de colonnes et les limites sont ceux observés
dans les scripts; les connexions Airflow/PostgreSQL restent à intégrer.

## 1. Le problème et le parcours des données

Une station envoie ses mesures météo sous forme de JSON. Le parcours prévu est :

1. Le simulateur produit température, humidité et autres champs.
2. MQTT transporte le message jusqu'à la passerelle d'ingestion.
3. La passerelle publie le message sur le topic Kafka `meteo`.
4. `kafka_to_minio.py` écrit le message JSON dans MinIO, zone **Bronze**.
5. `spark_to_hudi.py` lit Bronze, valide quelques champs et écrit une table
   Hudi **Silver**.
6. `spark_gold.py` lit Silver et calcule les moyennes et le nombre de mesures
   par station dans **Gold**.
7. Les jobs de cette branche analysent Bronze (pour conserver les rejets) ou
   Silver (pour les mesures validées) et créent des sorties analytiques
   distinctes.
8. Airflow et Grafana sont prévus dans une autre branche. Leur DAG contient
   actuellement des placeholders; PostgreSQL n'est pas alimenté par les jobs
   ici.

**Bronze** est la copie brute telle que reçue. On ne la corrige pas et on ne la
supprime pas : elle sert de trace et permet de refaire les traitements.
**Silver** contient une version structurée/validée, mais le job Storage actuel
filtre les données sans conserver les motifs de rejet. **Gold** contient des
indicateurs ou agrégats destinés à la consultation. Les résultats d'AtmosIQ
Data Processing sont écrits séparément sous `gold/data_processing` pour ne
pas écraser la table existante `gold/meteo`.

### Écart de schéma à connaître

Le simulateur décrit un timestamp nommé `ts`; l'échantillon du membre Storage
utilise `timestamp`, et `spark_to_hudi.py` sélectionne `timestamp`. Le lecteur
de cette branche accepte ces deux noms, mais il faut aligner le champ dans le
pipeline Bronze→Silver pour garantir la lecture de bout en bout. De même, le
job Storage ne sélectionne pas `pressure`, donc les statistiques de pression
ne sont pas disponibles depuis Silver.

## 2. Les technologies, simplement

### Python, PySpark et Spark

- **Python** est le langage qui décrit les instructions du programme.
- **PySpark** est l'API Python qui permet de construire les opérations.
- **Apache Spark** exécute ces opérations sur un moteur distribué, localement
  ou sur un cluster. PySpark ne signifie donc pas que le calcul est limité à
  une seule machine.

Spark est utilisé parce que l'architecture impose un traitement distribué et
des intégrations avec Kafka, S3A/MinIO et Hudi. Pandas est pratique pour de
petits tableaux en mémoire, mais ne remplace pas le moteur Spark prévu pour le
pipeline distribué.

### SparkSession, DataFrame, transformations et actions

Une `SparkSession` est le point d'entrée qui permet de lire des données et
d'exécuter Spark SQL. Un `DataFrame` est une table distribuée avec des colonnes
typées. `withColumn`, `filter` et `select` décrivent des transformations;
Spark les évalue souvent seulement lorsqu'une action comme `count`, `show` ou
`write` est demandée. Ce calcul différé permet au moteur d'optimiser le plan.

Une partition est un morceau des données traité par une tâche Spark. Les
partitions permettent le calcul parallèle; un `groupBy` ou une fenêtre peut
déplacer des données entre machines (shuffle), ce qui a un coût.

### Spark SQL et fenêtres

Un DataFrame peut être enregistré en vue temporaire avec
`createOrReplaceTempView`, puis interrogé en SQL. Les fonctions de fenêtre
calculent un résultat en relation avec des lignes voisines sans regrouper les
lignes en une seule. Le contrôle qualité utilise `lag` pour comparer une
mesure avec les précédentes de sa station. L'analyse horaire utilise aussi
`lag` pour comparer une heure avec la précédente heure observée.

### Batch et streaming

- **Batch** relit un ensemble de données et calcule un résultat fini. Le job
  qualité et les statistiques sont batch; ils utilisent l'historique pour
  trouver doublons, sauts et températures figées.
- **Structured Streaming** traite les nouveaux messages à mesure qu'ils
  arrivent et reprend grâce à un checkpoint. Le job de cette branche écrit
  dans un emplacement séparé seulement les messages ayant une anomalie
  physique simple. Il ne remplace pas le consommateur Kafka existant qui
  conserve Bronze.

## 3. Contrôles de qualité et anomalies

Les contrôles conservent chaque ligne en mémoire et ajoutent des indicateurs.
Les jobs écrivent les lignes annotées dans `quality_records`; ils ne
suppriment ni ne modifient les objets JSON bruts de Bronze.

| Indicateur | Règle par défaut | Interprétation et limite |
|---|---|---|
| `missing_station_id` | identifiant absent ou vide | Sans station, la mesure ne peut pas être attribuée. |
| `missing_timestamp` / `invalid_timestamp` | date absente ou non analysable | La date doit pouvoir être convertie en timestamp Spark. Les formats acceptés dépendent du parseur Spark. |
| `missing_temperature` / `invalid_temperature_type` | température absente ou non numérique | Une chaîne mal formée n'est pas assimilée à une valeur zéro. |
| `temperature_out_of_range` | hors de -40 à 60 °C | Seuil de projet à adapter aux lieux et capteurs réels. |
| `missing_humidity` / `invalid_humidity_type` / `humidity_out_of_range` | humidité absente, mal formée, ou hors de 0 à 100 % | Les limites physiques générales ne remplacent pas la calibration. |
| pression | vérifiée seulement si fournie; conversion numérique puis plage 870 à 1085 hPa | La pression est optionnelle car certaines sources, dont Intel Berkeley, ne la donnent pas. |
| `duplicate_station_timestamp` | plusieurs lignes avec la même station et le même timestamp valide | Toutes les lignes de ce groupe sont marquées; elles restent traçables. |
| `temperature_jump` | écart supérieur à 15 °C avec la ligne précédente de la station | Peut être un vrai événement météo ou un problème de capteur; la fenêtre ne connaît pas la cadence prévue. |
| `temperature_stuck` | même température sur cinq observations consécutives | Peut révéler un capteur figé, mais une valeur stable n'est pas automatiquement une panne. |

`quality_issues` contient les problèmes de format/physique/doublon.
`anomaly_types` contient ces problèmes plus les anomalies temporelles.
`is_valid` ne dépend que de `quality_issues`: une mesure dans les plages mais
avec un saut brutal peut rester valide physiquement tout en étant
`is_anomaly=True`.

Les tableaux `quality_metrics` exposent les volumes, nombres invalides,
nombres anormaux et pourcentages par station. `station_statistics` fournit le
champ `potentially_problematic` si au moins trois anomalies sont observées,
ou si la station a au moins cinq lignes et au moins 20 % d'anomalies. C'est
un indicateur de surveillance, jamais une preuve de panne matérielle.

## 4. Analyse météo

`quality_and_processing.py` produit, à partir des lignes valides :

- `hourly_statistics`: nombre de mesures, température moyenne/minimum/maximum,
  humidité moyenne, et variation depuis la dernière heure **observée**;
- `station_statistics`: température moyenne/minimum/maximum, amplitude
  min–max, humidité moyenne, compteurs de qualité et indicateur de station.

Si une heure manque, `change_since_previous_hour_c` compare aux dernières
heures disponibles, pas forcément à l'heure immédiatement précédente au
calendrier. Les agrégations déjà faites par `spark_gold.py` restent intactes;
elles ne sont pas écrites dans le même chemin.

## 5. Prévision de température avec MLlib

La prévision est une **régression** utilisant `pyspark.ml` :

1. Les températures et humidités valides sont ordonnées par station et heure.
2. Le label `label` est la température de la prochaine observation valide de
   cette station (`horizon_steps=1` par défaut). Le délai est donc un pas de
   mesure, pas une durée fixe.
3. Les features sont température et humidité au temps courant, heure du jour
   encodée par sinus/cosinus et station encodée en catégorie (index + one-hot).
4. Les paires sont séparées chronologiquement selon la date de la cible. Les
   exemples d'entraînement sont antérieurs aux exemples de test.
5. `VectorAssembler` regroupe les features dans le vecteur attendu par
   `LinearRegression`.
6. Le modèle est évalué sur les mesures les plus récentes et comparé à la
   référence « prochaine température = dernière température observée ».
7. Les sorties comprennent MAE, RMSE, R² si calculable, prédictions et modèle.

- **MAE** est l'erreur absolue moyenne, exprimée en °C; plus petit est mieux.
- **RMSE** pénalise davantage les grandes erreurs, également en °C; plus petit
  est mieux.
- **R²** compare l'erreur du modèle à une prédiction constante égale à la
  moyenne. 1 correspond à un ajustement parfait, 0 à la référence moyenne; une
  valeur négative signifie que le modèle fait moins bien que cette référence.

Ces métriques ne sont interprétables qu'avec assez de données de test et de
variation dans la cible. Le job exige au moins 10 paires avant entraînement,
puis au moins deux exemples de test. Le jeu CSV fourni contient seulement cinq
lignes réparties entre stations et ne permet pas de produire un résultat
expérimental crédible : le job écrit `insufficient_history` et ne fabrique ni
prédiction, ni score.

## 6. Explication des fichiers et comment les modifier

### `data_processing/common.py`

- **Rôle** : centraliser les schémas, l'ouverture de Spark, l'accès S3A et la
  lecture source.
- **Entrées** : `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` et éventuellement
  `MINIO_ENDPOINT` pour MinIO; type de source et chemin transmis par le job.
- **Sorties** : `SparkSession` ou DataFrame météo brut.
- **Étapes** : `CSV_SCHEMA` décrit le CSV de démonstration; `WEATHER_JSON_SCHEMA`
  décrit les champs du simulateur; `canonicalize_weather` garantit les colonnes
  communes et les convertit en chaînes pour une conversion contrôlée ensuite;
  `read_weather` choisit CSV, JSON/Bronze ou Hudi Silver.
- **Choix/alternatives** : le schéma CSV est explicite plutôt que `inferSchema`,
  ce qui évite de déduire un type différent selon les fichiers. JSON accepte
  `ts` et `timestamp`; Hudi nécessite ses jars Spark sur le classpath.
- **Erreur** : l'absence des variables MinIO requises provoque une erreur
  explicite; une source inconnue provoque `ValueError`; une classe Hudi/S3A
  absente remonte comme erreur Spark au lecteur.
- **Exemple** : le CSV contient `"21.5"` en texte; le job convertit ensuite
  cette valeur en nombre avec `try_cast`.
- **Modification** : ajouter une colonne dans `WEATHER_JSON_SCHEMA` quand le
  contrat de l'équipe évolue; coordonner les noms avec la passerelle et le
  job Silver.
- **Limite** : le schéma est celui des champs effectivement observés, pas un
  contrat validé avec tous les producteurs.

### `data_processing/quality_and_processing.py`

- **Rôle** : qualité batch, détection temporelle et statistiques SQL.
- **Entrées** : CSV, JSON, Bronze, ou Silver; seuils transmis en arguments.
- **Sorties** : répertoires Parquet `quality_records`, `anomalies`,
  `quality_metrics`, `hourly_statistics`, `station_statistics`.
- **Étapes importantes** : `classify_measurements` convertit les nombres avec
  `try_cast`, crée un timestamp, évalue les règles et utilise des fenêtres
  ordonnées pour le saut et la répétition. `build_quality_metrics` et
  `build_weather_statistics` utilisent des vues temporaires et SQL. `main`
  orchestre la lecture puis écrit chaque table.
- **Choix/alternatives** : aucun UDF Python n'est nécessaire; les expressions
  Spark restent exécutables en parallèle. Les anomalies sont annotées au lieu
  d'être filtrées. Le seuil de capteur problématique reste volontairement
  prudent.
- **Erreur** : arguments invalides ou `stuck_count < 2` lèvent une erreur;
  erreurs de lecture, d'identifiants, de format Parquet ou d'accès MinIO ne
  sont pas avalées silencieusement.
- **Exemple** : `95 °C` reçoit `temperature_out_of_range`; une suite de cinq
  valeurs identiques reçoit `temperature_stuck`.
- **Modification** : adapter les seuils en CLI, ajouter une condition à la
  liste `quality_conditions`, ou ajouter une agrégation dans les requêtes SQL.
- **Limite** : le saut compare deux lignes ordonnées; la cadence et la météo
  locale ne sont pas modélisées. Le détecteur ne prouve pas une défaillance.

### `data_processing/temperature_forecast.py`

- **Rôle** : démonstration contrôlée d'une prévision de prochaine mesure.
- **Entrées** : mesures CSV/JSON/Bronze/Silver et options d'horizon, volume
  minimal, destinations.
- **Sorties** : `forecast_status`, `forecast_metrics`, `forecast_predictions`
  et un Pipeline MLlib sauvegardé.
- **Étapes importantes** : `prepare_forecast_rows` construit le label avec
  `lead`; `_chronological_split` réserve les cibles les plus récentes pour le
  test; `StringIndexer`/`OneHotEncoder` codent la station; `VectorAssembler`
  construit les features; `LinearRegression` entraîne; `RegressionEvaluator`
  calcule MAE/RMSE/R² et les erreurs de la référence.
- **Choix/alternatives** : un modèle linéaire est interprétable; le statut
  d'historique insuffisant empêche de donner un score sur un jeu trop petit.
  Une prévision à horizon fixe nécessiterait de construire des labels sur une
  cadence de mesures régularisée.
- **Erreur** : un horizon invalide ou un minimum d'exemples incohérent est
  rejeté; erreurs MLlib et d'écriture remontent. Si la cible test n'a pas de
  variance, R² est omis (valeur JSON nulle).
- **Exemple** : 10 °C à 10:00, puis 12 °C à 10:10, donne le label 12 °C à la
  ligne de 10:00 quand `horizon_steps=1`.
- **Modification** : ajoutez une feature réellement disponible au moment de
  la prévision puis ajoutez-la à `FEATURE_COLUMNS`; n'utilisez jamais la
  température cible ni une donnée ultérieure comme feature.
- **Limite** : modèle global simple, horizon en nombre d'observations et pas en
  minutes, seuil de 10 paires à ajuster aux exigences réelles. Aucun résultat
  n'est annoncé tant que le job ne dispose pas de données suffisantes.

### `data_processing/streaming_processing.py`

- **Rôle** : détecter en continu les anomalies directement vérifiables dans un
  message Kafka.
- **Entrées** : topic `meteo`, adresse Kafka, offset de départ, seuils et
  chemins de sortie/checkpoint.
- **Sorties** : fichiers JSON append-only uniquement pour les messages ayant
  des erreurs physiques/type/horodatage, avec le topic/partition/offset Kafka.
- **Étapes importantes** : lecture `format("kafka")`, décodage avec le schéma
  explicite, parsing du JSON et `writeStream` avec emplacement de sortie et
  checkpoint.
- **Choix/alternatives** : un groupe Kafka séparé laisse le consommateur
  Bronze fonctionner sans concurrence sur ses offsets. Les règles qui
  nécessitent de comparer des mesures successives restent dans le batch.
- **Erreur** : connecteur Kafka manquant, topic inaccessible ou checkpoint
  invalide provoque une erreur de démarrage/exécution Spark; le job ne prétend
  pas continuer en mode dégradé.
- **Exemple** : un message avec humidité `145` est écrit avec
  `humidity_out_of_range`; une mesure physiquement valide n'est pas dupliquée
  dans cette sortie.
- **Modification** : adapter seuils/chemins par arguments; toute nouvelle
  fenêtre d'état doit être conçue avec watermark, durée de rétention et
  sémantique de reprise.
- **Limite** : pas de détection de doublons, de valeurs figées, de saut ou de
  métriques globales dans ce flux.

### `data_processing/__init__.py`

- **Rôle** : identifie `data_processing` comme un paquet Python afin que les
  tests puissent importer les modules avec des noms stables.
- **Entrée/sortie** : aucun argument et aucun traitement; il ne fait
  qu'exposer le paquet.
- **Choix/limite** : le fichier reste vide, sans logique métier à maintenir.

### `data_processing/tests/test_processing.py`

- **Rôle** : vérifier les règles Spark sur de petits DataFrames construits pour
  les cas attendus.
- **Entrées** : lignes synthétiques normales et fautives, pas les événements
  du broker ni les fichiers MinIO.
- **Sorties** : assertions sur les indicateurs, agrégats horaires et labels;
  le test s'arrête explicitement avec une erreur si une valeur attendue manque.
- **Étapes importantes** : `setUpClass` démarre un Spark local à deux threads;
  les tests construisent les mesures, appellent les fonctions de traitement et
  comparent les colonnes calculées. `tearDownClass` arrête la session.
- **Exemple** : le test du capteur ST-STUCK vérifie que l'indicateur ne
  s'affiche qu'à la cinquième observation répétée.
- **Modification** : ajoutez une ligne fautive puis une assertion qui exprime
  le comportement attendu avant de modifier une règle de production.
- **Erreur/limite** : les tests échouent si PySpark, Java ou les composants
  nécessaires à Spark local sont absents. Ils valident les règles ciblées, pas
  les connecteurs MinIO, Hudi ou Kafka.

### CSV de démonstration

`data_processing/sample_weather.csv` est un fichier d'entrée, pas du code :
ses cinq lignes donnent un exemple normal, une température hors limite, une
humidité manquante, une humidité hors limite et une autre station normale.
Son inspection trouve deux lignes conformes aux contrôles de base, réparties
sur deux stations, et donc aucune paire features/cible. Pour tester la
prévision, il faut un historique réel suffisant; les lignes artificielles des
tests ne sont pas un résultat météo.

### Lancer les tests

`data_processing/tests/test_processing.py` construit un DataFrame Spark
artificiel pour vérifier les règles et l'usage du label futur; il ne s'agit pas
de résultats expérimentaux sur des capteurs réels. Le test exige Java et
PySpark, et doit être lancé depuis la racine du clone avec
`python -m unittest discover -s data_processing/tests -v`.

## 7. Interactions avec les autres membres

- **Simulation/ingestion** : contrat JSON, identifiant station, timestamp,
  unités et topic `meteo`.
- **Storage** : MinIO/S3A, Bronze JSON, table Hudi Silver et leurs versions
  Spark/Hudi. Les jobs d'analyse ne remplacent pas les jobs de validation ou
  d'agrégation déjà présents.
- **Airflow** : peut déclencher les jobs batch, mais les tâches actuelles sont
  encore des `echo`; il faut adapter le DAG dans la branche propriétaire.
- **Dashboard** : Grafana se connecte à PostgreSQL et attend des tables SQL.
  Les sorties Parquet/JSON de cette branche ne sont pas encore chargées dans
  PostgreSQL.

## 8. Ce qu'il faut savoir expliquer à l'oral

1. Pourquoi le contrôle de qualité lit Bronze pour conserver les rejets.
2. Pourquoi un indicateur d'anomalie n'est pas une preuve de panne.
3. Ce que signifient les seuils et comment les adapter.
4. Comment une fenêtre `lag` compare les observations d'une station.
5. Pourquoi la cible de prévision est la prochaine observation et quelle
   limite cela impose à l'horizon.
6. Comment la séparation chronologique réduit la fuite de données futures.
7. Ce que MAE, RMSE et R² mesurent, et pourquoi aucun score n'est annoncé avec
   le CSV de cinq lignes.
8. Pourquoi les sorties analytiques restent séparées de `gold/meteo` et de
   PostgreSQL tant que l'intégration n'est pas décidée.
