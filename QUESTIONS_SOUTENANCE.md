# Questions de soutenance — Data Processing AtmosIQ

Les réponses décrivent l'implémentation actuellement présente. Les étapes
Airflow→PostgreSQL→Grafana restent à intégrer; elles ne sont pas présentées
comme fonctionnelles.

## Compréhension de l'architecture

### 1. Pourquoi avoir utilisé Spark ?

Spark correspond au besoin de traitement distribué et s'intègre au pipeline
MinIO/Hudi existant. Les transformations sont écrites sur des DataFrames et
peuvent s'exécuter sur un cluster ou en local. Pour les cinq lignes du CSV,
Spark n'est pas plus rapide que Pandas; le choix vient de l'architecture du
projet et de l'échelle visée.

### 2. Quelle différence entre Spark et Hadoop MapReduce ?

MapReduce est un modèle de calcul en étapes map/reduce qui matérialise souvent
les résultats intermédiaires sur disque. Spark construit un plan de calcul et
peut conserver des données en mémoire; il propose aussi SQL, DataFrames,
streaming et MLlib. Le projet utilise Spark, pas un programme MapReduce écrit
manuellement.

### 3. Quelle différence entre Kafka et Spark ?

Kafka transporte et conserve temporairement des événements dans des topics.
Spark lit ces événements pour les transformer et calculer des résultats. Dans
AtmosIQ, la passerelle publie vers `meteo`; Spark n'est pas le broker Kafka.

### 4. Quelle différence entre Spark et PySpark ?

Spark est le moteur de calcul. PySpark est son API Python; le code de cette
branche décrit les DataFrames et pipelines MLlib avec cette API.

### 5. Quel est le parcours d'une mesure météo ?

Le simulateur envoie un JSON via MQTT. La passerelle le publie dans Kafka
`meteo`; `kafka_to_minio.py` écrit Bronze. `spark_to_hudi.py` produit Silver,
`spark_gold.py` agrège Gold. Les jobs de cette branche lisent Bronze ou Silver
et écrivent des résultats séparés. Airflow et Grafana ne consomment pas encore
ces résultats de manière intégrée.

### 6. Pourquoi conserver les données brutes ?

Bronze conserve la trace originale. Si une règle de validation change, on peut
recalculer Silver sans perdre les messages rejetés. Le job qualité ajoute des
colonnes d'anomalie à ses propres sorties et ne modifie pas Bronze.

### 7. Pourquoi utiliser Hudi ?

Hudi fournit des tables de données sur le Data Lake et des écritures de type
upsert. Storage l'utilise pour Silver et Gold. Les jobs analytiques ici lisent
Silver au format Hudi lorsque demandé; ils n'écrivent pas dans les tables Hudi
possédées par Data Storage.

### 8. Quelles versions sont réellement confirmées ?

La documentation Storage indique Spark 3.5.x et Hudi 1.0.2; la compose
d'ingestion indique Kafka 3.8.0. Les patchs Spark, Hadoop, Scala, Java et les
bundles effectivement lancés ne sont pas fournis dans cette branche. Il faut
les vérifier dans l'environnement avant de fixer les dépendances.

### 9. Quel problème d'intégration de schéma avez-vous trouvé ?

Le simulateur émet le timestamp sous `ts`, alors que `spark_to_hudi.py`
sélectionne `timestamp`; le JSON Storage de test utilise `timestamp`. Les
lecteurs de cette branche acceptent les deux noms, mais le job Silver commun
doit être adapté par son propriétaire pour garantir que le champ est présent.

### 10. Pourquoi Spark plutôt que Pandas ?

Pandas traiterait facilement ce jeu d'exemple très petit. Spark est retenu
parce que les données doivent s'intégrer à Kafka, Hudi et MinIO et pouvoir
être distribuées. La même transformation peut être testée localement puis
exécutée sur un cluster Spark.

## Spark SQL, qualité et anomalies

### 11. À quoi sert une SparkSession ?

`create_spark_session` crée le point d'entrée de Spark, configure le fuseau
UTC et active l'extension Hudi si le job lit Silver. Les jobs l'arrêtent dans
un `finally`.

### 12. Qu'est-ce qu'un DataFrame ?

C'est une collection distribuée de lignes avec un schéma de colonnes. Les
jobs ajoutent des colonnes de contrôle, filtrent pour les agrégations et
écrivent les résultats sous forme de DataFrames Parquet ou JSON.

### 13. Quelle différence entre transformation et action ?

`withColumn`, `filter`, `select` et `groupBy` décrivent des transformations.
`count`, `show`, `first` ou `write` déclenchent un calcul. Le calcul différé
permet à Spark d'optimiser une partie du plan.

### 14. Pourquoi utiliser Spark SQL ?

Les agrégations par station et par heure sont lisibles sous forme de requêtes
SQL sur des vues temporaires. Cela rend explicites les colonnes regroupées et
les mesures calculées.

### 15. Qu'est-ce qu'une partition Spark ?

Une partition est un morceau de données affecté à une tâche. Plusieurs
partitions permettent le calcul parallèle. Les fenêtres par station et les
agrégations peuvent provoquer un shuffle, donc il faut surveiller leur coût
sur de gros volumes.

### 16. Comment détectez-vous une valeur absente ?

Le job vérifie si le champ texte est nul ou vide. Il distingue une valeur
absente d'une valeur non vide mais impossible à convertir, par exemple une
chaîne non numérique.

### 17. Comment les types incorrects sont-ils traités ?

Les nombres sont convertis avec `try_cast`. Si la chaîne ne représente pas un
nombre, la valeur calculée est nulle et un code `invalid_*_type` est ajouté.
La valeur brute reste présente dans `quality_records`.

### 18. Comment détectez-vous les doublons ?

Une fenêtre compte les lignes ayant le même `station_id` et le même timestamp
valide. Toutes les lignes de ce groupe reçoivent
`duplicate_station_timestamp`; elles ne sont pas supprimées.

### 19. Pourquoi contrôler température entre -40 et 60 °C ?

C'est le seuil générique déjà utilisé dans le script initial du projet et
repris comme valeur par défaut. Ce seuil est configurable et doit être
confirmé selon les régions et les capteurs. Une limite hors plage indique une
valeur suspecte, pas une panne certaine.

### 20. Pourquoi l'humidité est-elle contrôlée entre 0 et 100 % ?

L'humidité relative est exprimée en pourcentage. Une valeur négative ou
supérieure à 100 est physiquement suspecte; le job marque la mesure avec
`humidity_out_of_range`.

### 21. Comment un saut brutal est-il détecté ?

Le DataFrame est ordonné par timestamp au sein de chaque station. `lag` lit la
température précédente; si l'écart absolu dépasse 15 °C, le code
`temperature_jump` est ajouté. Sans connaître la cadence ni la météo locale,
cela reste un signal à examiner.

### 22. Comment la valeur figée est-elle détectée ?

Le job compare la température courante aux quatre précédentes. Avec cinq
valeurs consécutives identiques, il ajoute `temperature_stuck`. Le nombre est
configurable; une station peut cependant être réellement stable.

### 23. Une mesure anormale prouve-t-elle qu'un capteur est défaillant ?

Non. Une mesure anormale peut venir d'un phénomène météo, d'une erreur de
communication, de la calibration ou d'un capteur. Le champ
`potentially_problematic` est un indicateur de triage, pas un diagnostic
matériel.

### 24. Comment une station potentiellement problématique est-elle marquée ?

Dans les statistiques batch, elle doit avoir au moins trois anomalies, ou au
moins cinq mesures et 20 % d'anomalies. Ces seuils sont des valeurs de
démonstration; il faudra les calibrer sur l'historique réel.

## Prévision MLlib

### 25. Que prédit exactement le modèle ?

Il prédit la température de la prochaine observation valide de la même
station. Par défaut, l'horizon est un pas d'observation; ce n'est pas
nécessairement 10 minutes ou une heure.

### 26. Comment sont construites les features ?

La température et l'humidité courantes sont numériques; l'heure est encodée
par sinus/cosinus pour représenter la cyclicité de la journée; la station est
convertie en catégorie avec `StringIndexer` et `OneHotEncoder`. `VectorAssembler`
regroupe ces éléments dans le vecteur d'entrée de la régression.

### 27. Qu'est-ce qu'un label ?

Le label est la valeur que le modèle tente d'estimer. Ici, `lead` prend la
température d'une observation future de la même station pour construire le
label de la ligne précédente.

### 28. Comment évitez-vous la fuite de données futures ?

Les exemples sont séparés selon le timestamp de la cible : les cibles les
plus anciennes servent à l'entraînement, les plus récentes au test. Les
features proviennent de la ligne courante, disponible avant la cible. Aucun
timestamp futur ni température cible n'est ajouté aux features.

### 29. Pourquoi choisir une régression linéaire ?

Elle est simple à expliquer et constitue une première référence de régression.
Elle peut manquer les relations non linéaires et les effets locaux complexes;
il faudra la comparer à d'autres modèles seulement avec un historique
suffisant.

### 30. Que signifie MAE ?

La MAE est la moyenne des erreurs absolues entre température prédite et
température observée. Elle est exprimée en degrés Celsius; une MAE de 2
signifierait une erreur absolue moyenne de 2 °C sur le jeu testé.

### 31. Que signifie RMSE ?

La RMSE est la racine de la moyenne des erreurs au carré. Elle est exprimée en
°C et pénalise plus fortement les grosses erreurs. Elle ne doit pas être
annoncée sans exécution réelle sur un jeu de test.

### 32. Que signifie R² ?

R² compare les erreurs à une baseline constante égale à la moyenne des labels.
Une valeur proche de 1 est meilleure; 0 équivaut à cette baseline, et une
valeur négative peut indiquer que le modèle fait moins bien. Le job omet R² si
les labels du test n'ont pas de variance.

### 33. Pourquoi comparer à la dernière température observée ?

Cette baseline est simple et pertinente à très court terme : la température
ne change pas entre la dernière mesure et la prochaine. Le modèle doit faire
mieux que cette référence pour justifier son intérêt.

### 34. Pourquoi aucun score n'est-il fourni pour le CSV actuel ?

Le CSV ne contient que cinq lignes et, après contrôle température/humidité,
aucune station n'a assez de mesures valides consécutives pour créer les dix
paires features/cible exigées. Le job écrit donc `insufficient_history` et
n'entraîne aucun modèle. Inventer une performance serait trompeur.

## Streaming et intégration

### 35. Quelle différence entre batch et streaming dans ce projet ?

Le batch relit un ensemble complet et peut comparer les mesures entre elles.
Le job Structured Streaming lit Kafka au fil de l'eau et émet les messages
avec anomalies physiques locales. Les analyses de valeurs figées et de sauts
restent batch pour cette version.

### 36. Le streaming remplace-t-il l'écriture Bronze ?

Non. Il utilise un groupe Kafka distinct et ne consomme pas les offsets du
groupe Storage. Il écrit seulement les anomalies dans un chemin séparé; les
messages d'origine continuent vers Bronze par le pipeline existant.

### 37. À quoi sert le checkpoint ?

Il mémorise la progression et l'état de reprise du streaming. Il doit être
persistant et réutilisé après redémarrage; effacer le checkpoint peut faire
relire des messages ou repartir à un autre offset.

### 38. Comment les résultats arrivent-ils dans Grafana ?

Ils n'y arrivent pas automatiquement dans cette branche. Le DAG Airflow est
encore un placeholder et les tables SQL du dashboard sont définies pour
PostgreSQL. Il faut ajouter les tâches de chargement et aligner les schémas
avec l'équipe orchestration-dashboard.

### 39. Pourquoi ne pas écrire dans le Gold existant ?

`spark_gold.py` écrit déjà des moyennes par station dans `s3a://gold/meteo/`.
Cette branche utilise un préfixe distinct `gold/data_processing` pour éviter
d'écraser les tables du membre Storage.

### 40. Que se passe-t-il si un message est incorrect ?

En batch, la ligne reste dans `quality_records`, avec un ou plusieurs codes
dans `quality_issues` et `anomaly_types`. En streaming, un JSON invalide est
converti en champs absents par le parseur, puis émis avec ses erreurs de
qualité. Le consommateur Bronze conserve son comportement indépendant.

## Exercices pratiques

1. **Changer la plage de température** : lancez `quality_and_processing.py`
   avec `--min-temperature -30 --max-temperature 55`. Comparez les nombres
   dans `quality_metrics`.
2. **Changer le seuil de saut** : utilisez `--jump-threshold-c 8`. Repérez
   comment `anomalies` évolue sur un jeu de test comportant un saut.
3. **Changer la répétition** : utilisez `--stuck-count 3` et expliquez pourquoi
   trois observations identiques suffisent alors à déclencher le drapeau.
4. **Prévoir deux observations plus loin** : lancez le test unitaire après
   avoir changé `horizon_steps=2`; expliquez pourquoi la dernière et
   l'avant-dernière observation n'ont pas de label dans l'exemple.
5. **Ajouter une feature temporelle** : ajoutez le jour de semaine au
   DataFrame de prévision, ajoutez-le au `VectorAssembler`, puis vérifiez que
   la séparation chronologique et le label futur n'ont pas changé.
