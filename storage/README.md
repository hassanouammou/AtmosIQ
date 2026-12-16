# AtmosIQ - Data Storage

Partie du membre 3 : Kafka -> MinIO Bronze -> Spark/Hudi Silver -> Spark/Hudi Gold.
Les modifications de ce module restent dans `storage/` et sur la branche `data-storage`.

## Utiliser le dataset Intel Berkeley complet

Le traitement du dataset se fait avec `import_intel_dataset.py`, puis
`run_intel_dataset.py`. L'import batch archive le fichier source integral dans
Bronze et regroupe les mesures en fichiers JSON de 10 000 lignes logiques.
Ces commandes utilisent directement MinIO et les memes fonctions Silver/Gold
que le pipeline Storage. Elles ne passent pas par MQTT/Kafka.

Apres le demarrage des services ci-dessous, depuis la racine du depot :

```powershell
python -c "import gzip, shutil; source=gzip.open('ingestion/mqtt/data/data.txt.gz','rb'); target=open('ingestion/mqtt/data/data.txt','wb'); shutil.copyfileobj(source,target); target.close(); source.close()"
docker exec atmos-spark python3 /opt/atmosiq/storage/import_intel_dataset.py
docker exec atmos-spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 3g /opt/atmosiq/storage/run_intel_dataset.py
New-Item -ItemType Directory -Force storage/results
docker cp atmos-spark:/tmp/atmosiq-intel-results/. storage/results/
```

Pour voir les resultats lisibles :

- [Moyennes et nombres de mesures par station](results/intel_berkeley_gold.csv)
- [Rapport de traitement et compteurs verifies](results/intel_berkeley_report.json)

Execution complete du 16 decembre 2026 :

| Etape | Nombre |
|---|---:|
| Lignes du fichier source decompresse | 2 313 682 |
| Mesures lisibles archivees et relues dans Bronze | 2 313 156 |
| Lignes non interpretables, conservees dans le fichier original | 526 |
| Mesures rejetees par les regles Silver | 409 998 |
| Mesures effectivement enregistrees dans Silver | 1 903 158 |
| Identifiants distincts dans Gold | 58 |

Ces 58 identifiants ne correspondent pas tous a des capteurs confirmes : le
referentiel `mote_locs.txt` contient 54 identifiants, tandis que les donnees
validees contiennent aussi `55`, `56`, `57`, `58` et `33117` (9 862 mesures).
La regle Storage actuelle controle une station non vide et les valeurs physiques ;
elle conserve ces identifiants et les signale explicitement dans le rapport.
L'identifiant `5` ne fournit aucune mesure conforme aux regles Silver.

Dans la console MinIO, ouvrir les buckets aux chemins suivants :

| Bucket | Chemin du dataset |
|---|---|
| Bronze | `datasets/intel-berkeley/source/data.txt` : fichier original complet |
| Bronze | `datasets/intel-berkeley/manifest.json` : empreinte SHA-256 et compteurs |
| Bronze | `datasets/intel-berkeley/measurements/` : mesures preparees en JSON |
| Silver | `datasets/intel-berkeley/meteo/` : mesures validees en Hudi |
| Gold | `datasets/intel-berkeley/meteo/` : statistiques par station en Hudi |
| Gold | `datasets/intel-berkeley/reports/` : CSV et rapport JSON telechargeables |

Le fichier original conserve aussi les lignes que le lecteur ne peut pas
interpreter. Silver applique les regles temperature/humidite/date du module.
Les doublons station/texte d'horodatage ne donnent qu'une ligne Silver ; en cas
de valeurs contradictoires, une ligne est choisie de facon deterministe selon
l'ordre lexical de sa representation JSON normalisee. Le rapport distingue
les lignes source, mesures lisibles, rejets et doublons.

Le traitement relit les tables Hudi ecrites et verifie que le total des mesures
Gold correspond exactement au nombre de lignes Silver enregistrees.
Les anciens exemples ST01/ST02/ST03 restent sous `meteo/`, distincts du dataset.

## Demarrer (PowerShell, depuis la racine du depot)

Prerequis : Docker Desktop avec moteur Linux, acces Internet pour la premiere construction.
Conserver votre `.env` existant. S'il est absent :

```powershell
Copy-Item storage/.env.example storage/.env
```

Choisir les identifiants MinIO dans `storage/.env`, puis :

```powershell
docker compose -f storage/docker-compose.yml up -d --build
```

Cette commande demarre MinIO, cree les buckets manquants et prepare `atmos-spark`.
L'initialisation conserve les objets existants et peut etre rejouee.
Console MinIO : http://localhost:9001 ; API S3 : http://localhost:9000.
Le volume `atmosiq-storage_minio_data` conserve les donnees apres un arret.

```powershell
docker compose -f storage/docker-compose.yml ps -a
docker compose -f storage/docker-compose.yml logs storage-init
```

Ne jamais publier `.env`. Le fichier `.env.example` contient uniquement des exemples.
L'image Spark fournit Python 3.11, Java 17, Spark 3.5.3, Hudi 1.0.2,
Hadoop AWS 3.3.4 et son SDK AWS 1.12.262.
Reference : https://hudi.apache.org/releases/download/
Un miroir Maven peut etre choisi a la construction avec
`docker compose -f storage/docker-compose.yml build --build-arg MAVEN_REPOSITORY=https://votre-miroir/maven2`.

## Recevoir les mesures de Kafka dans Bronze

L'ingestion est geree par les autres membres. Son broker doit etre lance et
joignable par le consommateur. Pour le conteneur `kafka` du projet,
le connecter une fois au reseau partage cree par Storage :

```powershell
docker network connect atmosiq-net kafka
docker compose -f storage/docker-compose.yml --profile ingestion up -d --build consumer
docker compose -f storage/docker-compose.yml logs -f consumer
```

Si Kafka est deja sur ce reseau, ne pas rejouer `network connect`.
Dans Docker, utiliser `KAFKA_BOOTSTRAP_SERVERS=kafka:9092` dans `storage/.env`.
Le broker doit annoncer une adresse accessible depuis le consommateur.
`KAFKA_TOPIC` vaut `meteo` et `KAFKA_GROUP_ID` vaut `atmosiq-storage-v1` par defaut.

Chaque message est conserve sans modification sous :

```text
bronze/meteo/<station>/<topic>_partition_<p>_offset_<o>.json
```

Le commit Kafka est synchrone et intervient apres l'ecriture MinIO.
Une erreur de stockage ou de commit arrete le processus ; le redemarrage reprend
les messages non confirmes. Le nom deterministe permet de reecrire le meme objet.
Cela concerne les rejeux dans le meme historique Kafka : recreer le topic en
reutilisant ses offsets necessite une nouvelle destination d'archivage.
Les payloads invalides ou sans station sont archives dans `bronze/rejected/invalid/`
avant leur commit. Ils ne sont pas lus par le traitement Silver.

Le consommateur peut aussi etre lance sur Windows :

```powershell
python -m pip install -r storage/requirements.txt
$env:MINIO_ENDPOINT="http://localhost:9000"
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:9094"
python storage/kafka_to_minio.py
```

## Construire Silver et Gold

```powershell
docker exec atmos-spark /opt/spark/bin/spark-submit --master "local[2]" /opt/atmosiq/storage/spark_to_hudi.py
docker exec atmos-spark /opt/spark/bin/spark-submit --master "local[2]" /opt/atmosiq/storage/spark_gold.py
```

Silver accepte `timestamp` et `ts`, ajoute une date typee UTC `measurement_ts`
et convertit les nombres en doubles. Le champ `timestamp` reste une chaine
pour conserver la compatibilite avec les tables Silver deja existantes.
Il conserve les mesures avec station non vide, date valide,
temperature entre -40 et 60 degres C et humidite entre 0 et 100 pour cent.
Les autres mesures restent disponibles dans Bronze pour les controles du membre 4.
La pression et les metadonnees sont optionnelles et conservees si fournies ;
Silver ne fait pas de controle metier supplementaire sur ces champs.

La cle `record_id` depend de la station et du texte de l'horodatage. Hudi fait
un upsert dans `silver/meteo/`, sans ajouter une nouvelle ligne lors d'un rejeu.
Deux mesures de la meme station avec le meme texte d'horodatage representent la meme cle ;
des representations textuelles differentes du meme instant restent distinctes.
si leurs valeurs different, aucune priorite metier n'est definie actuellement.
Un lot sans aucune mesure valide echoue sans modifier Silver.

Gold relit le snapshot complet de Silver et ecrit `gold/meteo/` au format Hudi :

| Colonne | Signification |
|---|---|
| station_id | Identifiant de la station |
| avg_temperature | Temperature moyenne arrondie a deux decimales |
| avg_humidity | Humidite moyenne arrondie a deux decimales |
| total_measures | Nombre de mesures Silver de la station |
| updated_at | Instant du calcul |

Ces noms et chemins sont ceux attendus par `orchestration/spark_jobs/load_postgres.py`.
`BRONZE_PATH`, `SILVER_PATH` et `GOLD_HUDI_PATH` permettent de choisir d'autres chemins.
Les jobs Data Processing conservent leurs propres sorties et ne sont pas remplaces.
Les Compose Storage et Orchestration partagent `atmosiq-net` pour les appels Airflow.

## Verifier votre partie

Tests de la conservation des payloads, des erreurs d'ecriture et des commits :

```powershell
docker compose -f storage/docker-compose.yml run --rm --no-deps -v "${PWD}:/opt/atmosiq:ro" storage-init python -m unittest discover -s /opt/atmosiq/storage/tests -p test_consumer.py -v
```

Verification avec les vrais services MinIO, Spark et Hudi :

```powershell
docker exec atmos-spark /opt/spark/bin/spark-submit --master "local[2]" /opt/atmosiq/storage/tests/smoke_pipeline.py
```

Ce test injecte 7 fichiers JSON de demonstration, accepte 3 mesures, verifie que
le rejeu Silver conserve 3 lignes, puis controle les moyennes Gold de 2 stations.
Il utilise un prefixe `storage-smoke/<identifiant unique>/` dans chaque bucket
et nettoie uniquement les objets de son execution. Il ne consomme pas Kafka.

`tests/smoke_kafka.py` verifie aussi l'archivage et les offsets avec un vrai
broker reserve aux tests. Il cree un topic unique et nettoie ses objets Bronze.
Avec ce broker deja disponible sur `atmosiq-net` :

```powershell
docker compose -f storage/docker-compose.yml run --rm --no-deps -e KAFKA_SMOKE_BOOTSTRAP=adresse-du-broker:9092 -v "${PWD}:/opt/atmosiq:ro" storage-init python /opt/atmosiq/storage/tests/smoke_kafka.py
```

Pour un premier envoi manuel du JSON de demonstration, depuis Windows apres
installation des dependances Python :

```powershell
$env:MINIO_ENDPOINT="http://localhost:9000"
python storage/upload_meteo.py
```

## Dataset reel et limites

Verification locale effectuee le 16 decembre 2026 : les 5 tests du consommateur,
le test Kafka -> Bronze et le test MinIO/Spark/Hudi passent.
Les deux scripts ont aussi ete executes sur les donnees de demonstration deja
presentes dans MinIO : 21 mesures Silver et 3 stations Gold.

| Station | Temperature moyenne | Humidite moyenne | Mesures |
|---|---:|---:|---:|
| ST01 | 21,00 | 64,59 | 7 |
| ST02 | 23,27 | 67,16 | 9 |
| ST03 | 19,74 | 63,88 | 5 |

Le dataset Intel Berkeley est deja dans `ingestion/mqtt/data/data.txt.gz`.
Le lecteur du projet en tire 2 313 156 mesures. Le module Storage peut maintenant
l'importer directement avec les commandes batch ci-dessus. L'autre parcours
disponible est le rejeu par le module ingestion vers MQTT/Kafka.
Attention : `ingestion/docker-compose.yml` attend par defaut `/data/data.txt`.
Pour utiliser l'archive presente, le responsable ingestion peut definir
`DATA_FILE=/data/data.txt.gz` avant de lancer son Compose.

Les tests de demonstration restent distincts du rapport du dataset complet.
Le consommateur Kafka effectue un objet et un commit par message ; l'import
batch du dataset regroupe au contraire les mesures en fichiers JSON.
Les jobs relisent leur
source complete ; aucune lecture incrementale Hudi n'est mise en place.
Les upserts Gold ne suppriment pas les stations disparues si Silver est reconstruit
manuellement avec un perimetre plus petit.

Pour arreter sans supprimer les donnees :

```powershell
docker compose -f storage/docker-compose.yml --profile ingestion stop
```
