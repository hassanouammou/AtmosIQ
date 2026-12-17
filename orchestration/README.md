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
- `dags/meteo_daily.py` : DAG quotidien, depuis Bronze/Silver vers PostgreSQL
- `dags/meteo_replay.py` : DAG manuel pour publier un rejeu Kafka dans le dashboard
- `dags/meteo_full_dataset.py` : DAG manuel pour analyser les 2,3 millions de mesures déjà stockées
- `sql/init.sql` : tables Gold lues par Grafana (a aligner avec le Membre 4)
- `sql/seed_fake.sql` : donnees de test
- `grafana/provisioning/` : source de donnees Grafana (Postgres)

## Publier un rejeu Kafka

Depuis la racine du dépôt, lancer le rejeu et noter l'identifiant affiché :

```powershell
.\data-storage\storage.ps1 kafka
```

Dans Airflow (`http://localhost:8081`), déclencher manuellement `meteo_replay`
avec la configuration JSON suivante, en remplaçant l'identifiant par celui
affiché par la commande :

```json
{"replay_id": "intel-..."}
```

Le DAG est configuré pour calculer les contrôles depuis le Bronze propre à ce
rejeu, lire les prévisions depuis son Silver Hudi, puis charger ses résultats
et son Gold dans les tables PostgreSQL utilisées par Grafana. Le chargement
remplace les données présentes dans ces tables : ne pas lancer simultanément
`meteo_replay` et `meteo_daily`. L'exécution Airflow de ce flux reste à valider.

## Afficher le dataset complet

Le dataset Intel Berkeley complet a déjà été importé en batch dans MinIO par
Data Storage : Bronze contient 2 313 156 mesures lisibles, Silver 1 903 158
mesures validées, et Gold 58 stations. Ce parcours complet n'a pas utilisé
Kafka. Si les tables ne sont pas présentes sur l'environnement Docker, lancer
d'abord depuis la racine du dépôt :

```powershell
.\data-storage\storage.ps1 start
.\data-storage\storage.ps1 prepare
.\data-storage\storage.ps1 import
.\data-storage\storage.ps1 process
```

Les services Storage et Orchestration doivent partager le réseau Docker
`atmosiq-net`. Dans Airflow (`http://localhost:8081`), déclencher manuellement
le DAG `meteo_full_dataset`. Il lit le Bronze et les tables Hudi Silver/Gold
complets déjà créés, calcule les contrôles qualité, statistiques horaires et
prévisions, puis charge les résultats dans PostgreSQL et rafraîchit les vues
du dashboard Grafana (`http://localhost:3000`).

Le tableau de bord utilise les horodatages historiques du dataset, de février
à avril 2004. Il démarre donc sur cet intervalle plutôt que sur les dernières
24 heures actuelles. Le chargement remplace les données des tables PostgreSQL ;
ne pas exécuter en parallèle `meteo_full_dataset`, `meteo_replay` et
`meteo_daily`. Le calcul Data Processing complet doit encore être exécuté et
validé dans l'environnement Docker de l'équipe.

## Arreter
    docker compose down        # garde les donnees
    docker compose down -v     # supprime aussi les volumes
