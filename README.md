# TP Kafka - météo en temps réel

Kafka + Spark Structured Streaming + HDFS avec les API Open-Meteo.

## Lancement

```bash
docker compose up -d --build
```

YARN ne sert pas pour ce TP : si la machine manque de RAM, on peut ne lancer que le nécessaire.

```bash
docker compose up -d namenode datanode kafka spark-master spark-worker pyspark-notebook frontend
```

Les scripts sont dans `work/` (monté dans `/home/jovyan/work` dans les conteneurs). On les lance depuis le conteneur du notebook :

```bash
docker exec -it pyspark_notebook bash
cd work
```

Les jobs Spark passent par `./lancer.sh` (spark-submit sur le cluster, 1 cœur par job pour pouvoir en faire tourner plusieurs en même temps).

| Interface | URL |
|---|---|
| Frontend (dashboards) | http://localhost:8050 |
| JupyterLab | http://localhost:8888 |
| Spark master | http://localhost:8080 |
| HDFS | http://localhost:9870 |

## Exercices

| Ex. | Fichier | Commande |
|---|---|---|
| 1 | `ex01_producteur.py` | `python ex01_producteur.py` (crée les topics et envoie `{"msg": "Hello Kafka"}`) |
| 2 | `ex02_consommateur.py` | `python ex02_consommateur.py weather_stream` (`--debut` pour relire depuis le début) |
| 3 | `current_weather.py` | `python current_weather.py 48.85 2.35` |
| 4 | `ex04_transformation.py` | `./lancer.sh ex04_transformation.py` |
| 5 | `ex05_agregats.py` | `./lancer.sh ex05_agregats.py` (fenêtre de 5 min glissant toutes les minutes, ou `"1 minute"` en argument) |
| 6 | `current_weather.py` | `python current_weather.py --ville Paris --pays France` |
| 7 | `ex07_hdfs_alertes.py` | `python ex07_hdfs_alertes.py` |
| 8 | `ex08_visualisations.ipynb` | notebook dans JupyterLab |
| 9 | `ex09_historique.py`, `ex09_historique_hdfs.py` | `python ex09_historique.py Paris France` puis `./lancer.sh ex09_historique_hdfs.py` |
| 10 | `ex10_records.py` | `./lancer.sh ex10_records.py` |
| 11 | `ex11_profils_saisonniers.py` | `./lancer.sh ex11_profils_saisonniers.py` |
| 12 | `ex12_profils_enrichis.py` | `./lancer.sh ex12_profils_enrichis.py` |
| 13 | `ex13_anomalies.py` | `./lancer.sh ex13_anomalies.py` (`--seuil-temp 5 --seuil-proba 0.1`) |
| 13 bis | `frontend/` | service `frontend` du docker-compose |

Ordre conseillé : 1, puis les producteurs (un par ville, en arrière-plan), 4, 5 et 7 en parallèle, puis 9 à 12 pour l'historique, et enfin 13.

```bash
for v in "Paris France" "Marseille France" "Reykjavik Islande" "Sydney Australie" "Darwin Australie"; do
  set -- $v
  nohup python current_weather.py --ville $1 --pays $2 > logs/producteur_$1.log 2>&1 &
done
```

## Choix faits

- Le pays est donné en français (`France`, `Islande`, `Australie`) ou par son code (`FR`) : c'est la langue utilisée pour le géocodage.
- `event_time` est l'horodatage Kafka du message (moment de la mesure). L'heure renvoyée par l'API est gardée dans `measure_time` : elle ne change que tous les quarts d'heure.
- L'API donne le vent en km/h, il est converti en m/s (`windspeed`, `windgusts`) pour appliquer les seuils.
- `alerts.json` contient toutes les mesures transformées avec leurs niveaux (level_0 compris), sinon on ne pourrait pas tracer l'évolution de la température à l'exercice 8.
- Historique : 10 années complètes de données horaires (fin au dernier mois terminé), en heure locale de la ville. Topic Kafka `weather_history_raw`, puis HDFS dans `/hdfs-data/{country}/{city}/weather_history_raw/`.
- Records : topic `weather_records` et `/hdfs-data/{country}/{city}/weather_records/records.json`. La période la plus pluvieuse est le mois avec le plus de précipitations.
- Probabilité d'alerte : part des heures où le vent dépasse 10 m/s ou la température 25 °C (level_1 ou level_2).
- `{year}` dans `seasonal_profile_enriched/{year}/profile.json` : année de calcul du profil. Un mois absent apparaît quand même avec des valeurs nulles, et les colonnes `profil_complet`, `valeurs_manquantes` et `valeurs_realistes` gardent le résultat de la validation.
- Anomalies :
  - `heat_wave` ou `cold_wave` : plus de 5 °C d'écart avec la moyenne du mois.
  - `strong_wind` : vent au-dessus de la moyenne du mois + 2 écarts-types.
  - `rare_alert` : alerte alors que la probabilité historique est sous 10 %.
  - `missing_alert` : pas d'alerte alors que la probabilité dépasse 90 %.

  Seules les anomalies sont envoyées dans `weather_anomalies` et dans `/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.
