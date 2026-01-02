# Lab 5 : Spark Structured Streaming avec Docker, Hadoop et Spark

## Objectif de l’activité

Cette activité pratique montre comment mettre en place un pipeline de **Spark Structured Streaming** qui lit en continu des fichiers CSV stockés dans **HDFS** et affiche les données sur la console.

L’architecture repose sur :
- Un mini-cluster **Hadoop** (HDFS + YARN) lancé avec **Docker**.
- Un cluster **Spark standalone** (spark-master + spark-worker).
- Une application Java (`Main.java`) qui lit des commandes clients depuis `hdfs://namenode:8020/data` et les écrit en streaming sur la console.

---

## Structures

- Docker et `docker-compose` installés.
- Les fichiers du projet :
  - `Main.java`
  - `docker-compose.yaml`
  - `config`
  - Fichiers CSV d’exemple : `orders1.csv`, `orders2.csv`, `orders3.csv`

![](imgs/2026-01-03-00-37-20.png)

---

## Étapes détaillées

### 1. Démarrer le cluster Hadoop + Spark

Dans le dossier du projet :

```bash
docker compose up -d   # ou: docker-compose up -d
```

![](imgs/docker-compose.png)



Vérifie que les conteneurs tournent :

```bash
docker ps
```

![](imgs/docker-ps.png)

---

### 2. Copier les fichiers CSV dans le volume du namenode

Sur la machine (hôte), depuis le dossier du projet :

```bash
cp csv/orders*.csv volumes/namenode/
ls volumes/namenode
```
![](imgs/2026-01-03-00-22-07.png)

Le répertoire `volumes/namenode` est monté dans le conteneur namenode sur `/data`.

![](imgs/2026-01-03-00-22-55.png)

---

### 3. Mettre les fichiers dans HDFS

Entre dans le conteneur namenode :

```bash
docker exec -it spark_structured_streaming-namenode-1 bash
```

Dans ce conteneur :

```bash
hdfs dfs -mkdir -p /data
hdfs dfs -put -f /data/orders*.csv /data
hdfs dfs -ls /data
```

![](imgs/2026-01-03-00-27-56.png)

---

### 4. Compiler l’application Spark (création du JAR)

1. Copier `Main.java` depuis l’hôte vers le conteneur `spark-master` :

```bash
docker cp Main.java spark-master:/opt/spark/app/Main.java
```

![](imgs/2026-01-03-00-31-02.png)

2. Entrer dans le conteneur `spark-master` :

```bash
docker exec -it spark-master bash
```

3. Compiler et créer le JAR :

```bash
mkdir -p /opt/spark/app/classes
cd /opt/spark/app

# Compilation 
javac -cp "/opt/spark/jars/*" -d classes Main.java

# Création du JAR
jar cf bigdata-streaming.jar -C classes .

# Vérification
jar tf bigdata-streaming.jar | grep Main
```
![](imgs/2026-01-03-00-32-39.png)

---

### 5. Lancer le job Spark Structured Streaming

Dans le conteneur `spark-master` :

```bash
docker exec -it spark-master bash
cd /opt/spark/app

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --class Main \
  /opt/spark/app/bigdata-streaming.jar
```

L’application :
- crée une `SparkSession`,<br>
  ![](imgs/2026-01-03-00-34-56.png)
- définit un schéma pour les commandes (`order_id`, `client_id`, `client_name`, `product`, `quantity`, `price`, `order_date`, `status`, `total`),<br>
![](imgs/2026-01-03-00-35-26.png)
- lit en streaming les fichiers CSV de `hdfs://namenode:8020/data`,
- affiche les données sur la console.<br>

![](imgs/2026-01-03-00-35-57.png)

Garde ce terminal ouvert : le job Structured Streaming reste actif et attend de nouvelles données.

![](imgs/2026-01-03-00-41-08.png)

![](imgs/2026-01-03-00-41-44.png)

---

### 6. Tester le comportement “streaming”

Tant que le job tourne, tu peux simuler l’arrivée de nouvelles données :

1. Sur ta machine (hôte), ajoute/modifie un CSV dans `volumes/namenode` (par exemple `orders4.csv`).

![](imgs/2026-01-03-00-50-51.png)

2. Dans le conteneur namenode :

```bash
docker exec -it lab5-spark-structured-streaming-namenode-1 bash
hdfs dfs -put -f /data/orders4.csv /data
```

![](imgs/2026-01-03-00-51-39.png)

3. Observe le terminal un nouveau micro-batch (Batch 1) est déclenché, et les nouvelles lignes apparaissent dans la sortie console.

![](imgs/2026-01-03-00-52-19.png)
---

## Conslusion

En résumé, cette activité pratique fait :
- stocker des fichiers de commandes dans HDFS,
- écrire et lancer un job Spark Structured Streaming qui lit ces fichiers en continu et les affiche,
- comprendre comment l’ajout de nouveaux fichiers déclenche des micro-batchs dans Spark.
