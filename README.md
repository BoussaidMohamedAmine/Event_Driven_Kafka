# Event Driven Architecture — Kafka & Spring Cloud Stream

![Graphique temps réel des visites P1 et P2](docs/images/dashboard.png)

Application événementielle avec **Kafka** et **Spring Cloud Stream** : un producer REST, un consumer, un supplier, un traitement temps réel **Kafka Streams** et une page web qui affiche les résultats en direct.

## Architecture

```
GET /publish/R1/P1 ──► StreamBridge ──► [R1] ──► pageEventConsumer (console)

pageEventSupplier (1 msg/s) ──► [R2] ──► kStreamFunction ──► [R4]
                                             │ (compte par page, fenêtres de 5 s)
                                             ▼
                                    store "page-count" ──► GET /analytics (SSE) ──► index.html (graphique)
```

| Composant | Rôle | Fichier |
|---|---|---|
| Producer REST | Publie un `PageEvent` dans un topic via `StreamBridge` | [PageEventController.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/web/PageEventController.java) |
| Consumer | Lit `R1` et affiche les événements | [PageEventHandler.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/handlers/PageEventHandler.java) |
| Supplier | Génère un événement aléatoire par seconde dans `R2` | [PageEventHandler.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/handlers/PageEventHandler.java) |
| Kafka Streams | `R2` → filtre durée > 100 ms → compte par page sur 5 s → `R4` | [PageEventHandler.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/handlers/PageEventHandler.java) |
| Analytics SSE | Lit le store `page-count` chaque seconde et pousse les compteurs | [PageEventController.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/web/PageEventController.java) |
| Page web | Graphique temps réel (Smoothie Charts + `EventSource`) | [index.html](kafka-spring-cloud-stream/src/main/resources/static/index.html) |

La liaison fonctions ↔ topics se fait dans [application.properties](kafka-spring-cloud-stream/src/main/resources/application.properties), avec la convention `<nomDuBean>-in-0` / `<nomDuBean>-out-0`.

**Stack :** Java 21, Spring Boot 3.5.7, Spring Cloud 2025.0.0, Kafka (Confluent 7.6.1).

## 1. Kafka en local

Télécharger une version **3.x** sur <https://kafka.apache.org/downloads> (Kafka 4.x n'a plus Zookeeper) et l'extraire dans `C:\kafka` (chemin court).

```bat
:: Terminal 1 : Zookeeper
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
:: Terminal 2 : Kafka
bin\windows\kafka-server-start.bat config\server.properties
:: Terminal 3 : consumer
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic R1
:: Terminal 4 : producer (chaque ligne tapée est envoyée)
bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic R1
```

Sous Linux/macOS : mêmes scripts dans `bin/` avec l'extension `.sh`.

## 2. Kafka avec Docker

Le fichier [docker-compose.yml](docker-compose.yml) lance Zookeeper (2181) et un broker (9092).

```bash
docker compose up -d
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R1
docker exec -it broker kafka-console-producer --bootstrap-server broker:9092 --topic R1
docker compose down
```

## 3. Lancer l'application

Kafka doit tourner (étape 1 ou 2), puis :

```bash
cd kafka-spring-cloud-stream
.\mvnw.cmd spring-boot:run     # Windows
./mvnw spring-boot:run         # Linux / macOS
```

Le Maven Wrapper (`mvnw`) télécharge Maven automatiquement au premier lancement : pas besoin de l'installer.

| URL | Résultat |
|---|---|
| <http://localhost:8080/publish/R1/P1> | Publie un événement dans `R1` (le consumer l'affiche dans la console) |
| <http://localhost:8080/analytics> | Flux SSE : `data:{"P1":3,"P2":2}` chaque seconde |
| <http://localhost:8080/> | Graphique temps réel des visites P1 / P2 |

### Résultats

Le graphique en haut de cette page (`http://localhost:8080/`) montre le nombre de visites de P1 (vert) et P2 (rouge) sur la fenêtre de 5 s en cours.

**Flux SSE brut** (`http://localhost:8080/analytics`) : une ligne par seconde ; `{}` marque le début d'une nouvelle fenêtre de 5 s.

![Flux Server-Sent Events de /analytics](docs/images/analytics-sse.png)

Vérifier les topics :

```bash
# Supplier (R2)
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R2
# Résultats Kafka Streams (R4) : clé = page, valeur = Long
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R4 \
  --property print.key=true --value-deserializer org.apache.kafka.common.serialization.LongDeserializer
```

## Dépannage

| Problème | Solution |
|---|---|
| `The input line is too long` (Windows) | Déplacer Kafka dans `C:\kafka`. |
| `zookeeper-server-start.bat` introuvable | Kafka 4.x : prendre une version 3.x. |
| Port 9092 / 2181 occupé | Un autre Kafka tourne (local ou Docker) : en arrêter un. |
| `Failed to change permissions ... kafka-streams` | Sans gravité sous Windows. |
| `UNKNOWN_TOPIC_OR_PARTITION` / `LEADER_NOT_AVAILABLE` au démarrage | Normal : création automatique des topics. |
| `/analytics` renvoie `{}` | Une nouvelle fenêtre de 5 s vient de commencer. |
