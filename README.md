# Event Driven Architecture avec Kafka et Spring Cloud Stream — Guide complet

Ce guide couvre tout le TP **sans avoir besoin de regarder la vidéo** :

1. Installer Kafka en local (Zookeeper + Kafka server) et le tester en console.
2. Lancer Kafka avec Docker (docker-compose) et le tester en console.
3. Construire une application **Spring Cloud Stream** avec :
   - un **Producer** Kafka exposé par un REST Controller,
   - un **Consumer** Kafka,
   - un **Supplier** Kafka,
   - un traitement **Kafka Streams** (Data Analytics en temps réel),
   - une **page web** qui affiche les résultats en temps réel.

---

## Table des matières

- [0. Notions à connaître](#0-notions-à-connaître)
- [1. Kafka en local (sans Docker)](#1-kafka-en-local-sans-docker)
- [2. Kafka avec Docker](#2-kafka-avec-docker)
- [3. Application Spring Cloud Stream](#3-application-spring-cloud-stream)
  - [3.1 Créer le projet](#31-créer-le-projet)
  - [3.2 L'entité PageEvent](#32-lentité-pageevent)
  - [3.3 Producer via REST Controller (StreamBridge)](#33-producer-via-rest-controller-streambridge)
  - [3.4 Consumer](#34-consumer)
  - [3.5 Supplier](#35-supplier)
  - [3.6 Kafka Streams : Data Analytics](#36-kafka-streams--data-analytics)
  - [3.7 Endpoint temps réel /analytics (SSE)](#37-endpoint-temps-réel-analytics-sse)
  - [3.8 Page web temps réel](#38-page-web-temps-réel)
  - [3.9 application.properties](#39-applicationproperties)
  - [3.10 Lancer et tester](#310-lancer-et-tester)
- [4. Dépannage](#4-dépannage)
- [5. Récapitulatif des commandes](#5-récapitulatif-des-commandes)

---

## 0. Notions à connaître

| Terme | Signification |
|---|---|
| **Broker** | Un serveur Kafka. Il stocke les messages. |
| **Topic** | Une « file » nommée dans laquelle on publie des messages (ex : `R1`). |
| **Producer** | Programme qui **écrit** des messages dans un topic. |
| **Consumer** | Programme qui **lit** les messages d'un topic. |
| **Consumer group** | Des consumers qui partagent le travail. Chaque message est lu par un seul membre du groupe. |
| **Zookeeper** | Service qui coordonne les brokers (Kafka ≤ 3.x). Kafka 4.x l'a remplacé par **KRaft**. |
| **Spring Cloud Stream** | Framework Spring qui relie des fonctions Java (`Consumer`, `Supplier`, `Function`) à des topics par simple configuration. |
| **Binding** | Le lien entre une fonction et un topic. Nom : `<nomFonction>-in-0` (entrée) ou `<nomFonction>-out-0` (sortie). |
| **Kafka Streams** | Librairie de traitement de flux en continu (filtrer, grouper, compter, fenêtrer…). |

**Architecture de l'application :**

```
                      GET /publish/R1/P1
   Navigateur ───────────────────────────► RestController ──StreamBridge──► [topic R1] ──► pageEventConsumer (affiche dans la console)

   pageEventSupplier (toutes les 1 s) ──────────────────────────────────► [topic R2]
                                                                               │
                                                                               ▼
                                                     kStreamFunction (Kafka Streams)
                                                     filtre durée > 100 ms
                                                     groupe par page, compte par fenêtre de 5 s
                                                       │                          │
                                                       ▼                          ▼
                                                 [topic R4]          state store "page-count"
                                                                               │
                                     GET /analytics (Server-Sent Events) ◄─────┘
                                                       │
                                                       ▼
                                      index.html (graphique Smoothie temps réel)
```

**Prérequis :** Java 17+ (testé avec Java 21), Maven (ou IntelliJ, qui l'inclut), Docker Desktop pour la partie 2.

---

## 1. Kafka en local (sans Docker)

### 1.1 Télécharger Kafka

1. Va sur <https://kafka.apache.org/downloads>.
2. Télécharge une version **3.x** (ex : **3.9.1**, binaire *Scala 2.13*) : `kafka_2.13-3.9.1.tgz`.
   > ⚠️ Kafka **4.x ne contient plus Zookeeper**. Comme le TP demande de démarrer Zookeeper, prends une version 3.x.
3. Extrais l'archive dans un chemin **court et sans espaces**, par exemple `C:\kafka`.
   > Sous Windows, un chemin long provoque l'erreur `The input line is too long`.

Structure obtenue :

```
C:\kafka
 ├── bin\windows\   ← scripts .bat (Windows)
 ├── bin\           ← scripts .sh (Linux / macOS)
 └── config\        ← zookeeper.properties, server.properties
```

### 1.2 Démarrer Zookeeper (terminal 1)

```bat
cd C:\kafka
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
```

Linux / macOS : `bin/zookeeper-server-start.sh config/zookeeper.properties`

Zookeeper écoute sur le port **2181**. Laisse ce terminal ouvert.

### 1.3 Démarrer le serveur Kafka (terminal 2)

```bat
cd C:\kafka
bin\windows\kafka-server-start.bat config\server.properties
```

Linux / macOS : `bin/kafka-server-start.sh config/server.properties`

Le broker écoute sur le port **9092**. Laisse ce terminal ouvert.

### 1.4 Tester avec le consumer et le producer console

**Terminal 3 : consumer** (il attend les messages du topic `R1`) :

```bat
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic R1
```

**Terminal 4 : producer** (chaque ligne tapée devient un message) :

```bat
bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic R1
> Hello
> Kafka fonctionne !
```

✅ Les messages tapés dans le terminal 4 s'affichent dans le terminal 3.

Commandes utiles :

```bat
:: Lister les topics
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --list

:: Créer un topic explicitement
bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic R1 --partitions 1 --replication-factor 1

:: Relire tous les messages depuis le début
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic R1 --from-beginning
```

> Par défaut, Kafka crée automatiquement un topic dès qu'on écrit dedans (`auto.create.topics.enable=true`).

**Arrêt :** `Ctrl+C` dans le terminal Kafka, **puis** dans le terminal Zookeeper.

---

## 2. Kafka avec Docker

Référence : <https://developer.confluent.io/quickstart/kafka-docker/>

> ⚠️ Arrête d'abord le Kafka local de la partie 1 : les deux utilisent les ports 2181 et 9092.

### 2.1 Créer le fichier `docker-compose.yml`

Fichier à la racine du projet ([docker-compose.yml](docker-compose.yml)) :

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.1
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  broker:
    image: confluentinc/cp-kafka:7.6.1
    container_name: broker
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: "zookeeper:2181"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://broker:29092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

**Pourquoi deux listeners ?**
- `PLAINTEXT://localhost:9092` est l'adresse donnée aux clients **de ta machine** (l'application Spring, IntelliJ…).
- `PLAINTEXT_INTERNAL://broker:29092` est l'adresse utilisée **à l'intérieur du réseau Docker** (entre conteneurs).

### 2.2 Démarrer les conteneurs

```bash
docker compose up -d
docker ps          # vérifier que "zookeeper" et "broker" sont Up
```

(Avec une ancienne version de Docker : `docker-compose up -d`.)

### 2.3 Tester avec le producer et le consumer console

Les outils Kafka se trouvent **dans** le conteneur `broker` (sans l'extension `.sh`).

**Terminal 1 : consumer**

```bash
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R1
```

**Terminal 2 : producer**

```bash
docker exec -it broker kafka-console-producer --bootstrap-server broker:9092 --topic R1
> Hello from Docker
```

✅ Le message apparaît dans le terminal 1.

Autres commandes :

```bash
docker exec -it broker kafka-topics --bootstrap-server broker:9092 --list
docker compose logs -f broker      # logs du broker
docker compose down                # arrêter et supprimer les conteneurs
```

> **Variante sans Zookeeper (KRaft)** : le quickstart Confluent actuel utilise un seul conteneur `apache/kafka` en mode KRaft. Ça marche aussi avec l'application ci-dessous. Le TP demande Zookeeper, d'où ce compose.

---

## 3. Application Spring Cloud Stream

Le code complet est dans [kafka-spring-cloud-stream/](kafka-spring-cloud-stream/).

```
kafka-spring-cloud-stream
├── pom.xml
└── src/main
    ├── java/ma/enset/kafka
    │   ├── KafkaSpringCloudStreamApplication.java
    │   ├── entities/PageEvent.java          ← l'événement
    │   ├── web/PageEventController.java     ← Producer REST + endpoint /analytics
    │   └── handlers/PageEventHandler.java   ← Consumer, Supplier, Kafka Streams
    └── resources
        ├── application.properties           ← liaison fonctions ↔ topics
        └── static/index.html                ← page web temps réel
```

### 3.1 Créer le projet

Sur <https://start.spring.io> (ou *New Project → Spring Initializr* dans IntelliJ) :

- Project : **Maven**, Language : **Java**, Java : **21** (ou 17)
- Spring Boot : **3.5.x**
- Group : `ma.enset`, Artifact : `kafka-spring-cloud-stream`
- Dependencies :
  - **Spring Web**
  - **Cloud Stream**
  - **Spring for Apache Kafka Streams** (ajoute le binder Kafka Streams)
  - (Lombok si tu veux ; ce projet utilise un `record` Java et n'en a pas besoin.)

Vérifie que le `pom.xml` contient bien ces dépendances (voir [pom.xml](kafka-spring-cloud-stream/pom.xml)) :

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream-binder-kafka</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-stream-binder-kafka-streams</artifactId>
</dependency>
<dependency>
    <groupId>io.projectreactor</groupId>
    <artifactId>reactor-core</artifactId>
</dependency>
```

et la BOM Spring Cloud :

```xml
<properties>
    <java.version>21</java.version>
    <spring-cloud.version>2025.0.0</spring-cloud.version>
</properties>
...
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-dependencies</artifactId>
            <version>${spring-cloud.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

> **Les deux binders :** `binder-kafka` gère les fonctions classiques (`Consumer<PageEvent>`, `Supplier<PageEvent>`, `StreamBridge`). `binder-kafka-streams` gère les fonctions qui manipulent des `KStream`. Spring choisit le bon binder d'après la signature de la fonction.

### 3.2 L'entité PageEvent

[PageEvent.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/entities/PageEvent.java)

```java
package ma.enset.kafka.entities;

import java.util.Date;

public record PageEvent(String name, String user, Date date, long duration) {
}
```

Un événement représente « l'utilisateur `user` a visité la page `name` à la date `date` pendant `duration` ms ». Spring le convertit automatiquement en JSON quand il l'envoie à Kafka.

### 3.3 Producer via REST Controller (StreamBridge)

`StreamBridge` permet d'envoyer un message vers **n'importe quel topic** depuis du code impératif (ici une méthode REST).

[PageEventController.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/web/PageEventController.java)

```java
@RestController
public class PageEventController {

    private final StreamBridge streamBridge;
    private final InteractiveQueryService interactiveQueryService;

    public PageEventController(StreamBridge streamBridge, InteractiveQueryService interactiveQueryService) {
        this.streamBridge = streamBridge;
        this.interactiveQueryService = interactiveQueryService;
    }

    @GetMapping("/publish/{topic}/{name}")
    public PageEvent publish(@PathVariable String topic, @PathVariable String name) {
        PageEvent pageEvent = new PageEvent(
                name,
                Math.random() > 0.5 ? "U1" : "U2",
                new Date(),
                new Random().nextInt(9000));
        streamBridge.send(topic, pageEvent);   // ← publication dans Kafka
        return pageEvent;
    }
    // ... /analytics : voir 3.7
}
```

Test : `http://localhost:8080/publish/R1/P1` publie un événement « page P1 » dans le topic `R1`.

### 3.4 Consumer

Avec Spring Cloud Stream, un consumer est simplement un **bean** de type `java.util.function.Consumer`.

[PageEventHandler.java](kafka-spring-cloud-stream/src/main/java/ma/enset/kafka/handlers/PageEventHandler.java)

```java
@Bean
public Consumer<PageEvent> pageEventConsumer() {
    return input -> {
        System.out.println("**************** CONSUMER ****************");
        System.out.println(input);
        System.out.println("******************************************");
    };
}
```

- Le binding créé s'appelle **`pageEventConsumer-in-0`**.
- On le relie au topic `R1` dans `application.properties` :
  `spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=R1`
- Spring désérialise le JSON en `PageEvent` tout seul.

### 3.5 Supplier

Un `Supplier` est appelé **automatiquement et périodiquement** par un poller (toutes les secondes par défaut). Chaque valeur retournée est publiée dans le topic de sortie.

```java
@Bean
public Supplier<PageEvent> pageEventSupplier() {
    return () -> new PageEvent(
            Math.random() > 0.5 ? "P1" : "P2",
            Math.random() > 0.5 ? "U1" : "U2",
            new Date(),
            new Random().nextInt(9000));
}
```

- Binding : **`pageEventSupplier-out-0`** → topic `R2`.
- Fréquence : `spring.cloud.stream.poller.fixed-delay=1000` (en ms).

C'est un **générateur de trafic** : il simule des visites en continu sur P1 et P2, qui alimentent l'analyse temps réel.

### 3.6 Kafka Streams : Data Analytics

Une `Function<KStream<...>, KStream<...>>` est prise en charge par le binder Kafka Streams. Elle lit `R2` et écrit dans `R4`.

```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
    return input -> input
            .filter((k, v) -> v.duration() > 100)                       // 1. garder les visites > 100 ms
            .map((k, v) -> new KeyValue<>(v.name(), 0L))                // 2. la clé devient le nom de la page
            .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))   // 3. grouper par page
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5))) // 4. fenêtres de 5 s
            .count(Materialized.as("page-count"))                       // 5. compter + stocker dans le store "page-count"
            .toStream()
            .map((k, v) -> new KeyValue<>(k.key(), v));                 // 6. clé Windowed<String> → String
}
```

Étape par étape :

| Étape | Rôle |
|---|---|
| `filter` | Ignore les visites trop courtes (≤ 100 ms). |
| `map` | Remplace la clé du message par le nom de la page (`P1`, `P2`). |
| `groupByKey` | Regroupe les messages par page. Les `Serdes` indiquent comment (dé)sérialiser clé et valeur. |
| `windowedBy` | Découpe le temps en fenêtres de 5 secondes. |
| `count(Materialized.as("page-count"))` | Compte les visites par page et par fenêtre, et **matérialise** le résultat dans un *state store* local nommé `page-count`. |
| `toStream().map(...)` | Retransforme la table en flux et publie `P1 → 12` dans `R4`. |

Bindings : `kStreamFunction-in-0` → `R2` et `kStreamFunction-out-0` → `R4`.

### 3.7 Endpoint temps réel /analytics (SSE)

Le state store `page-count` peut être **interrogé directement** (Interactive Queries). L'endpoint renvoie un flux **Server-Sent Events** : chaque seconde, il lit les compteurs des 5 dernières secondes et les pousse au navigateur.

```java
@GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<Map<String, Long>> analytics() {
    return Flux.interval(Duration.ofSeconds(1))
            .map(sequence -> {
                Map<String, Long> stringLongMap = new HashMap<>();
                ReadOnlyWindowStore<String, Long> windowStore =
                        interactiveQueryService.getQueryableStore("page-count", QueryableStoreTypes.windowStore());
                Instant now = Instant.now();
                Instant from = now.minusMillis(5000);
                try (KeyValueIterator<Windowed<String>, Long> fetchAll = windowStore.fetchAll(from, now)) {
                    while (fetchAll.hasNext()) {
                        KeyValue<Windowed<String>, Long> next = fetchAll.next();
                        stringLongMap.put(next.key.key(), next.value);
                    }
                }
                return stringLongMap;
            });
}
```

Le navigateur reçoit des lignes du type :

```
data:{"P1":3,"P2":2}

data:{"P1":4,"P2":2}
```

### 3.8 Page web temps réel

[index.html](kafka-spring-cloud-stream/src/main/resources/static/index.html) est placée dans `src/main/resources/static/` : Spring Boot la sert sur `http://localhost:8080/`.

Elle utilise la librairie **Smoothie Charts** pour un graphique qui défile, et un `EventSource` pour recevoir le flux SSE :

```html
<script src="https://cdn.jsdelivr.net/npm/smoothie@1.36.1/smoothie.js"></script>
<canvas id="chart2" width="900" height="350"></canvas>
<script>
    const pages = ["P1", "P2"];
    const colors = [
        { stroke: 'rgba(0, 255, 0, 1)',   fill: 'rgba(0, 255, 0, 0.2)' },
        { stroke: 'rgba(255, 99, 71, 1)', fill: 'rgba(255, 99, 71, 0.2)' }
    ];
    const series = {};
    const chart = new SmoothieChart({ tooltip: true, minValue: 0 });
    chart.streamTo(document.getElementById("chart2"), 500);

    pages.forEach((p, i) => {
        series[p] = new TimeSeries();
        chart.addTimeSeries(series[p], { strokeStyle: colors[i].stroke, fillStyle: colors[i].fill, lineWidth: 3 });
    });

    const eventSource = new EventSource("/analytics");
    eventSource.addEventListener("message", (event) => {
        const data = JSON.parse(event.data);           // {"P1": 3, "P2": 2}
        const now = Date.now();
        pages.forEach(p => series[p].append(now, data[p] || 0));
    });
</script>
```

### 3.9 application.properties

C'est ici qu'on **relie chaque fonction à un topic**.

[application.properties](kafka-spring-cloud-stream/src/main/resources/application.properties)

```properties
spring.application.name=kafka-spring-cloud-stream
server.port=8080

# Adresse du broker Kafka
spring.cloud.stream.kafka.binder.brokers=localhost:9092
spring.cloud.stream.kafka.streams.binder.brokers=localhost:9092

# Fonctions à activer (séparées par ;)
spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStreamFunction

# Consumer : lit le topic R1
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=R1
spring.cloud.stream.bindings.pageEventConsumer-in-0.group=g1

# Supplier : écrit dans R2 (une fois par seconde)
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=R2
spring.cloud.stream.poller.fixed-delay=1000

# Kafka Streams : lit R2 -> écrit R4
spring.cloud.stream.bindings.kStreamFunction-in-0.destination=R2
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=R4
spring.cloud.stream.kafka.streams.binder.application-id=page-analytics
# Publier les résultats chaque seconde (au lieu de 30 s par défaut)
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
```

**Règle de nommage des bindings :** `<nomDuBean>-in-<index>` / `<nomDuBean>-out-<index>`.
Sans `destination`, Spring utilise le nom du binding comme nom de topic (ex : `pageEventConsumer-in-0`).

### 3.10 Lancer et tester

**1. Kafka doit tourner** (partie 1 ou partie 2).

**2. Lancer l'application**

- IntelliJ : clic droit sur `KafkaSpringCloudStreamApplication` → *Run*.
- Ou en ligne de commande :

```bash
cd kafka-spring-cloud-stream
mvn spring-boot:run
# ou bien
mvn package -DskipTests
java -jar target/kafka-spring-cloud-stream-0.0.1-SNAPSHOT.jar
```

**3. Tester le Producer REST + le Consumer**

Ouvre `http://localhost:8080/publish/R1/P1`. Le navigateur affiche l'événement publié :

```json
{"name":"P1","user":"U2","date":"2026-11-08T21:40:12.345+00:00","duration":4521}
```

et la console de l'application affiche, grâce au consumer :

```
**************** CONSUMER ****************
PageEvent[name=P1, user=U2, date=Sun Nov 08 22:40:12 CET 2026, duration=4521]
******************************************
```

On peut aussi vérifier avec le consumer console Kafka :

```bash
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R1
```

**4. Tester le Supplier** (un message par seconde dans R2) :

```bash
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R2
```

**5. Tester Kafka Streams** (résultats dans R4, clé = page, valeur = compteur `Long`) :

```bash
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R4 \
  --property print.key=true \
  --property key.separator=" : " \
  --value-deserializer org.apache.kafka.common.serialization.LongDeserializer
```

Sortie typique : `P1 : 3`, `P2 : 2`, `P1 : 4`…

> Sans `--value-deserializer LongDeserializer`, les valeurs apparaissent comme des caractères bizarres : c'est normal, ce sont des `Long` binaires.

**6. Le flux SSE brut** : `http://localhost:8080/analytics` (ou `curl -N http://localhost:8080/analytics`).

**7. La page web temps réel** : `http://localhost:8080/`. Deux courbes (P1 en vert, P2 en rouge) défilent et montrent le nombre de visites par page sur les 5 dernières secondes.

---

## 4. Dépannage

| Problème | Cause / Solution |
|---|---|
| `The input line is too long` (Windows) | Le dossier Kafka a un chemin trop long. Déplace-le dans `C:\kafka`. |
| `zookeeper-server-start.bat` introuvable | Tu as téléchargé Kafka 4.x, qui n'a plus Zookeeper. Prends une 3.x ou utilise KRaft. |
| `Connection to node -1 (localhost:9092) could not be established` | Kafka n'est pas démarré, ou `KAFKA_ADVERTISED_LISTENERS` est mal configuré. |
| Port 9092 / 2181 déjà utilisé | Un autre Kafka tourne déjà (le local ou Docker). Arrête-en un. |
| Kafka local plante au redémarrage sous Windows | Supprime les dossiers de logs (`C:\tmp\kafka-logs` et `C:\tmp\zookeeper`) puis relance. |
| `/analytics` renvoie une erreur au démarrage | Le state store n'est prêt que quand Kafka Streams est en état `RUNNING`. Attends quelques secondes. |
| Le graphique reste à 0 | Vérifie que le supplier publie dans R2 (consumer console sur R2) et que `kStreamFunction` est bien dans `spring.cloud.function.definition`. |
| Le Consumer ne reçoit rien | Le binding doit s'appeler exactement `pageEventConsumer-in-0` (même nom que la méthode `@Bean`). |
| `ERROR ... Failed to change permissions for the directory ...\kafka-streams` (Windows) | Sans gravité : Kafka Streams ne peut pas appliquer de permissions POSIX sous Windows. L'application fonctionne quand même. |
| `WARN ... page-analytics-page-count-repartition=UNKNOWN_TOPIC_OR_PARTITION` au démarrage | Normal : Kafka Streams crée son topic interne de repartitionnement. Le message disparaît après quelques secondes. |
| `WARN ... LEADER_NOT_AVAILABLE` avec le producer console | Normal au premier envoi dans un nouveau topic (création automatique en cours). |
| `/analytics` renvoie parfois `{}` | Une nouvelle fenêtre de 5 s vient de commencer et ne contient encore aucune visite. |
| Erreur de compatibilité au démarrage | Les versions Spring Boot et Spring Cloud doivent aller ensemble : Boot 3.5.x ↔ Cloud 2025.0.x. |

---

## 5. Récapitulatif des commandes

```bash
# --- Kafka local (Windows) ---
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
bin\windows\kafka-server-start.bat config\server.properties
bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic R1
bin\windows\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic R1

# --- Kafka Docker ---
docker compose up -d
docker exec -it broker kafka-console-consumer --bootstrap-server broker:9092 --topic R1
docker exec -it broker kafka-console-producer --bootstrap-server broker:9092 --topic R1
docker exec -it broker kafka-topics --bootstrap-server broker:9092 --list
docker compose down

# --- Application ---
cd kafka-spring-cloud-stream && mvn spring-boot:run
#   http://localhost:8080/publish/R1/P1   -> Producer REST (+ Consumer en console)
#   http://localhost:8080/analytics       -> Flux SSE des statistiques
#   http://localhost:8080/                -> Graphique temps réel
```
