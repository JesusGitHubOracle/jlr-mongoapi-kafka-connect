# Oracle Autonomous AI JSON Database Streaming to Kafka

This repository illustrates an example of streaming order changes from an Autonomous AI JSON Database to a Kafka topic. Downstream applications such as inventory, analytics, email, and audit can consume the same topic.

The example also uses Kafka Connect with the official **MongoDB Kafka Source Connector** and the **Oracle API for MongoDB**

## Streaming Flow

```text
Oracle Autonomous AI JSON Database ➔ Oracle Database API for MongoDB ➔ Kafka Connect (MongoDB Source Connector 3.1.3) ➔ Kafka Topic ➔ Downstream Consumers (Inventory, Analytics, Email, Audit)
```

## Prerequisites

- [Oracle Autonomous AI Database](https://www.oracle.com/autonomous-database/) with [Oracle Database API for MongoDB](https://docs.oracle.com/en/cloud/paas/autonomous-database/serverless/adbsb/mongo-using-oracle-database-api-mongodb.html) enabled
- A dedicated ORDS-enabled database user. See  [Oracle API for MongoDB user setup](https://docs.oracle.com/en/database/oracle/mongodb-api/mgapi/users.html) for details
- [mongosh](https://www.mongodb.com/try/download/shell) for collection setup and generating orders changes.
- [Java 17 or Newer](https://www.oracle.com/java/technologies/downloads/) for the Kafka components.
- Apache Kafka 4.3.1 or newer : [Apache Kafka downloads](https://kafka.apache.org/downloads)
- Local ports `9092` for Kafka and `8083` for Kafka Connect.
- [MongoDB Kafka Connector  3.1.3](https://www.mongodb.com/docs/kafka-connector/current/) to publish order changes from Autonomous AI JSON into Kafka topics.

## Ensure Java 17 or Newer

Check the Java version in each terminal where you run Kafka or Kafka Connect.

```bash
java -version
```

If Java is missing or older than 17, install JDK 17 or newer. On macOS, you can select an installed JDK 17 with:

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

## Set Up Kafka

[Download](https://kafka.apache.org/downloads) and extract the **Apache Kafka 4.3.1** binary distribution for Scala 2.13 and extract it in the working folder, for example, `/Users/mongo-api`.

## Initialize Kafka Storage

From the Kafka installation directory, `kafka_2.13-4.3.1`
run the following once for a new local broker with an unformatted storage directory.

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

bin/kafka-storage.sh format \
  --standalone \
  -t "$KAFKA_CLUSTER_ID" \
  -c config/server.properties
```

NOTE: skip this step if the storage configured in `config/server.properties` is already formatted.

## Install the Official Kafka Connector

From the working folder, download the official MongoDB Kafka Connector 3.1.3 uber JAR from Maven Central.

```bash
mkdir -p plugins
curl --fail --location \
  --output plugins/mongo-kafka-connect-3.1.3-all.jar \
  https://repo.maven.apache.org/maven2/org/mongodb/kafka/mongo-kafka-connect/3.1.3/mongo-kafka-connect-3.1.3-all.jar
```

 See [MongoDB's installation guide](https://www.mongodb.com/docs/kafka-connector/current/introduction/install/) for details.

## Scripts and configuraton files
Copy the following files and directories to your working directory

- [`01-create-database-user.sql`](01-create-database-user.sql) creates the Oracle database user, enables ORDS for the schema, and grants the required privileges.

- [`reset-demo-user.sql`](reset-demo-user.sql) drops the database user.

- [`02-insert-orders.mongodb.js`](02-insert-orders.mongodb.js) creates and populates the orders collection. Run it before starting Kafka Connect.

- [`03-generate-order-changes.mongosh.js`](03-generate-order-changes.mongosh.js) inserts one test order, changes its status from `NEW` to `PAID`, and prints its unique ID for Kafka verification and cleanup. Run it after Kafka Connect is watching.

- The directory `scripts/`containts the Bash scripts to manage the Kafka components:

  | Task | Command |
  | --- | --- |
  | Start Kafka | `scripts/01-start-kafka.sh` |
  | Create the topic | `scripts/02-create-topic.sh` |
  | Start the consumer | `scripts/03-start-consumer.sh` |
  | Start Kafka Connect | `scripts/04-start-connect.sh` |
  | Stop the consumer | `scripts/05-stop-consumer.sh` |
  | Delete the topic and its records | `scripts/06-drop-topic.sh --yes` |
  | Stop Kafka | `scripts/07-stop-kafka.sh` |

- The broker and consumer run in the background. Their logs are `.run/kafka.log` and `.run/consumer.log`. Kafka Connect runs in the foreground with quiet logging enabled by default. Set `CONNECT_QUIET_LOGS=0` for full diagnostics. The stop scripts target processes started by the corresponding demo scripts. Stop Connect before deleting the topic.

- The directory `config/`  Kafka Connect reads its worker, source connector, and logging settings from here.
 [`config/connect-standalone.properties`](config/connect-standalone.properties) configures the standalone worker, Kafka address, offset file, and plugin path.
 [`config/mongodb-source-orders.properties`](config/mongodb-source-orders.properties) streams `shop.orders` to `mongo.orders.cdc` and reads `MONGODB_URI` from the shell environment.
 [`config/connect-quiet-log4j2.xml`](config/connect-quiet-log4j2.xml) configures logging for the documented `CONNECT_QUIET_LOGS=1` launch.

## Step 1: Start Kafka

In terminal `T1`, return to the working folder and start the broker.

```bash
scripts/01-start-kafka.sh
```

Check the broker log for startup errors.

```bash
tail -n 50 .run/kafka.log
```

## Step 2: Create the Kafka Topic

From the working folder:

```bash
scripts/02-create-topic.sh
```

If the topic already exists, the command keeps it.

Verify the topic:

```bash
"${KAFKA_HOME:-./kafka_2.13-4.3.1}/bin/kafka-topics.sh" \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic mongo.orders.cdc
```

## Step 3: Start a Kafka Consumer

In terminal `T2`, start the consumer from the working folder and follow its log.

```bash
scripts/03-start-consumer.sh
tail -f .run/consumer.log
```

Leave the consumer running before generating changes. It prints new records published to the topic.

## Step 4: Configure the Oracle MongoDB API URI

In terminal `T3`, from the working folder, set the Oracle Database API for MongoDB URI. Use the hostname, port, and connection options supplied for your Oracle MongoDB API endpoint.  

```bash
export MONGODB_URI='mongodb://USER:PASSWORD@HOST:PORT/shop?authMechanism=PLAIN&authSource=$external&ssl=true&retryWrites=false&loadBalanced=true'
```

The Kafka Connect source connector reads this value from the environment:

```properties
connection.uri=${env:MONGODB_URI}
```

## Step 5: Start Kafka Connect 

Connect to the same Oracle endpoint as the database user in `mongosh`. You can open a shell from terminal `T3` with `mongosh "$MONGODB_URI"`. Create the collection if it is missing, then enable change streams.

```javascript
use shop
if (!db.getCollectionNames().includes("orders")) {
  db.createCollection("orders");
}
db.runCommand({ collMod: "orders", enableChangeStream: {} })
```

Confirm the command returns `ok: 1`. Exit the shell with `exit` before starting Connect in `T3`.

In terminal `T3`, run the launcher from the working folder.

```bash
CONNECT_QUIET_LOGS=1 scripts/04-start-connect.sh
```

Wait for the source task to start before inserting an order.

```text
Created connector mongodb-source-orders
Watching for collection changes on 'shop.orders'
Source task finished initialization and start
```

Leave Kafka Connect running. From `T1` or another terminal, confirm the connector and task `0` both report `RUNNING`.

```bash
curl --fail --silent --show-error \
  http://localhost:8083/connectors/mongodb-source-orders/status
```

## Step 6: Generate Test Changes

Once the consumer is running and the Connect task reports `RUNNING`, open another terminal in the working folder. Set `MONGODB_URI` as in Step 4, using the same Oracle endpoint, then run:

```bash
mongosh "$MONGODB_URI" --file 03-generate-order-changes.mongosh.js
```

The script inserts one order into `shop.orders` with status `NEW`, then updates it to `PAID`. Use the printed test order ID to verify the Kafka events and remove the test order during cleanup.

## Step 7: Verify Kafka Output

In terminal `T2`, look for an event on `mongo.orders.cdc` with `operationType` set to `insert` and `fullDocument.orderId` matching the ID printed in Step 6. The insert should include `fullDocument.status` set to `NEW`. An abbreviated example follows.

```json
{
  "operationType": "insert",
  "fullDocument": {
    "orderId": "quiet-demo-1797327505000",
    "status": "NEW"
  }
}
```

For the update, look for `operationType: "update"` and match its `documentKey._id` to the insert. On the tested Oracle endpoint, the update included `fullDocument.status: "PAID"` and omitted `updateDescription`. If your endpoint returns a field delta, check `updateDescription.updatedFields.status` instead. The connector leaves update lookup unset, so the event reflects what the source returns.

## Troubleshooting

If no events appear in Kafka:

- Confirm Kafka is running on `localhost:9092`.
- Confirm the `mongo.orders.cdc` topic exists.
- Confirm `MONGODB_URI` points to the Oracle Database API for MongoDB endpoint.
- Confirm the connector logs show `Started MongoDB source task`.
- Insert or update documents after Kafka Connect has started, because `startup.mode=latest` listens for new changes.

## References

- [MongoDB Kafka Source Connector](https://www.mongodb.com/docs/kafka-connector/current/source-connector/)
- [MongoDB Kafka Source Connector Configuration Properties](https://www.mongodb.com/docs/kafka-connector/current/source-connector/configuration-properties/)
- [Oracle API for MongoDB - Feature Support](https://docs.oracle.com/en/database/oracle/mongodb-api/mgapi/support-mongodb-apis-operations-and-data-types-reference.html)
- [MongoDB Change Streams](https://www.mongodb.com/docs/manual/changeStreams/)
- [Apache Kafka Quickstart](https://kafka.apache.org/quickstart)

## Cleanup

1. Press `Ctrl+C` in the Kafka Connect terminal. If you are following the consumer log, press `Ctrl+C` there too, then run `scripts/05-stop-consumer.sh` from the working folder.
2. In the same `mongosh` database, remove the test order by its exact ID. Replace the example value with the ID printed in Step 6.

   ```javascript
   use shop
   db.orders.deleteOne({ orderId: "quiet-demo-1797327505000" })
   ```

3. In terminal `T3`, run `unset MONGODB_URI` to clear the shell variable.
4. To discard the topic and its records, run `scripts/06-drop-topic.sh --yes` while the broker is still running. This step is optional.
5. If you started Kafka with the provided script, stop it from the working folder.

   ```bash
   scripts/07-stop-kafka.sh
   ```

Kafka storage, connector offsets, and the Oracle collection remain available for another run. If you deleted the topic, recreate it before starting Connect again. Removing `orders` does not remove Kafka records that have already been published.
