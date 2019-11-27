For this project we will require the following environments up and running 
* Zookeeper
* Kafka
* Schema Registry
* Landoop - Schema Registry UI 
* Spark - scala 
 
I have installed all the environments manually using ZIP and TAR archives. For people who want to set up the environment using docker, Please use the [docker-compose.yaml](https://github.com/shreeraman96/spark_kafka_schemaRegistry/blob/master/src/main/resources/docker-compose.yml) available in the GitHub repository. The setup given here is for a basic standalone single node setup. 

### Zookeeper: 

`curl -O http://packages.confluent.io/archive/5.3/confluent-5.3.1-2.12.tar.gz`

`tar xzf confluent-5.3.1-2.12.tar.gz`

Navigate to  `/etc/kafka/zookeeper.properties`

Make sure you have the following configuration:

    dataDir=/tmp/zookeeper
    clientPort=2181
    maxClientCnxns=0

To start zookeeper:

    <path-to-confluent-dir>/bin/zookeeper-server-start  
    <path-to-confluent-dir>/etc/kafka/zookeeper.properties

### kafka:

Navigate to `/etc/kafka/server.properties`

Find the following properties in the file and make the following changes:

    broker.id=0
    port=9092
    host.name=localhost

#### connect to the zookeeper
    zookeeper.connect=localhost:2181 

To start the kafka:

    <path-to-confluent>/bin/kafka-server-start <path-to-confluent>/etc/kafka/server.properties

### Schema Registry:

Navigate to `/etc/schema-registry/schema-registry.properties`

Make sure you have the following settings:

port on which other platform listens to schema registry

    listeners=http://0.0.0.0:8081

Kafka connection url
    kafkastore.connection.url=localhost:2181
    kafkastore.topic=_schemas
    debug=true
    access.control.allow.methods=GET,POST,PUT,OPTIONS
    access.control.allow.origin=*

To start schema registry:

    <path-to-confluent>/bin/schema-registry-start <path-to-confluent>/etc/schema-registry/schema-registry.properties

**Windows users can use the following commands to start the servers: **

    <path-to-confluent-dir>\bin\windows\zookeeper-server-start <path-to-confluent-dir>\etc\kafka\zookeeper.properties

    <path-to-confluent-dir>\bin\windows\kafka-server-start <path-to-confluent-dir>\etc\kafka\server.properties

    <path-to-confluent-dir>\bin\windows\schema-registry-start <path-to-confluent-dir>\etc\schema-registry\schema-registry.properties

### Schema registry UI:

    git clone https://github.com/Landoop/schema-registry-ui.git
    cd schema-registry-ui
    npm install
    npm start

The web UI will be available at http://localhost:8080

For setting up spark please follow the instructions in the below link: 

https://intellipaat.com/blog/tutorial/spark-tutorial/downloading-spark-and-getting-started/

Windows users can use any of the two below links: 

https://www.ics.uci.edu/~shantas/Install_Spark_on_Windows10.pdf

https://dzone.com/articles/working-on-apache-spark-on-windows
