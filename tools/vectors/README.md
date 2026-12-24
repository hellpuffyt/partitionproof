# Where tests/vectors.json comes from

`generate.py` asks the clients' own code for the partition of each key and records the answer. No broker is needed.

```sh
mkdir work && cd work
python3 -m venv v && v/bin/pip install confluent-kafka==2.16.2
mkdir js && (cd js && npm init -y && npm install --ignore-scripts kafkajs@2.2.4)
base=https://repo1.maven.org/maven2/org
curl -fLo kafka-clients.jar $base/apache/kafka/kafka-clients/4.1.0/kafka-clients-4.1.0.jar
curl -fLo kafka-clients-2.3.1.jar $base/apache/kafka/kafka-clients/2.3.1/kafka-clients-2.3.1.jar
curl -fLo slf4j.jar $base/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar
mkdir go && cp ../tools/vectors/main.go go/
(cd go && go mod init vec && go get github.com/IBM/sarama@v1.62.0 github.com/segmentio/kafka-go@v0.4.51 \
  github.com/twmb/franz-go@v1.22.5 && go mod tidy && go build -o vec .)
cd ..
NODE_PATH=work/js/node_modules work/v/bin/python tools/vectors/generate.py work
```

It needs Python, Node.js, Go and Java 17 or later. If `java` is not on your PATH, give it as a second argument.

`tools/demo/record.py` uses the same folder. It writes the topics in `examples/` and `tests/mixed.*` with real
producers.

The clients are not part of this repository. Their licences: Apache Kafka, confluent-kafka, Apache 2.0; librdkafka,
BSD 2-Clause; kafkajs, Sarama, kafka-go, SLF4J, MIT; franz-go, BSD 3-Clause.
