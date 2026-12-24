// Writes one record per line of standard input, `timestamp key`, with the named kafkajs partitioner.
const { Kafka, Partitioners, logLevel } = require('kafkajs')
const [server, topic, name] = process.argv.slice(2)
const messages = require('fs').readFileSync(0, 'utf8').trim().split('\n').map(line => {
  const [timestamp, key] = line.split(' ')
  return { timestamp, key, value: 'x' }
})
const kafka = new Kafka({ brokers: [server], logLevel: logLevel.ERROR })
const producer = kafka.producer({ createPartitioner: Partitioners[name] })
producer.connect().then(() => producer.send({ topic, messages })).then(() => producer.disconnect())
