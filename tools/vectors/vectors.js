// Prints one line per partition count: the partition kafkajs' own partitioner picks for each key.
const { Partitioners } = require('kafkajs')
const [file, counts, name] = process.argv.slice(2)
const keys = require('fs').readFileSync(file, 'utf8').split('\n').slice(0, -1).map(k => Buffer.from(k, 'hex'))
const pick = Partitioners[name]()
for (const n of counts.split(',')) {
  const partitionMetadata = Array.from({ length: +n }, (_, i) => ({ partitionId: i, leader: 1 }))
  console.log(keys.map(key => pick({ topic: 't', partitionMetadata, message: { key } })).join(','))
}
