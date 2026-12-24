// Prints one line per partition count: the partition each Go client's own code picks for each key.
package main

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"os"
	"strconv"
	"strings"

	"github.com/IBM/sarama"
	"github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

func fnv32a(b []byte) uint32 { h := fnv.New32a(); h.Write(b); return h.Sum32() }

func fromSarama(p sarama.Partitioner) func([]byte, int) int {
	return func(k []byte, n int) int {
		r, err := p.Partition(&sarama.ProducerMessage{Key: sarama.ByteEncoder(k)}, int32(n))
		if err != nil {
			panic(err)
		}
		return int(r)
	}
}

func fromKafkaGo(b kafka.Balancer) func([]byte, int) int {
	return func(k []byte, n int) int {
		ids := make([]int, n)
		for i := range ids {
			ids[i] = i
		}
		return b.Balance(kafka.Message{Key: k}, ids...)
	}
}

func fromFranz(p kgo.Partitioner) func([]byte, int) int {
	t := p.ForTopic("t")
	return func(k []byte, n int) int { return t.Partition(&kgo.Record{Key: k}, n) }
}

func main() {
	pick := map[string]func([]byte, int) int{
		"sarama-hash":      fromSarama(sarama.NewHashPartitioner("t")),
		"sarama-reference": fromSarama(sarama.NewReferenceHashPartitioner("t")),
		"sarama-crc":       fromSarama(sarama.NewConsistentCRCHashPartitioner("t")),
		"sarama-customcrc": fromSarama(sarama.NewCustomHashPartitioner(crc32.NewIEEE)("t")),
		"sarama-murmur2":   fromSarama(sarama.NewMurmur2Partitioner("t")),
		"kafkago-hash":     fromKafkaGo(&kafka.Hash{}),
		"kafkago-ref":      fromKafkaGo(&kafka.ReferenceHash{}),
		"kafkago-crc32":    fromKafkaGo(kafka.CRC32Balancer{Consistent: true}),
		"kafkago-murmur2":  fromKafkaGo(kafka.Murmur2Balancer{Consistent: true}),
		"franz-default":    fromFranz(kgo.StickyKeyPartitioner(nil)),
		"franz-sarama":     fromFranz(kgo.StickyKeyPartitioner(kgo.SaramaHasher(fnv32a))),
		"franz-compat":     fromFranz(kgo.StickyKeyPartitioner(kgo.SaramaCompatHasher(fnv32a))),
	}[os.Args[3]]
	f, err := os.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	var keys [][]byte
	for s := bufio.NewScanner(f); s.Scan(); {
		k, err := hex.DecodeString(s.Text())
		if err != nil {
			panic(err)
		}
		keys = append(keys, k)
	}
	for _, c := range strings.Split(os.Args[2], ",") {
		n, _ := strconv.Atoi(c)
		var out []string
		for _, k := range keys {
			out = append(out, strconv.Itoa(pick(k, n)))
		}
		fmt.Println(strings.Join(out, ","))
	}
}
