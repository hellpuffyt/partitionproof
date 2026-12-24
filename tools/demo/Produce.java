import java.util.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

/** Writes one record per line of standard input, `timestamp key`, with the Java client's default partitioner. */
class Produce {
    public static void main(String[] a) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", a[0]);
        p.put("key.serializer", StringSerializer.class);
        p.put("value.serializer", StringSerializer.class);
        p.put("enable.idempotence", "false");
        try (var producer = new KafkaProducer<String, String>(p); var in = new Scanner(System.in)) {
            while (in.hasNextLong())
                producer.send(new ProducerRecord<>(a[1], null, in.nextLong(), in.next(), "x")).get();
        }
    }
}
