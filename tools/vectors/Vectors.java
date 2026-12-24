import java.util.*;
import java.nio.file.*;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;

/** Prints one line per partition count: the partition Apache Kafka's own code picks for each key. */
class Vectors {
    public static void main(String[] a) throws Exception {
        List<String> keys = Files.readAllLines(Path.of(a[0]));
        for (String n : a[1].split(",")) {
            StringJoiner out = new StringJoiner(",");
            for (String k : keys)
                out.add("" + BuiltInPartitioner.partitionForKey(HexFormat.of().parseHex(k), Integer.parseInt(n)));
            System.out.println(out);
        }
    }
}
