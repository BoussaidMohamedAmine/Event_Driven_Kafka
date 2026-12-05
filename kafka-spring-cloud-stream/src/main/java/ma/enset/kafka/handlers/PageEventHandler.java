package ma.enset.kafka.handlers;

import ma.enset.kafka.entities.PageEvent;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Component
public class PageEventHandler {

    /**
     * 2) CONSUMER : lit les PageEvent du topic R1 (binding pageEventConsumer-in-0).
     */
    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return input -> {
            System.out.println("**************** CONSUMER ****************");
            System.out.println(input);
            System.out.println("******************************************");
        };
    }

    /**
     * 3) SUPPLIER : appelé automatiquement par un poller (toutes les secondes par
     * défaut)
     * et publie dans le topic R2 (binding pageEventSupplier-out-0).
     */
    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> new PageEvent(
                Math.random() > 0.5 ? "P1" : "P2",
                Math.random() > 0.5 ? "U1" : "U2",
                new Date(),
                new Random().nextInt(9000));
    }

    /**
     * 4) KAFKA STREAMS : lit R2, garde les visites > 100 ms, compte le nombre de
     * visites
     * par page sur des fenêtres de 5 secondes, et publie le résultat dans R4.
     * Le résultat est aussi matérialisé dans le state store "page-count" (lu par
     * /analytics).
     */
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
        return input -> input
                .filter((k, v) -> v.duration() > 100)
                .map((k, v) -> new KeyValue<>(v.name(), 0L))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
                .count(Materialized.as("page-count"))
                .toStream()
                .map((k, v) -> new KeyValue<>(k.key(), v));
    }
}
