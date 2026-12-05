package ma.enset.kafka.handlers;

import ma.enset.kafka.entities.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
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
}
