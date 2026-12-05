package ma.enset.kafka.handlers;

import ma.enset.kafka.entities.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;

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
}
