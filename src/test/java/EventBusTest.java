import models.*;
import org.junit.Assert;
import org.junit.Test;
import retry.PeriodicRetry;
import utils.Timer;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class EventBusTest {

    public static final EntityID SUBSCRIBER_ID = new EntityID("subscriber-1");
    public static final Topic topic_1 = new Topic("topic-1");

    @Test
    public void defaultBehavior() throws ExecutionException, InterruptedException {
        final var timer = new Timer();
        final var eventBus = new EventBus(1, new PeriodicRetry<>(5, 1000), null, new Timer());
        final var event1 = new Event(new EventID("event-pub-id-1"), "event-pub-1", new HashMap<>(), timer.getTime());
        eventBus.publish(topic_1, event1);
        final Set<Event> eventsReceived = new HashSet<>();
        eventBus.subscribe(new Subscription(topic_1, SUBSCRIBER_ID, SubscriptionType.PULL, (event) -> true, (event) ->{
            eventsReceived.add(event);
            return null;
        }));
        final Event pollEvent = eventBus.poll(topic_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNull(pollEvent);
        EventID eventId2 = new EventID("event-id-2");
        eventBus.publish(topic_1, new Event(eventId2, "event-name-2", new HashMap<>(), timer.getTime()));
        final var event2 = eventBus.poll(topic_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNotNull(event2);
        Assert.assertEquals(event2.getId(), eventId2);
    }
}
