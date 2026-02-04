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
    public static final Topic TOPIC_1 = new Topic("topic-1");

    @Test
    public void defaultBehavior() throws ExecutionException, InterruptedException {
        final var timer = new Timer();
        final var eventBus = new EventBus(1, new PeriodicRetry<>(5, 1000), null, new Timer());
        final var event1 = new Event(new EventID("event-id-1"), "event-pub-1", new HashMap<>(), timer.getTime());
        eventBus.registerTopic(TOPIC_1);
        eventBus.publish(TOPIC_1, event1);
        eventBus.subscribe(new Subscription(TOPIC_1, SUBSCRIBER_ID, SubscriptionType.PULL, (event) -> true, (event) -> null));
        final Event pollEvent = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNull(pollEvent);
        EventID eventId2 = new EventID("event-id-2");
        eventBus.publish(TOPIC_1, new Event(eventId2, "event-name-2", new HashMap<>(), timer.getTime()));
        final var event2 = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNotNull(event2);
        Assert.assertEquals(event2.getId(), eventId2);
    }
    @Test
    public void setIndexAfterEvent() throws ExecutionException, InterruptedException {
        final var timer = new Timer();
        EventBus eventBus = new EventBus(1, new PeriodicRetry<>(5, 1000), null, timer);
        final EventID eventId1 = new EventID("event-id-1");
        final EventID eventId2 = new EventID("event-id-2");
        final EventID eventId3 = new EventID("event-id-3");
        final EventID eventId4 = new EventID("event-id-4");
        eventBus.registerTopic(TOPIC_1);
        final Event event1 = creatEvent(timer, eventId1);
        eventBus.publish(TOPIC_1, event1);
        eventBus.publish(TOPIC_1, creatEvent(timer, eventId2));
        eventBus.publish(TOPIC_1, creatEvent(timer, eventId3));
        eventBus.publish(TOPIC_1, creatEvent(timer, eventId4));
        eventBus.subscribe(new Subscription(TOPIC_1, SUBSCRIBER_ID, SubscriptionType.PULL, (event)->true, (event)->null));
        Event polledEvent = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNull(polledEvent);
        eventBus.setIndexFromEvent(TOPIC_1, eventId2, SUBSCRIBER_ID);
        polledEvent = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNotNull(polledEvent);
        Assert.assertEquals(eventId3, polledEvent.getId());
        polledEvent = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNotNull(polledEvent);
        Assert.assertEquals(eventId4, polledEvent.getId());
        polledEvent = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertNull(polledEvent);

        eventBus.setIndexFromTimeStamp(TOPIC_1, event1.getTimeStamp(), SUBSCRIBER_ID);
        polledEvent = eventBus.poll(TOPIC_1, SUBSCRIBER_ID).toCompletableFuture().get();
        Assert.assertEquals(eventId2, polledEvent.getId());

    }
    private Event creatEvent(Timer timer, EventID eventId){
        return new Event(eventId, "event-name-1", new HashMap<>(), timer.getTime());
    }
}
