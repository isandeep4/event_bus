import exception.RetryLimitExceededException;
import models.*;
import retry.RetryAlgorithm;
import utils.KeyedExecutor;
import utils.Timer;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;

public class EventBus {
    private final Map<Topic, Map<EventID, Event>> bus;
    private final KeyedExecutor executor;
    private final Map<Topic, Set<Subscription>> subscribers;
    private final Map<Topic, ConcurrentSkipListMap<Long, EventID>> eventTimeStamps;
    private final Map<Topic, Map<EntityID, EventID>> subscriberIndexes;
    private final RetryAlgorithm<Event, Void> retryAlgorithm;
    private final EventBus deadLetterQueue;
    private final Timer timer;

    public EventBus(final int threads, final RetryAlgorithm<Event, Void> retryAlgorithm, EventBus deadLetterQueue, Timer timer) {
        executor = new KeyedExecutor(threads);
        this.retryAlgorithm = retryAlgorithm;
        this.deadLetterQueue = deadLetterQueue;
        this.timer = timer;
        bus = new ConcurrentHashMap<>();
        subscribers = new ConcurrentHashMap<>();
        eventTimeStamps = new ConcurrentSkipListMap<>();
        subscriberIndexes = new ConcurrentHashMap<>();
    }

    public void publish(Topic topic, Event event){
        executor.submit(topic.getName(), () -> addEventToBus(topic, event));
    }

    private void addEventToBus(Topic topic, Event event) {
        bus.putIfAbsent(topic, new ConcurrentHashMap<>());
        bus.get(topic).put(event.getId(), event);
        eventTimeStamps.putIfAbsent(topic, new ConcurrentSkipListMap<>());
        eventTimeStamps.get(topic).put(event.getTimeStamp(), event.getId());
        subscribers.getOrDefault(topic, Collections.newSetFromMap(new ConcurrentHashMap<>()))
                .stream()
                .filter(subscription -> SubscriptionType.PUSH.equals(subscription.getType()))
                .forEach(subscription -> push(event, subscription));
    }
    public CompletionStage<Event> poll(Topic topic, EntityID subscriber){
        return executor.get(topic.getName() + subscriber, () -> {
            final EventID eventId = subscriberIndexes.getOrDefault(topic, new ConcurrentHashMap<>()).get(subscriber);
            return bus.getOrDefault(topic, new ConcurrentHashMap<>()).get(eventId);
        });
    }
    public void push(Event event, Subscription subscription){
        executor.submit(subscription.getTopic().getName()+subscription.getsubscriberId(), () -> {
            try {
                retryAlgorithm.attempt(subscription.handler(), event, 0);
            }catch (RetryLimitExceededException e){
                if(deadLetterQueue != null){
                    deadLetterQueue.publish(subscription.getTopic(), new FailureEvent(event, e, timer.getTime()));
                } else {
                    e.printStackTrace();
                }
            }
        });
    }

    public void subscribe(final Subscription subscription){
        subscribers.putIfAbsent(subscription.getTopic(), Collections.newSetFromMap(new ConcurrentHashMap<>()));
        subscribers.getOrDefault(subscription.getTopic(), new HashSet<>()).add(subscription);
        setIndexFromTimeStamp(subscription.getTopic(), timer.getTime(), subscription.getsubscriberId());
    }
    public Event getEvent(final Topic topic, final String eventId){
        return bus.get(topic).get(eventId);
    }
    public void setIndexFromTimeStamp(Topic topic, Long timestamp, EntityID subscriberId){
        Map.Entry<Long, EventID> next = eventTimeStamps.getOrDefault(topic, new ConcurrentSkipListMap<>()).higherEntry(timestamp);
        final var eventId = next != null ? next.getValue() : new EventID(null);
       subscriberIndexes.get(topic).put(subscriberId, eventId);
    }
    public void setIndexFromEvent(Topic topic, EventID eventId, EntityID subscriberId){
        subscriberIndexes.get(topic).put(subscriberId, eventId);
    }

}

