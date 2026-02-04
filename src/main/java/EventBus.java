import exception.RetryLimitExceededException;
import models.*;
import retry.RetryAlgorithm;
import utils.KeyedExecutor;
import utils.Timer;

import java.util.*;
import java.util.concurrent.*;

public class EventBus {
    private final Map<Topic, List<Event>> bus;
    private final KeyedExecutor executor;
    private final Map<Topic, Set<Subscription>> subscriptions;
    private final Map<Topic, ConcurrentSkipListMap<Timestamp, Index>> timestampIndex;
    private final Map<Topic, Map<EntityID, Index>> subscriberIndexes;
    private final Map<Topic, Map<EventID, Index>> eventIndex;
    private final RetryAlgorithm<Event, Void> retryAlgorithm;
    private final EventBus deadLetterQueue;
    private final Timer timer;

    public EventBus(final int threads, final RetryAlgorithm<Event, Void> retryAlgorithm, EventBus deadLetterQueue, Timer timer) {
        executor = new KeyedExecutor(threads);
        this.retryAlgorithm = retryAlgorithm;
        this.deadLetterQueue = deadLetterQueue;
        this.timer = timer;
        bus = new ConcurrentHashMap<>();
        subscriptions = new ConcurrentHashMap<>();
        eventIndex = new ConcurrentHashMap<>();
        subscriberIndexes = new ConcurrentHashMap<>();
        this.timestampIndex = new ConcurrentHashMap<>();
    }
    public void registerTopic(Topic topic) {
        bus.put(topic, new CopyOnWriteArrayList<>());
        subscriptions.put(topic, Collections.newSetFromMap(new ConcurrentHashMap<>()));
        subscriberIndexes.put(topic, new ConcurrentHashMap<>());
        timestampIndex.put(topic, new ConcurrentSkipListMap<>());
        eventIndex.put(topic, new ConcurrentHashMap<>());
    }

    public void publish(Topic topic, Event event){
        executor.submit(topic.getName(), () -> addEventToBus(topic, event));
    }

    private void addEventToBus(Topic topic, Event event) {
        final var currentIndex = new Index(bus.get(topic).size());
        timestampIndex.get(topic).put(event.getTimeStamp(), currentIndex);
        eventIndex.get(topic).put(event.getId(), currentIndex);
        bus.get(topic).add(event);
        subscriptions.getOrDefault(topic, Collections.newSetFromMap(new ConcurrentHashMap<>()))
                .stream()
                .filter(subscription -> SubscriptionType.PUSH.equals(subscription.getType()))
                .forEach(subscription -> push(event, subscription));
    }
    public CompletionStage<Event> poll(Topic topic, EntityID subscriber) {
        return executor.get(topic.getName() + subscriber.getId(), () -> {
            final Index index = subscriberIndexes.get(topic).get(subscriber);
            try {
                final Event event = bus.get(topic).get(index.getVal());
                subscriberIndexes.get(topic).put(subscriber, index.increment());
                return event;
            } catch (IndexOutOfBoundsException exception) {
                return null;
            }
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
        executor.submit(subscription.getTopic().getName(), ()->{
         final var topicId = subscription.getTopic();
         subscriptions.get(topicId).add(subscription);
         subscriberIndexes.get(topicId).put(subscription.getsubscriberId(), new Index(bus.get(topicId).size()));
        });
    }
    public CompletionStage<Event> getEvent(final Topic topic, final String eventId){
        return executor.get(topic.getName(), ()->{
            final var index = eventIndex.get(topic).get(eventId);
            return bus.get(topic).get(index.getVal());
        });
    }
    public CompletionStage<Void> setIndexFromTimeStamp(Topic topic, Timestamp timestamp, EntityID subscriber){
       return executor.submit(topic.getName()+ subscriber.getId(), ()->{
           final var entry = timestampIndex.get(topic).higherEntry(timestamp);
           if (entry == null){
               subscriberIndexes.get(topic).put(subscriber, new Index(bus.get(topic).size()));
           }else{
               subscriberIndexes.get(topic).put(subscriber, entry.getValue());
           }
       });
    }
    public CompletionStage<Void> setIndexFromEvent(Topic topic, EventID eventId, EntityID subscriberId){
        return executor.submit(topic.getName(), ()->{
            final var index = eventIndex.get(topic).get(eventId);
            subscriberIndexes.get(topic).put(subscriberId, index.increment());
        });
    }

}

