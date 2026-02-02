package models;

import java.util.function.Function;

public class Subscription {
    private final EntityID subscriberId;
    private final Topic topic;
    private final SubscriptionType type;
    private final Function<Event, Boolean> precondition;
    private final Function<Event, Void> handler;

    public Subscription(final Topic topic,
                        final EntityID subscriberId,
                        final SubscriptionType type,
                        final Function<Event, Boolean> precondition, Function<Event, Void> handler) {
        this.subscriberId = subscriberId;
        this.topic = topic;
        this.type = type;
        this.precondition = precondition;
        this.handler = handler;
    }

    public SubscriptionType getType() {
        return type;
    }

    public Function<Event, Void> handler() {
        return handler;
    }

    public Topic getTopic() {
        return topic;
    }

    public EntityID getsubscriberId() {
        return subscriberId;
    }
}
