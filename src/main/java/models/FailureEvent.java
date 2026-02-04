package models;

import models.Event;

import java.util.UUID;

public class FailureEvent extends Event {
    private final Event event;
    private final Throwable error;
    private final Timestamp timestamp;

    public FailureEvent(Event event, Throwable error, Timestamp timestamp) {
        super(new EventID(UUID.randomUUID().toString()), "failure-"+event.getName(), event.getAttributes(), event.getTimeStamp());
        this.event = event;
        this.error = error;
        this.timestamp = timestamp;
    }
}
