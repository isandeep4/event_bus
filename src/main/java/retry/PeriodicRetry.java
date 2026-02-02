package retry;

import com.google.inject.Inject;
import com.google.inject.name.Named;
import exception.RetryAbleException;
import exception.RetryLimitExceededException;

import java.util.function.Function;

public class PeriodicRetry<P, R> extends RetryAlgorithm<P, R> {
    @Inject
    public PeriodicRetry(@Named("periodic-retry-attempts") int maxAttempt,
                         @Named("periodic-retry-wait") long waitTimeInMillis) {
        super(maxAttempt, (__) -> waitTimeInMillis);
    }
}
