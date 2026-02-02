package retry;

import exception.RetryAbleException;
import exception.RetryLimitExceededException;

import java.util.function.Function;

public class RetryAlgorithm<P, R> {
    private final int maxAttempt;
    private final Function<Integer, Long> retryTimeCalculator;

    public RetryAlgorithm(int maxAttempt, Function<Integer, Long> retryTimeCalculator) {
        this.maxAttempt = maxAttempt;
        this.retryTimeCalculator = retryTimeCalculator;
    }

    public R attempt(Function<P, R> task, P parameter, int attempt) {
        try {
            return task.apply(parameter);
        } catch (Exception e) {
            if (e.getCause() instanceof RetryAbleException) {
                if (attempt == maxAttempt) {
                    throw new RetryLimitExceededException();
                } else {
                    try {
                        long timeToSleep = retryTimeCalculator.apply(attempt);
                        Thread.sleep(timeToSleep);
                        return attempt(task, parameter, attempt + 1);
                    } catch (InterruptedException ex) {
                        throw new RuntimeException(ex);
                    }
                }
            } else {
                throw new RuntimeException(e);
            }
        }
    }
}
