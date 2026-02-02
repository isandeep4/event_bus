package utils;

import com.google.inject.Singleton;

@Singleton
public class Timer {
    public long getTime() {
        return System.nanoTime();
    }
}
