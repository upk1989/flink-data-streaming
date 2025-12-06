package com.flink.attribution.utils;

/**
 * Exception thrown when ad_token decryption fails.
 * Events with decryption failures are marked as discarded.
 */
public class DecryptionException extends Exception {

    public DecryptionException(String message) {
        super(message);
    }

    public DecryptionException(String message, Throwable cause) {
        super(message, cause);
    }
}
