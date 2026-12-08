package io.javaoperatorsdk.operator.processing.event.source.polling;

import org.apache.commons.lang3.RandomStringUtils;

public class RandomString {

    private static final String ALPHANUMERIC_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

    public static String alphanumeric() {
        return RandomStringUtils.secure().next(10, ALPHANUMERIC_CHARS);
    }
}
