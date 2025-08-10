package com.mg.perf.util;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;
import java.util.UUID;

public class Payloads {
    // Value format:
    // [MAGIC(4 bytes) 'PERF'][sendTimeNanos(8)][seq(8)][padding...]
    private static final int MAGIC = 0x50455246; // 'PERF'
    private static final Random RAND = new Random(12345);

    public static byte[] build(int payloadBytes, long seq, long sendNano) {
        int min = 4 + 8 + 8;
        int size = Math.max(payloadBytes, min);
        byte[] buf = new byte[size];
        ByteBuffer bb = ByteBuffer.wrap(buf);
        bb.putInt(MAGIC);
        bb.putLong(sendNano);
        bb.putLong(seq);
        // fill rest with pseudo-random but stable pattern
        byte[] filler = new byte[size - min];
        RAND.nextBytes(filler);
        System.arraycopy(filler, 0, buf, min, filler.length);
        return buf;
    }

    public static boolean parse(byte[] value, long[] outSendNano, long[] outSeq) {
        if (value == null || value.length < 20) return false;
        ByteBuffer bb = ByteBuffer.wrap(value);
        if (bb.getInt() != MAGIC) return false;
        outSendNano[0] = bb.getLong();
        outSeq[0] = bb.getLong();
        return true;
    }

    public static String newKey() {
        return UUID.randomUUID().toString();
    }

    public static byte[] cloneValue(byte[] v) {
        return Arrays.copyOf(v, v.length);
    }
}
