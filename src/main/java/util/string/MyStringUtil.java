package util.string;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Random;


public class MyStringUtil {

    private static final MessageDigest SHA256_DIGEST;

    static {
        try {
            SHA256_DIGEST = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 algorithm not available", e);
        }
    }

    public static String Hash(String input,String salt){
        return Integer.toHexString((input + salt).hashCode());
    }

    public static String sha256(String input) {
        byte[] hashBytes = SHA256_DIGEST.digest(input.getBytes(StandardCharsets.UTF_8));

        StringBuilder hexString = new StringBuilder();
        for (byte b : hashBytes) {
            String hex = Integer.toHexString(0xff & b);
            if (hex.length() == 1) {
                hexString.append('0');
            }
            hexString.append(hex);
        }
        return hexString.toString();
    }
    public static String randomHexString(int length){
        if (length <= 0) {
            throw new IllegalArgumentException("Length must be positive");
        }
        Random random = new Random();
        StringBuilder hexString = new StringBuilder(length);
        // 计算需要多少个完整的整数来填充
        int fullInts = length / 8;
        int remainingChars = length % 8;
        // 处理完整的8字符块
        for (int i = 0; i < fullInts; i++) {
            hexString.append(String.format("%08x", random.nextInt()));
        }
        // 处理剩余部分
        if (remainingChars > 0) {
            int mask = (1 << (remainingChars * 4)) - 1;
            String partialHex = String.format("%0" + remainingChars + "x",
                    random.nextInt() & mask);
            hexString.append(partialHex);
        }
        return hexString.toString();
    }
}

