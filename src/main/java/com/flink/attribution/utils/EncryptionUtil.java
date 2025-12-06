package com.flink.attribution.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flink.attribution.model.AdTokenData;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * Encryption utility for ad_token field using AES-256-GCM.
 *
 * Ad servers encrypt AdTokenData into ad_token string.
 * Flink pipeline decrypts ad_token to extract campaign metadata.
 *
 * Algorithm: AES-256-GCM (provides encryption + authentication)
 * Key: 256-bit key derived from ENCRYPTION_KEY environment variable
 * IV: 12-byte random initialization vector (unique per encryption)
 */
public class EncryptionUtil {

    private static final String ALGORITHM = "AES/GCM/NoPadding";
    private static final int GCM_IV_LENGTH = 12;  // bytes
    private static final int GCM_TAG_LENGTH = 128; // bits
    private static final int AES_KEY_SIZE = 256;   // bits
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static SecretKey secretKey;

    static {
        try {
            secretKey = deriveKey();
        } catch (Exception e) {
            throw new RuntimeException("Failed to initialize encryption key", e);
        }
    }

    /**
     * Derive 256-bit AES key from ENCRYPTION_KEY environment variable.
     * Uses SHA-256 to ensure consistent 32-byte key length.
     */
    private static SecretKey deriveKey() throws Exception {
        String keyString = System.getenv("ENCRYPTION_KEY");
        if (keyString == null || keyString.isEmpty()) {
            throw new IllegalStateException("ENCRYPTION_KEY environment variable not set");
        }

        // Hash the key string with SHA-256 to get exactly 32 bytes
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] keyBytes = digest.digest(keyString.getBytes(StandardCharsets.UTF_8));

        return new SecretKeySpec(keyBytes, "AES");
    }

    /**
     * Encrypt AdTokenData into Base64-encoded string.
     *
     * @param tokenData AdTokenData object to encrypt
     * @return Base64-encoded encrypted string
     * @throws Exception if encryption fails
     */
    public static String encryptAdToken(AdTokenData tokenData) throws Exception {
        // Convert AdTokenData to JSON
        String json = objectMapper.writeValueAsString(tokenData);
        byte[] plaintext = json.getBytes(StandardCharsets.UTF_8);

        // Generate random IV
        byte[] iv = new byte[GCM_IV_LENGTH];
        SecureRandom random = new SecureRandom();
        random.nextBytes(iv);

        // Initialize cipher
        Cipher cipher = Cipher.getInstance(ALGORITHM);
        GCMParameterSpec parameterSpec = new GCMParameterSpec(GCM_TAG_LENGTH, iv);
        cipher.init(Cipher.ENCRYPT_MODE, secretKey, parameterSpec);

        // Encrypt
        byte[] ciphertext = cipher.doFinal(plaintext);

        // Combine IV + ciphertext (IV needed for decryption)
        ByteBuffer byteBuffer = ByteBuffer.allocate(iv.length + ciphertext.length);
        byteBuffer.put(iv);
        byteBuffer.put(ciphertext);

        // Base64 encode
        return Base64.getEncoder().encodeToString(byteBuffer.array());
    }

    /**
     * Decrypt Base64-encoded ad_token string to AdTokenData.
     *
     * @param encryptedToken Base64-encoded encrypted ad_token
     * @return Decrypted AdTokenData object
     * @throws DecryptionException if decryption or parsing fails
     */
    public static AdTokenData decryptAdToken(String encryptedToken) throws DecryptionException {
        try {
            // Base64 decode
            byte[] combined = Base64.getDecoder().decode(encryptedToken);

            // Extract IV (first 12 bytes)
            ByteBuffer byteBuffer = ByteBuffer.wrap(combined);
            byte[] iv = new byte[GCM_IV_LENGTH];
            byteBuffer.get(iv);

            // Extract ciphertext (remaining bytes)
            byte[] ciphertext = new byte[byteBuffer.remaining()];
            byteBuffer.get(ciphertext);

            // Initialize cipher for decryption
            Cipher cipher = Cipher.getInstance(ALGORITHM);
            GCMParameterSpec parameterSpec = new GCMParameterSpec(GCM_TAG_LENGTH, iv);
            cipher.init(Cipher.DECRYPT_MODE, secretKey, parameterSpec);

            // Decrypt
            byte[] plaintext = cipher.doFinal(ciphertext);
            String json = new String(plaintext, StandardCharsets.UTF_8);

            // Parse JSON to AdTokenData
            return objectMapper.readValue(json, AdTokenData.class);

        } catch (Exception e) {
            throw new DecryptionException("Failed to decrypt ad_token", e);
        }
    }

    /**
     * Validate that encryption key is properly configured.
     * Useful for startup checks.
     */
    public static boolean isEncryptionConfigured() {
        String key = System.getenv("ENCRYPTION_KEY");
        return key != null && !key.isEmpty() && key.length() >= 16;
    }
}
