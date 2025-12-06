package com.flink.attribution.utils;

import com.flink.attribution.model.AdTokenData;

import java.math.BigDecimal;

/**
 * Simple utility to test encryption/decryption.
 *
 * Usage:
 * 1. Test round-trip encryption:
 *    java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.utils.EncryptionTest
 *
 * 2. Test decryption of a specific token:
 *    java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.utils.EncryptionTest "encrypted_token_here"
 */
public class EncryptionTest {

    public static void main(String[] args) {
        System.out.println("=== Encryption/Decryption Test ===\n");

        // Check if ENCRYPTION_KEY is set
        String encryptionKey = System.getenv("ENCRYPTION_KEY");
        if (encryptionKey == null || encryptionKey.isEmpty()) {
            System.err.println("ERROR: ENCRYPTION_KEY environment variable not set!");
            System.err.println("Run: source .env");
            System.exit(1);
        }
        System.out.println("ENCRYPTION_KEY is set: " + encryptionKey.substring(0, Math.min(20, encryptionKey.length())) + "... (length=" + encryptionKey.length() + ")");
        System.out.println();

        try {
            if (args.length > 0) {
                // Test decryption of provided token
                String encryptedToken = args[0];
                System.out.println("Testing decryption of provided token:");
                System.out.println("Token (first 50 chars): " + encryptedToken.substring(0, Math.min(50, encryptedToken.length())) + "...");
                System.out.println("Token length: " + encryptedToken.length());
                System.out.println();

                AdTokenData decrypted = EncryptionUtil.decryptAdToken(encryptedToken);
                System.out.println("✓ DECRYPTION SUCCESS!");
                System.out.println("  Campaign ID: " + decrypted.getCampaignId());
                System.out.println("  Pricing Model: " + decrypted.getPricingModel());
                System.out.println("  Micro Cost: " + decrypted.getMicroCost());
                System.out.println("  Placement: " + decrypted.getPlacement());
                System.out.println("  Advertiser ID: " + decrypted.getAdvertiserId());
                System.out.println("  Customer Segment: " + decrypted.getCustomerSegment());
                System.out.println("  Geo Hash: " + decrypted.getGeoHash());
            } else {
                // Test round-trip encryption/decryption
                System.out.println("Testing round-trip encryption/decryption:");

                AdTokenData original = new AdTokenData();
                original.setCampaignId("camp_test_001");
                original.setPricingModel("CPC");
                original.setMicroCost(new BigDecimal("0.25"));
                original.setPlacement("homepage_banner");
                original.setAdvertiserId("rest_test_001");
                original.setCustomerSegment("premium_customer");
                original.setGeoHash("9q8yy");

                System.out.println("Original AdTokenData:");
                System.out.println("  Campaign ID: " + original.getCampaignId());
                System.out.println("  Pricing Model: " + original.getPricingModel());
                System.out.println("  Micro Cost: " + original.getMicroCost());
                System.out.println();

                // Encrypt
                String encrypted = EncryptionUtil.encryptAdToken(original);
                System.out.println("Encrypted token (first 50 chars): " + encrypted.substring(0, Math.min(50, encrypted.length())) + "...");
                System.out.println("Encrypted token length: " + encrypted.length());
                System.out.println();

                // Decrypt
                AdTokenData decrypted = EncryptionUtil.decryptAdToken(encrypted);
                System.out.println("Decrypted AdTokenData:");
                System.out.println("  Campaign ID: " + decrypted.getCampaignId());
                System.out.println("  Pricing Model: " + decrypted.getPricingModel());
                System.out.println("  Micro Cost: " + decrypted.getMicroCost());
                System.out.println();

                // Verify
                if (original.getCampaignId().equals(decrypted.getCampaignId()) &&
                    original.getPricingModel().equals(decrypted.getPricingModel()) &&
                    original.getMicroCost().equals(decrypted.getMicroCost())) {
                    System.out.println("✓ ROUND-TRIP TEST PASSED!");
                } else {
                    System.out.println("✗ ROUND-TRIP TEST FAILED!");
                    System.exit(1);
                }
            }
        } catch (DecryptionException e) {
            System.err.println("\n✗ DECRYPTION FAILED!");
            System.err.println("Error: " + e.getMessage());
            if (e.getCause() != null) {
                System.err.println("Cause: " + e.getCause().getMessage());
            }
            System.err.println("\nThis likely means:");
            System.err.println("1. The token was encrypted with a different ENCRYPTION_KEY");
            System.err.println("2. The token is corrupted or malformed");
            System.err.println("\nTo fix: Clear Kafka topics and regenerate data with matching encryption key:");
            System.err.println("  ./reset-topics.sh");
            System.err.println("  source .env && ./generate-data.sh");
            System.exit(1);
        } catch (Exception e) {
            System.err.println("\n✗ UNEXPECTED ERROR!");
            e.printStackTrace();
            System.exit(1);
        }

        System.out.println("\n=== All Tests Passed ===");
    }
}
