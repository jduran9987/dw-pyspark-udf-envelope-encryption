package com.dw.udf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DynamoDbImageTransformerTest {

    private static final ObjectMapper OBJECT_MAPPER =
        new ObjectMapper();

    @Test
    void decryptsConfiguredFieldsAndPreservesDek()
        throws Exception {

        AtomicBoolean decryptorCalled =
            new AtomicBoolean(false);

        RowDecryptor fakeDecryptor =
            (item, encryptedFields) -> {

                decryptorCalled.set(true);

                assertEquals(
                    "101",
                    item.get("userID").s()
                );

                assertArrayEquals(
                    "encrypted-city".getBytes(
                        StandardCharsets.UTF_8
                    ),
                    item.get("city")
                        .b()
                        .asByteArray()
                );

                assertArrayEquals(
                    "encrypted-dek".getBytes(
                        StandardCharsets.UTF_8
                    ),
                    item.get("_dek")
                        .b()
                        .asByteArray()
                );

                assertEquals(
                    List.of("city"),
                    List.copyOf(encryptedFields)
                );

                return Map.of(
                    "city",
                    "Miami"
                );
            };

        DynamoDbImageTransformer transformer =
            new DynamoDbImageTransformer(
                "userID",
                List.of("city"),
                fakeDecryptor
            );

        String payload = """
                {
                  "userID": {
                    "S": "101"
                  },
                  "city": {
                    "B": "ZW5jcnlwdGVkLWNpdHk="
                  },
                  "_dek": {
                    "B": "ZW5jcnlwdGVkLWRlaw=="
                  },
                  "age": {
                    "N": "39"
                  }
                }
                """;

        String result = transformer.transform(payload);

        JsonNode output =
            OBJECT_MAPPER.readTree(result);

        assertTrue(decryptorCalled.get());

        assertEquals(
            "Miami",
            output.get("city")
                .get("S")
                .asText()
        );

        assertEquals(
            "ZW5jcnlwdGVkLWRlaw==",
            output.get("_dek")
                .get("B")
                .asText()
        );

        assertEquals(
            "39",
            output.get("age")
                .get("N")
                .asText()
        );
    }

    @Test
    void returnsNullWhenPayloadIsNull()
        throws Exception {

        RowDecryptor fakeDecryptor =
            (item, encryptedFields) -> Map.of();

        DynamoDbImageTransformer transformer =
            new DynamoDbImageTransformer(
                "userID",
                List.of("city"),
                fakeDecryptor
            );

        assertNull(transformer.transform(null));
    }

    @Test
    void leavesMissingEncryptedFieldAbsent()
        throws Exception {

        RowDecryptor fakeDecryptor =
            (item, encryptedFields) -> {

                assertEquals(
                    "101",
                    item.get("userID").s()
                );

                return Map.of();
            };

        DynamoDbImageTransformer transformer =
            new DynamoDbImageTransformer(
                "userID",
                List.of("city"),
                fakeDecryptor
            );

        String payload = """
                {
                  "userID": {
                    "S": "101"
                  },
                  "age": {
                    "N": "39"
                  }
                }
                """;

        String result = transformer.transform(payload);

        JsonNode output =
            OBJECT_MAPPER.readTree(result);

        assertTrue(output.get("city") == null);

        assertEquals(
            "39",
            output.get("age")
                .get("N")
                .asText()
        );
    }
}