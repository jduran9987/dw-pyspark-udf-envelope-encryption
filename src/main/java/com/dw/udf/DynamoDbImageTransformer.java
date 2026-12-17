package com.dw.udf;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class DynamoDbImageTransformer {

    private static final String DEK_ATTRIBUTE = "_dek";

    private static final ObjectMapper OBJECT_MAPPER =
        new ObjectMapper();

    private final String rowIdAttribute;
    private final Collection<String> encryptedFields;
    private final RowDecryptor rowDecryptor;

    DynamoDbImageTransformer(
        String rowIdAttribute,
        Collection<String> encryptedFields,
        RowDecryptor rowDecryptor
    ) {
        this.rowIdAttribute = Objects.requireNonNull(
            rowIdAttribute,
            "rowIdAttribute must not be null"
        );

        this.encryptedFields = Objects.requireNonNull(
            encryptedFields,
            "encryptedFields must not be null"
        );

        this.rowDecryptor = Objects.requireNonNull(
            rowDecryptor,
            "rowDecryptor must not be null"
        );
    }

    String transform(String payload) throws Exception {
        if (payload == null) {
            return null;
        }

        JsonNode parsed = OBJECT_MAPPER.readTree(payload);

        if (!parsed.isObject()) {
            throw new IllegalArgumentException(
                "DynamoDB record image must be a JSON object"
            );
        }

        ObjectNode record = (ObjectNode) parsed;

        Map<String, AttributeValue> attributes =
            convertRequiredAttributes(record);

        Map<String, String> plaintextValues =
            rowDecryptor.decrypt(
                attributes,
                encryptedFields
            );

        for (Map.Entry<String, String> entry
            : plaintextValues.entrySet()) {

            ObjectNode decryptedAttribute =
                OBJECT_MAPPER.createObjectNode();

            decryptedAttribute.put(
                "S",
                entry.getValue()
            );

            record.set(
                entry.getKey(),
                decryptedAttribute
            );
        }

        /*
         * _dek remains unchanged for auditing and debugging.
         */
        return OBJECT_MAPPER.writeValueAsString(record);
    }

    private Map<String, AttributeValue>
    convertRequiredAttributes(ObjectNode record) {

        Map<String, AttributeValue> attributes =
            new HashMap<>();

        Set<String> requiredAttributeNames =
            new LinkedHashSet<>();

        requiredAttributeNames.add(rowIdAttribute);
        requiredAttributeNames.addAll(encryptedFields);
        requiredAttributeNames.add(DEK_ATTRIBUTE);

        for (String attributeName
            : requiredAttributeNames) {

            JsonNode value = record.get(attributeName);

            if (value == null || value.isNull()) {
                continue;
            }

            AttributeValue converted =
                convertStringOrBinaryAttribute(
                    attributeName,
                    value
                );

            if (converted != null) {
                attributes.put(
                    attributeName,
                    converted
                );
            }
        }

        return attributes;
    }

    private AttributeValue
    convertStringOrBinaryAttribute(
        String attributeName,
        JsonNode value
    ) {
        JsonNode stringValue = value.get("S");

        if (stringValue != null
            && !stringValue.isNull()) {

            return AttributeValue.builder()
                .s(stringValue.asText())
                .build();
        }

        JsonNode binaryValue = value.get("B");

        if (binaryValue != null
            && !binaryValue.isNull()) {

            try {
                byte[] bytes = Base64.getDecoder()
                    .decode(binaryValue.asText());

                return AttributeValue.builder()
                    .b(SdkBytes.fromByteArray(bytes))
                    .build();

            } catch (IllegalArgumentException exception) {
                throw new IllegalArgumentException(
                    "Attribute "
                        + attributeName
                        + " contains invalid Base64",
                    exception
                );
            }
        }

        /*
         * EncryptedFields.openV2() only uses S and B attributes.
         */
        return null;
    }
}