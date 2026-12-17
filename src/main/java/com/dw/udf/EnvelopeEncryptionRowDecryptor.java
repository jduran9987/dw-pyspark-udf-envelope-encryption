package com.dw.udf;

import com.dw.encryption.EncryptedFields;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

final class EnvelopeEncryptionRowDecryptor
    implements RowDecryptor {

    private final EncryptedFields encryptedFields;

    EnvelopeEncryptionRowDecryptor(
        EncryptedFields encryptedFields
    ) {
        this.encryptedFields = Objects.requireNonNull(
            encryptedFields,
            "encryptedFields must not be null"
        );
    }

    @Override
    public Map<String, String> decrypt(
        Map<String, AttributeValue> item,
        Collection<String> fieldNames
    ) {
        EncryptedFields.RowReader reader =
            encryptedFields.openV2(item);

        Map<String, String> plaintextValues =
            new LinkedHashMap<>();

        for (String fieldName : fieldNames) {
            String plaintext = reader.read(fieldName);

            if (plaintext != null) {
                plaintextValues.put(
                    fieldName,
                    plaintext
                );
            }
        }

        return plaintextValues;
    }
}