package com.dw.udf;

import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.util.Collection;
import java.util.Map;

@FunctionalInterface
interface RowDecryptor {

    Map<String, String> decrypt(
        Map<String, AttributeValue> item,
        Collection<String> encryptedFields
    ) throws Exception;
}