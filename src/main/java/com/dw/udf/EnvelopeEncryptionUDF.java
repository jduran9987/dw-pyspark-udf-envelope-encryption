package com.dw.udf;

import com.dw.encryption.BranchKeyProvider;
import com.dw.encryption.EncryptedFields;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.types.DataTypes;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.kms.KmsClient;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public final class EnvelopeEncryptionUDF
    implements UDF1<String, String>, Serializable {

    private static final long serialVersionUID = 1L;

    private static final String DEK_ATTRIBUTE = "_dek";

    private static final ObjectMapper OBJECT_MAPPER =
        new ObjectMapper();

    /*
     * Each executor JVM maintains one runtime per table configuration.
     */
    private static final ConcurrentHashMap<String, RuntimeContext>
        RUNTIME_CACHE = new ConcurrentHashMap<>();

    private final String configJson;
    private final Config config;

    private EnvelopeEncryptionUDF(
        String configJson,
        Config config
    ) {
        this.configJson = Objects.requireNonNull(
            configJson,
            "configJson must not be null"
        );

        this.config = Objects.requireNonNull(
            config,
            "config must not be null"
        );
    }

    /**
     * Called from PySpark through spark._jvm.
     */
    public static void register(
        SparkSession spark,
        String udfName,
        String configJson
    ) throws Exception {

        if (spark == null) {
            throw new IllegalArgumentException(
                "spark must not be null"
            );
        }

        if (udfName == null || udfName.isBlank()) {
            throw new IllegalArgumentException(
                "udfName must not be empty"
            );
        }

        if (configJson == null || configJson.isBlank()) {
            throw new IllegalArgumentException(
                "configJson must not be empty"
            );
        }

        Config config = OBJECT_MAPPER.readValue(
            configJson,
            Config.class
        );

        config.validate();

        EnvelopeEncryptionUDF udf =
            new EnvelopeEncryptionUDF(
                configJson,
                config
            );

        spark.udf().register(
            udfName,
            udf,
            DataTypes.StringType
        );
    }

    @Override
    public String call(String payload) throws Exception {
        if (payload == null) {
            return null;
        }

        return runtime()
            .imageTransformer
            .transform(payload);
    }

    private RuntimeContext runtime() {
        return RUNTIME_CACHE.computeIfAbsent(
            configJson,
            ignored -> RuntimeContext.create(config)
        );
    }

    private static final class RuntimeContext {

        /*
         * These references retain the reusable clients for the lifetime
         * of this executor runtime.
         */
        private final KmsClient kmsClient;
        private final DynamoDbClient dynamoClient;
        private final BranchKeyProvider branchKeyProvider;
        private final DynamoDbImageTransformer imageTransformer;

        private RuntimeContext(
            KmsClient kmsClient,
            DynamoDbClient dynamoClient,
            BranchKeyProvider branchKeyProvider,
            DynamoDbImageTransformer imageTransformer
        ) {
            this.kmsClient = kmsClient;
            this.dynamoClient = dynamoClient;
            this.branchKeyProvider = branchKeyProvider;
            this.imageTransformer = imageTransformer;
        }

        private static RuntimeContext create(
            Config config
        ) {
            KmsClient kmsClient =
                KmsClient.create();

            DynamoDbClient dynamoClient =
                DynamoDbClient.create();

            try {
                BranchKeyProvider branchKeyProvider =
                    BranchKeyProvider.create(
                        kmsClient,
                        dynamoClient,
                        config.keyStoreTable,
                        config.kmsKeyArn,
                        config.branchKeyId,
                        config.previousBranchKeyIds,
                        config.table,
                        config.cacheTtlSeconds
                    );

                EncryptedFields encryptedFields =
                    new EncryptedFields(
                        config.table,
                        config.rowIdAttribute,
                        config.encryptedFields,
                        () -> branchKeyProvider,
                        null
                    );

                RowDecryptor rowDecryptor =
                    new EnvelopeEncryptionRowDecryptor(
                        encryptedFields
                    );

                DynamoDbImageTransformer imageTransformer =
                    new DynamoDbImageTransformer(
                        config.rowIdAttribute,
                        config.encryptedFields,
                        rowDecryptor
                    );

                return new RuntimeContext(
                    kmsClient,
                    dynamoClient,
                    branchKeyProvider,
                    imageTransformer
                );

            } catch (RuntimeException exception) {
                kmsClient.close();
                dynamoClient.close();

                throw exception;
            }
        }
    }

    public static final class Config
        implements Serializable {

        private static final long serialVersionUID = 1L;

        public String table;
        public String rowIdAttribute;

        public List<String> encryptedFields =
            new ArrayList<>();

        public String keyStoreTable;
        public String kmsKeyArn;
        public String branchKeyId;

        public List<String> previousBranchKeyIds =
            new ArrayList<>();

        public long cacheTtlSeconds;

        public Config() {
            // Required by Jackson.
        }

        private void validate() {
            requireText(table, "table");
            requireText(
                rowIdAttribute,
                "rowIdAttribute"
            );
            requireText(
                keyStoreTable,
                "keyStoreTable"
            );
            requireText(kmsKeyArn, "kmsKeyArn");
            requireText(
                branchKeyId,
                "branchKeyId"
            );

            if (encryptedFields == null
                || encryptedFields.isEmpty()) {

                throw new IllegalArgumentException(
                    "encryptedFields must not be empty"
                );
            }

            for (String field : encryptedFields) {
                requireText(
                    field,
                    "encryptedFields entry"
                );

                if (field.equals(rowIdAttribute)) {
                    throw new IllegalArgumentException(
                        "rowIdAttribute cannot be encrypted"
                    );
                }

                if (field.equals(DEK_ATTRIBUTE)) {
                    throw new IllegalArgumentException(
                        "_dek cannot be an encrypted field"
                    );
                }
            }

            if (previousBranchKeyIds == null) {
                previousBranchKeyIds =
                    new ArrayList<>();
            }

            for (String previousBranchKeyId
                : previousBranchKeyIds) {

                requireText(
                    previousBranchKeyId,
                    "previousBranchKeyIds entry"
                );
            }

            if (cacheTtlSeconds <= 0) {
                throw new IllegalArgumentException(
                    "cacheTtlSeconds must be greater than zero"
                );
            }
        }

        private static void requireText(
            String value,
            String name
        ) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(
                    name + " must not be empty"
                );
            }
        }
    }
}