package io.github._0x1d1983;

import com.fasterxml.jackson.databind.ObjectMapper;
// import org.apache.kafka.common.serialization.Serializer;
import org.apache.flink.api.common.serialization.SerializationSchema;

public class JsonValueSerializationSchema<T> implements SerializationSchema<T> {
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Class<T> clazz;

    public JsonValueSerializationSchema(Class<T> clazz) {
        this.clazz = clazz;
    }

    @Override
    public byte[] serialize(T data) {
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (Exception e) {
            throw new RuntimeException("Error serializing value", e);
        }
    }
}
