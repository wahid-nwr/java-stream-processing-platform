package com.demo.transactions;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.functions.MapFunction;

public class TransactionJsonDeserializer
        implements MapFunction<String, TransactionEvent> {

    private static final ObjectMapper OBJECT_MAPPER =
            new ObjectMapper()
                    .registerModule(new JavaTimeModule());

    @Override
    public TransactionEvent map(String json) throws Exception {
        return OBJECT_MAPPER.readValue(json, TransactionEvent.class);
    }
}
