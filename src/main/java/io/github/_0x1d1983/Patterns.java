package io.github._0x1d1983;

import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;

public class Patterns {
    public static Pattern<Event, ?> getPattern() {
        return Pattern.<Event>begin("start")
            .where(SimpleCondition.of(event -> event.getId() == 1))
            .next("middle")
            .where(SimpleCondition.of(event -> event.getId() == 2))
            .followedBy("end")
            .where(SimpleCondition.of(event -> event.getId() == 3));
    }
}