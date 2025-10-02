package io.github._0x1d1983;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.cep.CEP;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import java.util.List;
import java.util.Map;
import org.apache.flink.connector.kafka.sink.KafkaSink;

public class DataStreamJob {

	public static void main(String[] args) throws Exception {
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		
		// Create input data stream
		DataStream<Event> input = createInputDataStream(env);
		
		// Apply pattern matching logic
		DataStream<String> result = applyPatternMatching(input);
		
		// Configure sinks (currently commented out)
		// configureKafkaSinks(input, result);
		
		// Execute the job
		env.execute("Flink CEP Example");
	}
	
	/**
	 * Creates the input data stream for testing and processing
	 */
	public static DataStream<Event> createInputDataStream(StreamExecutionEnvironment env) {
		return env.fromElements(
			new Event(1, "click", 1000L),
			new Event(2, "scroll", 2000L),
			new Event(1, "click", 3000L),
			new Event(2, "click", 4000L),
			new Event(3, "purchase", 5000L),
			new Event(1, "click", 6000L),
			new Event(3, "purchase", 7000L),
			new Event(2, "scroll", 8000L)
		);
	}
	
	/**
	 * Applies pattern matching logic to the input stream
	 * This method can be easily unit tested
	 */
	public static DataStream<String> applyPatternMatching(DataStream<Event> input) {
		// Get the pattern to apply
		Pattern<Event, ?> pattern = Patterns.getPattern();
		
		// Apply the pattern to the stream
		PatternStream<Event> patternStream = CEP.pattern(input, pattern);
		
		// Process the matched patterns
		return patternStream.inProcessingTime().process(new PatternProcessFunction<Event, String>() {
			@Override
			public void processMatch(Map<String, List<Event>> pattern, Context ctx, Collector<String> out) throws Exception {
				out.collect(processPatternMatch(pattern));
			}
		});
	}
	
	/**
	 * Processes a matched pattern and returns a formatted string
	 * This method can be easily unit tested
	 */
	public static String processPatternMatch(Map<String, List<Event>> pattern) {
		Event start = pattern.get("start") != null ? pattern.get("start").get(0) : null;
		Event middle = pattern.get("middle") != null ? pattern.get("middle").get(0) : null;
		Event end = pattern.get("end") != null ? pattern.get("end").get(0) : null;
		return "Detected pattern: Start=" + start.getType() + ", Middle=" + middle.getType() + ", End=" + end.getType();
	}
	
	/**
	 * Configures Kafka sinks for the data streams
	 */
	private static void configureKafkaSinks(DataStream<Event> input, DataStream<String> result) {
		// Create Kafka sink for pattern results
		KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
			.setBootstrapServers("broker:29092")
			.setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
				.setTopic("pattern-results")
				.setValueSerializationSchema(new SimpleStringSchema())
				.build())
			.build();

		// Send results to Kafka topic
		result.sinkTo(kafkaSink).name("KafkaSink");

		// Create Kafka sink for raw events
		KafkaSink<Event> rawEventsSink = KafkaSink.<Event>builder()
			.setBootstrapServers("broker:29092") 
			.setRecordSerializer(KafkaRecordSerializationSchema.<Event>builder()
				.setTopic("raw-events")
				.setValueSerializationSchema(new JsonValueSerializationSchema<>(Event.class))
				.build())
			.build();

		// Send raw events to Kafka topic
		input.sinkTo(rawEventsSink).name("RawEventsSink");
	}
}
