/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.infai.ses.senergy.operators.test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.io.FileUtils;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.infai.ses.senergy.exceptions.NoValueException;
import org.infai.ses.senergy.models.DeviceMessageModel;
import org.infai.ses.senergy.models.MessageModel;
import org.infai.ses.senergy.operators.*;
import org.infai.ses.senergy.testing.utils.CapturingProcessorSupplier;
import org.infai.ses.senergy.utils.ApplicationState;
import org.infai.ses.senergy.utils.ConfigProvider;
import org.infai.ses.senergy.utils.TimeProvider;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.*;

import static org.junit.Assert.*;

public class CorrectionTest {

    private static final String INPUT_TOPIC = "input-topic";
    private static final String INPUT_TOPIC_2 = "input-topic-2";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final File stateDir = new File("./state/stream");
    private final CapturingProcessorSupplier<String, String> processorSupplier = new CapturingProcessorSupplier<>();
    private final Properties props = new Properties();

    private static final String DEVICE_CONFIG = "{\"inputTopics\":[{\"Name\":\"input-topic\",\"FilterType\":\"DeviceId\"," +
            "\"FilterValue\":\"1\",\"Mappings\":[{\"Dest\":\"value\",\"Source\":\"value.reading.value\"}]}]}";
    private static final String TWO_DEVICES_CONFIG = "{\"inputTopics\":[" +
            "{\"Name\":\"input-topic\",\"FilterType\":\"DeviceId\",\"FilterValue\":\"1\",\"Mappings\":[{\"Dest\":\"value1\",\"Source\":\"value.reading.value\"}]}," +
            "{\"Name\":\"input-topic-2\",\"FilterType\":\"DeviceId\",\"FilterValue\":\"2\",\"Mappings\":[{\"Dest\":\"value2\",\"Source\":\"value.reading.value\"}]}]}";
    private static final String OPERATOR_CONFIG = "{\"inputTopics\":[{\"Name\":\"input-topic\",\"FilterType\":\"OperatorId\"," +
            "\"FilterValue\":\"1\",\"Mappings\":[{\"Dest\":\"value\",\"Source\":\"analytics.sum\"}]}]}";

    /**
     * Records what reached run() and correct(); correct() echoes the corrected input as a correction.
     */
    static class RecordingOperator extends BaseOperator {
        final List<Double> runValues = new ArrayList<>();
        final List<String> corrected = new ArrayList<>();

        @Override
        public Message configMessage(Message message) {
            message.addInput("value");
            return message;
        }

        @Override
        public void run(Message message) {
            try {
                runValues.add(message.getInput("value").getValue());
                message.output("out", message.getInput("value").getValue() * 2);
            } catch (NoValueException e) {
                fail(e.getMessage());
            }
        }

        @Override
        public void correct(Message message) {
            try {
                if (message.isDeletion()) {
                    corrected.add("deletion");
                    message.outputDeletion();
                    return;
                }
                corrected.add("value=" + message.getInput("value").getValue());
                message.output("out", message.getInput("value").getValue() * 2);
                Map<String, Object> previous = null;
                if (message.getInput("value").hasPrevious()) {
                    previous = new HashMap<>();
                    previous.put("out", message.getInput("value").getPrevious() * 2);
                }
                message.outputCorrection(previous);
            } catch (NoValueException e) {
                fail(e.getMessage());
            }
        }
    }

    /**
     * Does not override correct().
     */
    static class RunOnlyOperator extends BaseOperator {
        int runs = 0;

        @Override
        public Message configMessage(Message message) {
            message.addInput("value");
            return message;
        }

        @Override
        public void run(Message message) {
            runs++;
            message.output("out", 1);
        }
    }

    @Before
    public void setUp() {
        TimeProvider.useFixedClockAt(LocalDateTime.of(2020, 1, 1, 1, 1));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
    }

    @After
    public void afterTest() {
        if (stateDir.exists()) {
            try {
                FileUtils.deleteDirectory(stateDir);
            } catch (IOException e) {
                System.out.println("Could not delete state dir.");
            }
        }
        ApplicationState.resetOffsets();
    }

    private static String device(String id, Double value) {
        return "{\"device_id\":\"" + id + "\",\"service_id\":\"s\",\"value\":" + (value == null ? "null" : "{\"reading\":{\"value\":" + value + "}}") + "}";
    }

    private static String deviceCorrection(String id, Double value, Double previous, String source) {
        StringBuilder sb = new StringBuilder("{\"device_id\":\"" + id + "\",\"service_id\":\"s\",\"value\":");
        sb.append(value == null ? "null" : "{\"reading\":{\"value\":" + value + "}}");
        sb.append(",\"correction\":{");
        List<String> parts = new ArrayList<>();
        if (previous != null) parts.add("\"previous\":{\"value\":{\"reading\":{\"value\":" + previous + "}}}");
        if (source != null) parts.add("\"source\":\"" + source + "\"");
        sb.append(String.join(",", parts)).append("}}");
        return sb.toString();
    }

    /**
     * A device correction whose previous is the former form, the value itself.
     */
    private static String deviceCorrectionOldPrevious(String id, Double value, Double previous) {
        return "{\"device_id\":\"" + id + "\",\"service_id\":\"s\",\"value\":{\"reading\":{\"value\":" + value + "}}," +
                "\"correction\":{\"previous\":{\"reading\":{\"value\":" + previous + "}}}}";
    }

    private JsonNode out(int index) throws IOException {
        return MAPPER.readTree(processorSupplier.processed.get(index).value());
    }

    private TopologyTestDriver driverSingle(String configJson, OperatorInterface operator, boolean asTable) {
        Config config = new Config(configJson);
        ConfigProvider.setConfig(config);
        Stream stream = new Stream();
        stream.setOperator(operator);
        if (asTable) {
            stream.processSingleStreamAsTable(config.getInputTopicsConfigs().get(0));
        } else {
            stream.processSingleStream(config.getInputTopicsConfigs().get(0));
        }
        stream.getOutputStream().process(processorSupplier);
        return new TopologyTestDriver(stream.getBuilder().build(), props);
    }

    private TestInputTopic<String, String> input(TopologyTestDriver driver) {
        return driver.createInputTopic(INPUT_TOPIC, new StringSerializer(), new StringSerializer(), Instant.ofEpochMilli(0L), Duration.ofSeconds(1));
    }

    @Test
    public void normalValueGoesToRunAndHasNoCorrectionMember() throws IOException {
        RecordingOperator operator = new RecordingOperator();
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", device("1", 3.0));
        }
        assertEquals(List.of(3.0), operator.runValues);
        assertTrue(operator.corrected.isEmpty());
        assertEquals(1, processorSupplier.processed.size());
        assertFalse(out(0).has("correction"));
        assertEquals(6.0, out(0).get("analytics").get("out").asDouble(), 0.0);
    }

    @Test
    public void deviceCorrectionGoesToCorrectNotRun() throws IOException {
        RecordingOperator operator = new RecordingOperator();
        Instant t = Instant.parse("2020-01-01T00:10:00Z");
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", deviceCorrection("1", 5.0, 3.0, "meter-extractor/jobs/j1"), t);
        }
        assertTrue(operator.runValues.isEmpty());
        assertEquals(List.of("value=5.0"), operator.corrected);
        assertEquals(1, processorSupplier.processed.size());
        JsonNode result = out(0);
        assertEquals(10.0, result.get("analytics").get("out").asDouble(), 0.0);
        assertEquals("2020-01-01T00:10:00Z", result.get("time").asText());
        assertEquals("meter-extractor/jobs/j1", result.get("correction").get("source").asText());
        // previous mirrors the envelope: {"analytics": {...}}
        assertEquals(1, result.get("correction").get("previous").size());
        assertEquals(6.0, result.get("correction").get("previous").get("analytics").get("out").asDouble(), 0.0);
        assertEquals("1", result.get("analytics").get("original_input_ids").asText());
        assertEquals("1", result.get("correction").get("previous").get("analytics").get("original_input_ids").asText());
    }

    @Test
    public void deviceDeletionSendsNullAnalyticsWithCorrection() throws IOException {
        RecordingOperator operator = new RecordingOperator();
        Instant t = Instant.parse("2020-01-01T00:20:00Z");
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", deviceCorrection("1", null, 3.0, "x"), t);
        }
        assertEquals(List.of("deletion"), operator.corrected);
        JsonNode result = out(0);
        assertTrue(result.has("analytics"));
        assertTrue(result.get("analytics").isNull());
        assertEquals("2020-01-01T00:20:00Z", result.get("time").asText());
        assertEquals("x", result.get("correction").get("source").asText());
        assertFalse(result.get("correction").has("previous"));
    }

    @Test
    public void operatorWithoutOverrideDiscardsCorrection() {
        RunOnlyOperator operator = new RunOnlyOperator();
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", deviceCorrection("1", 5.0, 3.0, null));
            input(driver).pipeInput("k", deviceCorrection("1", null, null, null));
        }
        assertEquals(0, operator.runs);
        assertEquals(0, processorSupplier.processed.size());
    }

    @Test
    public void outputWithoutCorrectionMarkIsDiscarded() {
        BaseOperator operator = new BaseOperator() {
            @Override
            public Message configMessage(Message message) {
                message.addInput("value");
                return message;
            }

            @Override
            public void correct(Message message) {
                message.output("out", 1);
            }
        };
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", deviceCorrection("1", 5.0, null, null));
        }
        assertEquals(0, processorSupplier.processed.size());
    }

    @Test
    public void operatorTopicCorrectionUsesItsTimeAndPrevious() throws IOException {
        RecordingOperator operator = new RecordingOperator();
        String msg = "{\"pipeline_id\":\"debug\",\"operator_id\":\"1\",\"analytics\":{\"sum\":7.0},\"time\":\"2020-01-01T00:05:00Z\"," +
                "\"correction\":{\"previous\":{\"analytics\":{\"sum\":4.0}},\"source\":\"s\"}}";
        try (TopologyTestDriver driver = driverSingle(OPERATOR_CONFIG, operator, false)) {
            input(driver).pipeInput("k", msg, Instant.parse("2020-02-02T00:00:00Z"));
        }
        assertTrue(operator.runValues.isEmpty());
        assertEquals(List.of("value=7.0"), operator.corrected);
        JsonNode result = out(0);
        assertEquals("2020-01-01T00:05:00Z", result.get("time").asText());
        assertEquals(8.0, result.get("correction").get("previous").get("analytics").get("out").asDouble(), 0.0);
    }

    @Test
    public void operatorTopicCorrectionWithoutAnalyticsInPreviousHasNoPrevious() throws IOException {
        // the former form, the analytics themselves as previous, and other forms without analytics name none
        for (String previous : List.of("{\"sum\":4.0}", "{}", "{\"analytics\":null}", "{\"analytics\":4.0}", "{\"value\":{\"sum\":4.0}}", "null")) {
            processorSupplier.processed.clear();
            RecordingOperator operator = new RecordingOperator();
            String msg = "{\"pipeline_id\":\"debug\",\"operator_id\":\"1\",\"analytics\":{\"sum\":7.0},\"time\":\"2020-01-01T00:05:00Z\"," +
                    "\"correction\":{\"previous\":" + previous + ",\"source\":\"s\"}}";
            try (TopologyTestDriver driver = driverSingle(OPERATOR_CONFIG, operator, false)) {
                input(driver).pipeInput("k", msg, Instant.parse("2020-02-02T00:00:00Z"));
            }
            assertEquals(previous, List.of("value=7.0"), operator.corrected);
            assertFalse(previous, out(0).get("correction").has("previous"));
        }
    }

    @Test
    public void deviceCorrectionWithPreviousInFormerFormHasNoPrevious() throws IOException {
        RecordingOperator operator = new RecordingOperator();
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", deviceCorrectionOldPrevious("1", 5.0, 3.0));
        }
        assertEquals(List.of("value=5.0"), operator.corrected);
        assertEquals(1, processorSupplier.processed.size());
        assertFalse(out(0).get("correction").has("previous"));
    }

    @Test
    public void devicePreviousWithoutValueKeyOrWithNullValueIsNoPrevious() {
        ConfigProvider.setConfig(new Config(DEVICE_CONFIG));
        for (String previous : List.of("{}", "{\"value\":null}", "{\"value\":3.0}", "null")) {
            Message message = new Message();
            message.addInput("value");
            message.addFlexInput("value");
            String json = "{\"device_id\":\"1\",\"service_id\":\"s\",\"value\":{\"reading\":{\"value\":5.0}},\"correction\":{\"previous\":" + previous + "}}";
            MessageModel messageModel = new MessageModel();
            messageModel.putMessage(INPUT_TOPIC, Helper.deviceToInputMessageModel(JSONHelperParse(json), INPUT_TOPIC));
            message.setMessage(messageModel);
            assertEquals(previous, 5.0, uncheckedValue(message), 0.0);
            assertFalse(previous, message.getInput("value").hasPrevious());
            assertFalse(previous, message.getFlexInput("value").hasPrevious());
        }
    }

    @Test
    public void devicePreviousIsReadAtTheInputPathForWholeValueInput() throws NoValueException {
        String config = "{\"inputTopics\":[{\"Name\":\"input-topic\",\"FilterType\":\"DeviceId\"," +
                "\"FilterValue\":\"1\",\"Mappings\":[{\"Dest\":\"value\",\"Source\":\"value\"}]}]}";
        ConfigProvider.setConfig(new Config(config));
        Message message = new Message();
        message.addInput("value");
        MessageModel messageModel = new MessageModel();
        messageModel.putMessage(INPUT_TOPIC, Helper.deviceToInputMessageModel(JSONHelperParse(deviceCorrection("1", 5.0, 3.0, null)), INPUT_TOPIC));
        message.setMessage(messageModel);
        assertTrue(message.getInput("value").hasPrevious());
        assertEquals(Map.of("reading", Map.of("value", 3.0)), message.getInput("value").getPrevious(Map.class));
    }

    private static double uncheckedValue(Message message) {
        try {
            return message.getInput("value").getValue();
        } catch (NoValueException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    public void operatorSetsOutputTimeItself() throws IOException {
        BaseOperator operator = new BaseOperator() {
            @Override
            public Message configMessage(Message message) {
                message.addInput("value");
                return message;
            }

            @Override
            public void correct(Message message) {
                message.output("out", 1);
                message.setOutputTime("2020-01-01T00:00:00Z");
                message.outputCorrection();
            }
        };
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", deviceCorrection("1", 5.0, null, null), Instant.parse("2020-01-01T00:10:00Z"));
        }
        assertEquals("2020-01-01T00:00:00Z", out(0).get("time").asText());
        assertFalse(out(0).get("correction").has("source"));
    }

    @Test
    public void correctionInSingleStreamTableDoesNotOverwriteState() throws IOException {
        RecordingOperator operator = new RecordingOperator();
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, true)) {
            TestInputTopic<String, String> topic = input(driver);
            topic.pipeInput("k", device("1", 3.0));
            topic.pipeInput("k", deviceCorrection("1", 99.0, 3.0, null));
            topic.pipeInput("k", device("1", 4.0));
        }
        assertEquals(List.of(3.0, 4.0), operator.runValues);
        assertEquals(List.of("value=99.0"), operator.corrected);
        assertEquals(3, processorSupplier.processed.size());
    }

    /**
     * Joins two devices in a table; the operator reports the value of the input it sees.
     */
    static class JoinOperator extends BaseOperator {
        final List<String> runs = new ArrayList<>();
        final List<String> corrections = new ArrayList<>();

        @Override
        public Message configMessage(Message message) {
            message.addInput("value1");
            message.addInput("value2");
            return message;
        }

        @Override
        public void run(Message message) {
            try {
                runs.add(message.getInput("value1").getValue() + "/" + message.getInput("value2").getValue());
                message.output("sum", message.getInput("value1").getValue() + message.getInput("value2").getValue());
            } catch (NoValueException e) {
                fail(e.getMessage());
            }
        }

        @Override
        public void correct(Message message) {
            String seen = "";
            try {
                seen += message.getInput("value1").getValue();
            } catch (NoValueException e) {
                seen += "none";
            }
            try {
                seen += "/" + message.getInput("value2").getValue();
            } catch (NoValueException e) {
                seen += "/none";
            }
            corrections.add(seen);
        }
    }

    @Test
    public void correctionInMultiStreamTableDoesNotOverwriteState() {
        JoinOperator operator = new JoinOperator();
        Config config = new Config(TWO_DEVICES_CONFIG);
        ConfigProvider.setConfig(config);
        Stream stream = new Stream();
        stream.setOperator(operator);
        stream.processMultipleStreamsAsTable(config.getInputTopicsConfigs());
        stream.getOutputStream().process(processorSupplier);
        try (TopologyTestDriver driver = new TopologyTestDriver(stream.getBuilder().build(), props)) {
            TestInputTopic<String, String> topic1 = input(driver);
            TestInputTopic<String, String> topic2 = driver.createInputTopic(INPUT_TOPIC_2, new StringSerializer(), new StringSerializer(), Instant.ofEpochMilli(0L), Duration.ofSeconds(1));
            topic1.pipeInput(null, device("1", 1.0));
            topic2.pipeInput(null, device("2", 2.0));
            topic1.pipeInput(null, deviceCorrection("1", 50.0, 1.0, null));
            topic2.pipeInput(null, device("2", 3.0));
        }
        // the table still holds 1.0 for device 1: the correction was not stored
        assertEquals(List.of("1.0/2.0", "1.0/3.0"), operator.runs);
        // the operator sees only the corrected input
        assertEquals(List.of("50.0/none"), operator.corrections);
    }

    @Test
    public void correctionInWindowedJoinIsNotJoined() {
        JoinOperator operator = new JoinOperator();
        Config config = new Config(TWO_DEVICES_CONFIG);
        ConfigProvider.setConfig(config);
        Stream stream = new Stream();
        stream.setOperator(operator);
        stream.processMultipleStreams(config.getInputTopicsConfigs());
        stream.getOutputStream().process(processorSupplier);
        try (TopologyTestDriver driver = new TopologyTestDriver(stream.getBuilder().build(), props)) {
            TestInputTopic<String, String> topic1 = driver.createInputTopic(INPUT_TOPIC, new StringSerializer(), new StringSerializer(), Instant.ofEpochMilli(0L), Duration.ZERO);
            TestInputTopic<String, String> topic2 = driver.createInputTopic(INPUT_TOPIC_2, new StringSerializer(), new StringSerializer(), Instant.ofEpochMilli(0L), Duration.ZERO);
            topic1.pipeInput(null, deviceCorrection("1", 50.0, null, null));
            topic2.pipeInput(null, device("2", 3.0));
            topic1.pipeInput(null, device("1", 1.0));
        }
        // the correction is not joined with the later value of the other device
        assertEquals(List.of("1.0/3.0"), operator.runs);
        assertEquals(List.of("50.0/none"), operator.corrections);
    }

    @Test
    public void messageExposesCorrectionDetails() throws NoValueException {
        Config config = new Config(DEVICE_CONFIG);
        ConfigProvider.setConfig(config);
        Message message = new Message();
        message.addInput("value");
        message.addFlexInput("value");
        DeviceMessageModel model = JSONHelperParse(deviceCorrection("1", 5.0, 3.0, "src"));
        MessageModel messageModel = new MessageModel();
        org.infai.ses.senergy.models.InputMessageModel input = Helper.deviceToInputMessageModel(model, INPUT_TOPIC);
        input.setCorrectionTime("2020-01-01T00:10:00Z");
        messageModel.putMessage(INPUT_TOPIC, input);
        message.setMessage(messageModel);

        assertTrue(message.isCorrection());
        assertFalse(message.isDeletion());
        assertEquals(Optional.of("src"), message.getCorrectionSource());
        assertEquals(Optional.of("2020-01-01T00:10:00Z"), message.getCorrectionTime());
        assertEquals(5.0, message.getInput("value").getValue(), 0.0);
        assertTrue(message.getInput("value").hasPrevious());
        assertEquals(3.0, message.getInput("value").getPrevious(), 0.0);
        assertEquals(5.0, message.getFlexInput("value").getValue(), 0.0);
        assertEquals(3.0, message.getFlexInput("value").getPrevious(), 0.0);
    }

    @Test
    public void deletionIsCurrentFlexInputWithoutValue() {
        Config config = new Config(DEVICE_CONFIG);
        ConfigProvider.setConfig(config);
        Message message = new Message();
        message.addInput("value");
        message.addFlexInput("value");
        MessageModel messageModel = new MessageModel();
        messageModel.putMessage(INPUT_TOPIC, Helper.deviceToInputMessageModel(JSONHelperParse(deviceCorrection("1", null, null, null)), INPUT_TOPIC));
        message.setMessage(messageModel);

        assertTrue(message.isCorrection());
        assertTrue(message.isDeletion());
        assertEquals("1-s", message.getFlexInput("value").getCurrentFilterId());
        assertThrows(NoValueException.class, () -> message.getFlexInput("value").getValue());
        assertThrows(NoValueException.class, () -> message.getInput("value").getPrevious());
        assertFalse(message.getInput("value").hasPrevious());
    }

    @Test
    public void normalMessageIsNoCorrectionAndMayNotOutputOne() {
        Config config = new Config(DEVICE_CONFIG);
        ConfigProvider.setConfig(config);
        Message message = new Message();
        message.addInput("value");
        MessageModel messageModel = new MessageModel();
        messageModel.putMessage(INPUT_TOPIC, Helper.deviceToInputMessageModel(JSONHelperParse(device("1", 1.0)), INPUT_TOPIC));
        message.setMessage(messageModel);

        assertFalse(message.isCorrection());
        assertFalse(message.isDeletion());
        assertEquals(Optional.empty(), message.getCorrectionSource());
        assertThrows(IllegalStateException.class, message::outputCorrection);
        assertThrows(IllegalStateException.class, message::outputDeletion);
    }

    @Test
    public void outputAfterDeletionIsRejected() {
        Config config = new Config(DEVICE_CONFIG);
        ConfigProvider.setConfig(config);
        Message message = new Message();
        message.addInput("value");
        MessageModel messageModel = new MessageModel();
        messageModel.putMessage(INPUT_TOPIC, Helper.deviceToInputMessageModel(JSONHelperParse(deviceCorrection("1", null, null, null)), INPUT_TOPIC));
        message.setMessage(messageModel);
        message.outputDeletion();
        assertThrows(IllegalStateException.class, () -> message.output("a", 1));
    }

    /**
     * Records getInputTime() of run() and correct().
     */
    static class TimeOperator extends BaseOperator {
        final List<String> runTimes = new ArrayList<>();
        final List<String> correctTimes = new ArrayList<>();

        @Override
        public Message configMessage(Message message) {
            message.addInput("value");
            return message;
        }

        @Override
        public void run(Message message) {
            runTimes.add(message.getInputTime().orElse("none"));
            message.output("out", 1);
        }

        @Override
        public void correct(Message message) {
            correctTimes.add(message.getInputTime().orElse("none"));
        }
    }

    @Test
    public void inputTimeOfDeviceValueAndCorrectionIsRecordTime() {
        TimeOperator operator = new TimeOperator();
        try (TopologyTestDriver driver = driverSingle(DEVICE_CONFIG, operator, false)) {
            input(driver).pipeInput("k", device("1", 3.0), Instant.parse("2020-01-01T00:10:00Z"));
            input(driver).pipeInput("k", deviceCorrection("1", 5.0, null, null), Instant.parse("2020-01-01T00:05:00Z"));
            input(driver).pipeInput("k", deviceCorrection("1", null, null, null), Instant.parse("2020-01-01T00:06:00Z"));
        }
        assertEquals(List.of("2020-01-01T00:10:00Z"), operator.runTimes);
        assertEquals(List.of("2020-01-01T00:05:00Z", "2020-01-01T00:06:00Z"), operator.correctTimes);
    }

    @Test
    public void inputTimeOfOperatorMessageIsItsTimeField() {
        TimeOperator operator = new TimeOperator();
        String normal = "{\"pipeline_id\":\"debug\",\"operator_id\":\"1\",\"analytics\":{\"sum\":7.0},\"time\":\"2020-01-01T00:05:00Z\"}";
        String correction = "{\"pipeline_id\":\"debug\",\"operator_id\":\"1\",\"analytics\":{\"sum\":7.0},\"time\":\"2020-01-01T00:04:00Z\",\"correction\":{}}";
        try (TopologyTestDriver driver = driverSingle(OPERATOR_CONFIG, operator, false)) {
            input(driver).pipeInput("k", normal, Instant.parse("2020-02-02T00:00:00Z"));
            input(driver).pipeInput("k", correction, Instant.parse("2020-02-02T00:01:00Z"));
        }
        assertEquals(List.of("2020-01-01T00:05:00Z"), operator.runTimes);
        assertEquals(List.of("2020-01-01T00:04:00Z"), operator.correctTimes);
    }

    @Test
    public void inputTimeInJoinModeIsTheTriggeringInput() {
        Config config = new Config(TWO_DEVICES_CONFIG);
        ConfigProvider.setConfig(config);
        List<String> times = new ArrayList<>();
        BaseOperator operator = new BaseOperator() {
            @Override
            public Message configMessage(Message message) {
                message.addInput("value1");
                message.addInput("value2");
                return message;
            }

            @Override
            public void run(Message message) {
                times.add(message.getInputTime().orElse("none"));
            }
        };
        Stream stream = new Stream();
        stream.setOperator(operator);
        stream.processMultipleStreamsAsTable(config.getInputTopicsConfigs());
        stream.getOutputStream().process(processorSupplier);
        try (TopologyTestDriver driver = new TopologyTestDriver(stream.getBuilder().build(), props)) {
            TestInputTopic<String, String> topic1 = input(driver);
            TestInputTopic<String, String> topic2 = driver.createInputTopic(INPUT_TOPIC_2, new StringSerializer(), new StringSerializer(), Instant.ofEpochMilli(0L), Duration.ofSeconds(1));
            topic1.pipeInput(null, device("1", 1.0), Instant.parse("2020-01-01T00:01:00Z"));
            topic2.pipeInput(null, device("2", 2.0), Instant.parse("2020-01-01T00:02:00Z"));
            topic1.pipeInput(null, device("1", 3.0), Instant.parse("2020-01-01T00:03:00Z"));
            topic2.pipeInput(null, device("2", 4.0), Instant.parse("2020-01-01T00:04:00Z"));
        }
        assertEquals(List.of("2020-01-01T00:02:00Z", "2020-01-01T00:03:00Z", "2020-01-01T00:04:00Z"), times);
    }

    @Test
    public void inputTimeIsEmptyWithoutTime() {
        ConfigProvider.setConfig(new Config(DEVICE_CONFIG));
        Message message = new Message();
        message.addInput("value");
        MessageModel messageModel = new MessageModel();
        messageModel.putMessage(INPUT_TOPIC, Helper.deviceToInputMessageModel(JSONHelperParse(device("1", 1.0)), INPUT_TOPIC));
        message.setMessage(messageModel);
        assertEquals(Optional.empty(), message.getInputTime());
    }

    private static DeviceMessageModel JSONHelperParse(String json) {
        try {
            return MAPPER.readValue(json, DeviceMessageModel.class);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
