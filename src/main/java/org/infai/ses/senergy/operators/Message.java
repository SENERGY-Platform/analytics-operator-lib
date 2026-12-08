/*
 * Copyright 2020 InfAI (CC SES)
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

package org.infai.ses.senergy.operators;

import org.infai.ses.senergy.models.AnalyticsMessageModel;
import org.infai.ses.senergy.models.CorrectionModel;
import org.infai.ses.senergy.models.InputMessageModel;
import org.infai.ses.senergy.models.InputTopicModel;
import org.infai.ses.senergy.models.MessageModel;
import org.infai.ses.senergy.utils.ConfigProvider;

import java.time.Instant;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;

public class Message {

    private static final Logger log = Logger.getLogger(Message.class.getName());

    private MessageModel messageModel = new MessageModel();
    private final Map<String, Input> inputs = new HashMap<>();
    private final Map<String, FlexInput> flexInputs = new HashMap<>();
    private final Config config = ConfigProvider.getConfig();
    private Declarations declarations;
    private InputMessageModel correctionInput;
    private String inputTime;

    public Message setMessage(MessageModel message) {
        this.messageModel = message;
        this.correctionInput = null;
        for (InputMessageModel input : message.getMessages().values()) {
            if (input.getCorrection() != null) {
                this.correctionInput = input;
                break;
            }
        }
        // has to be determined before parsing marks the inputs as processed
        this.inputTime = this.determineInputTime(message);
        this.parseMessageForInputs();
        this.parseMessageForFlexInputs();
        return this;
    }

    public MessageModel getMessage() {
        return this.messageModel;
    }

    public void addInput(String name) {
        Input input = new Input();
        InputTopicModel topic = this.config.getInputTopicByDestination(name);
        if (topic != null) {
            input.setSource(topic.getSourceByDest(name));
            input.setInputTopicName(topic.getName());
            this.inputs.put(name, input);
        } else {
            log.log(Level.INFO, "Missing config for input: {0}.", name);
        }
    }

    public void addFlexInput(String name) {
        FlexInput flexInput = new FlexInput();
        List<InputTopicModel> topics = this.config.getInputTopicsByDestination(name);
        if (!topics.isEmpty()) {
            List<Input> inputsList = new LinkedList<>();
            for (InputTopicModel topic : topics) {
                Input input = new Input();
                input.setSource(topic.getMappings().get(0).getSource());
                input.setInputTopicName(topic.getName());
                input.setCurrent(false);
                inputsList.add(input);
            }
            flexInput.setInputs(inputsList);
            this.flexInputs.put(name, flexInput);
        } else {
            log.log(Level.INFO, "Missing config for flex-input: {0}.", name);
        }
    }

    void setDeclarations(Declarations declarations) {
        this.declarations = declarations;
    }

    public Input getInput(String name) {
        return this.inputs.get(name);
    }

    public FlexInput getFlexInput(String name) {
        return this.flexInputs.get(name);
    }

    public void output(String name, Object value) {
        if (this.declarations != null) {
            this.declarations.checkOutput(name);
        }
        Map<String, Object> analytics = this.messageModel.getOutputMessage().getAnalytics();
        if (analytics == null) {
            throw new IllegalStateException("Output after outputDeletion() is not possible.");
        }
        analytics.put(name, value);
    }

    /**
     * Whether this message corrects an earlier point instead of delivering a new one. True only inside
     * {@link OperatorInterface#correct(Message)}.
     *
     * @return boolean
     */
    public boolean isCorrection() {
        return this.correctionInput != null;
    }

    /**
     * Whether the correction removes the point at its time and brings no replacement (the input's
     * value, or analytics for an operator input, is null).
     *
     * @return boolean
     */
    public boolean isDeletion() {
        return this.correctionInput != null && this.correctionInput.getValue() == null;
    }

    /**
     * The "source" of the correction, if it names one.
     *
     * @return Optional<String>
     */
    public Optional<String> getCorrectionSource() {
        if (this.correctionInput == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(this.correctionInput.getCorrection().getSource());
    }

    /**
     * The time of the point the correction refers to, ISO 8601 UTC: the record time of a device
     * message, the "time" of an operator message.
     *
     * @return Optional<String>
     */
    public Optional<String> getCorrectionTime() {
        if (this.correctionInput == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(this.correctionInput.getCorrectionTime());
    }

    /**
     * The time of the point that triggered this call, ISO 8601 UTC, for {@code run} and {@code correct}
     * alike: the record time of a device message, the "time" of an operator message. In table and join
     * mode it is the time of the input that triggered the run (the latest of the inputs new in this
     * message). Empty if the message carries no time.
     *
     * @return Optional<String>
     */
    public Optional<String> getInputTime() {
        return Optional.ofNullable(this.inputTime);
    }

    private String determineInputTime(MessageModel message) {
        if (this.correctionInput != null) {
            return this.correctionInput.getInputTime() != null
                    ? this.correctionInput.getInputTime() : this.correctionInput.getCorrectionTime();
        }
        String latest = null;
        String latestAll = null;
        for (InputMessageModel input : message.getMessages().values()) {
            if (input == null || input.getInputTime() == null) {
                continue;
            }
            latestAll = later(latestAll, input.getInputTime());
            if (!input.getProcessed()) {
                latest = later(latest, input.getInputTime());
            }
        }
        return latest != null ? latest : latestAll;
    }

    private static String later(String a, String b) {
        if (a == null) {
            return b;
        }
        try {
            return Instant.parse(b).isAfter(Instant.parse(a)) ? b : a;
        } catch (RuntimeException e) {
            return b.compareTo(a) > 0 ? b : a;
        }
    }

    /**
     * Send the analytics set with {@link #output(String, Object)} as the correction of the output point
     * at the output time. The source of the input correction is passed on.
     *
     * @throws IllegalStateException if the message is not a correction
     */
    public void outputCorrection() {
        outputCorrection(null);
    }

    /**
     * Same as {@link #outputCorrection()}, additionally naming what the output was before.
     *
     * @param previousAnalytics the earlier analytics of the output point, null if not known
     * @throws IllegalStateException if the message is not a correction
     */
    public void outputCorrection(Map<String, Object> previousAnalytics) {
        requireCorrection();
        this.messageModel.getOutputMessage().setCorrection(new CorrectionModel(
                previousOf(previousAnalytics),
                getCorrectionSource().orElse(null)));
    }

    /**
     * The previous member of an output correction: it mirrors the envelope, {"analytics": previousAnalytics}.
     */
    private static Map<String, Object> previousOf(Map<String, Object> previousAnalytics) {
        if (previousAnalytics == null) {
            return null;
        }
        Map<String, Object> previous = new HashMap<>();
        previous.put("analytics", new HashMap<>(previousAnalytics));
        return previous;
    }

    /**
     * Delete the output point at the output time: sends "analytics": null with a correction. Nothing set
     * with {@link #output(String, Object)} is sent, and {@code output} must not be called afterwards.
     *
     * @throws IllegalStateException if the message is not a correction
     */
    public void outputDeletion() {
        outputDeletion(null);
    }

    /**
     * Same as {@link #outputDeletion()}, additionally naming what the deleted output was.
     *
     * @param previousAnalytics the earlier analytics of the output point, null if not known
     * @throws IllegalStateException if the message is not a correction
     */
    public void outputDeletion(Map<String, Object> previousAnalytics) {
        requireCorrection();
        AnalyticsMessageModel out = this.messageModel.getOutputMessage();
        out.setAnalytics(null);
        out.setCorrection(new CorrectionModel(
                previousOf(previousAnalytics),
                getCorrectionSource().orElse(null)));
    }

    /**
     * Set the time of the output point. The default is the processing time; inside
     * {@link OperatorInterface#correct(Message)} it is the time of the corrected point.
     *
     * @param time ISO 8601 instant, e.g. 2026-01-02T03:04:05Z
     */
    public void setOutputTime(String time) {
        this.messageModel.getOutputMessage().setTime(time);
    }

    public void setOutputTime(Instant time) {
        setOutputTime(time.toString());
    }

    private void requireCorrection() {
        if (this.correctionInput == null) {
            throw new IllegalStateException("Not a correction: outputCorrection and outputDeletion are only allowed in correct().");
        }
    }

    private void parseMessageForInputs() {
        for (Map.Entry<String, Input> entry : this.inputs.entrySet()) {
            Input input = entry.getValue();
            List<String> tree = new ArrayList<>(Arrays.asList(input.getSource().split("\\.")));
            InputMessageModel msg = this.messageModel.getMessage(entry.getValue().getInputTopicName());
            if (tree.size() > 1 || (msg != null && (
                    (msg.getFilterType() != InputMessageModel.FilterType.OPERATOR_ID && tree.size() == 1 && "value".equals(tree.get(0))) ||
                    (msg.getFilterType() == InputMessageModel.FilterType.OPERATOR_ID && tree.size() == 1 && "analytics".equals(tree.get(0)))))) {
                tree.remove(0);
            }
            input.setPrevious(this.parsePrevious(msg, tree));
            if (msg != null && msg.getValue() != null) {
                input.setValue(this.parse(msg.getValue(), tree));
                input.setFilterId(this.filterId(msg));
            } else if (msg != null && msg.getCorrection() != null) {
                // a deletion has no value but still names its source
                input.setValue(null);
                input.setFilterId(this.filterId(msg));
            } else {
                input.setValue(null);
                input.setFilterId(null);
                log.log(Level.INFO, "No value for input: {0}.", input.getSource());
            }
        }
    }

    private void parseMessageForFlexInputs() {
        for (Map.Entry<String, FlexInput> entry : this.flexInputs.entrySet()) {
            FlexInput flexInput = entry.getValue();
            for (Input input : flexInput.getInputs()) {
                input.setCurrent(false);
                List<String> tree = new ArrayList<>(Arrays.asList(input.getSource().split("\\.")));
                InputMessageModel msg = this.messageModel.getMessage(input.getInputTopicName());
                input.setPrevious(null);
                if (msg != null && msg.getCorrection() != null) {
                    // a correction is always the current input, a deletion included
                    trimTree(tree, msg);
                    input.setFilterId(this.filterId(msg));
                    input.setCurrent(true);
                    input.setValue(msg.getValue() == null ? null : this.parse(msg.getValue(), tree));
                    input.setPrevious(this.parsePrevious(msg, tree));
                } else if (msg == null || msg.getValue() == null) {
                    input.setValue(null);
                    input.setFilterId(null);
                    log.log(Level.INFO, "No value for input: {0}.", input.getSource());
                } else if (!msg.getProcessed()) {
                    if (tree.size() > 1 ||
                            (msg.getFilterType() != InputMessageModel.FilterType.OPERATOR_ID && tree.size() == 1 && "value".equals(tree.get(0))) ||
                            (msg.getFilterType() == InputMessageModel.FilterType.OPERATOR_ID && tree.size() == 1 && "analytics".equals(tree.get(0)))) {
                        tree.remove(0);
                    }
                    String filter = msg.getFilterIdFirst();
                    if (msg.getFilterIdSecond() != null) {
                        filter += "-" + msg.getFilterIdSecond();
                    }
                    input.setFilterId(filter);
                    Object val = this.parse(msg.getValue(), tree);
                    input.setCurrent(true);
                    input.setValue(val);
                }
            }
        }
        this.messageModel.setProcessed();
    }

    private String filterId(InputMessageModel msg) {
        String filter = msg.getFilterIdFirst();
        if (msg.getFilterIdSecond() != null) {
            filter += "-" + msg.getFilterIdSecond();
        }
        return filter;
    }

    private void trimTree(List<String> tree, InputMessageModel msg) {
        if (tree.size() > 1 ||
                (msg.getFilterType() != InputMessageModel.FilterType.OPERATOR_ID && tree.size() == 1 && "value".equals(tree.get(0))) ||
                (msg.getFilterType() == InputMessageModel.FilterType.OPERATOR_ID && tree.size() == 1 && "analytics".equals(tree.get(0)))) {
            tree.remove(0);
        }
    }

    /**
     * Reads the previous value of a correction at the already trimmed path of an input.
     * <p>
     * {@code correction.previous} mirrors the envelope: an object with the single key the envelope keeps its
     * data under, {@code value} on a device topic and {@code analytics} on an operator topic, holding the previous
     * data in the form of that member. The trimmed path is applied to that inner value. Without the key (absent,
     * null, not an object, or the former form where previous is the data itself) no previous is known.
     */
    @SuppressWarnings("unchecked")
    private Object parsePrevious(InputMessageModel msg, List<String> trimmedTree) {
        if (msg == null || msg.getCorrection() == null || msg.getCorrection().getPrevious() == null) {
            return null;
        }
        String root = msg.getFilterType() == InputMessageModel.FilterType.OPERATOR_ID ? "analytics" : "value";
        Object inner = msg.getCorrection().getPrevious().get(root);
        if (!(inner instanceof Map<?, ?>)) {
            return null;
        }
        return this.parse((Map<String, Object>) inner, trimmedTree);
    }

    @SuppressWarnings("unchecked")
    private Object parse(Map<String, Object> map, List<String> tree) {
        if (map == null) {
            return null;
        }

        for (String t : tree) {
            Object next = map.get(t);
            if (next instanceof Map<?, ?>) {
                map = (Map<String, Object>) next;
            } else {
                return next;
            }
        }
        return map;
    }
}
