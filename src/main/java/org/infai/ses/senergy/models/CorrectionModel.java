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

package org.infai.ses.senergy.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

/**
 * The "correction" member of a device or operator envelope. Its presence marks the message as a
 * correction of the point at the message's time.
 * <p>
 * {@code previous} is the point's value before the correction. It mirrors the envelope: an object with the
 * single key the envelope keeps its data under, {@code value} on a device message and {@code analytics} on an
 * operator message, holding the previous data in the form of that member.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class CorrectionModel {

    @JsonProperty("previous")
    private Map<String, Object> previous;

    @JsonProperty("source")
    private String source;

    public CorrectionModel() {
    }

    public CorrectionModel(Map<String, Object> previous, String source) {
        this.previous = previous;
        this.source = source;
    }

    @JsonProperty("previous")
    public Map<String, Object> getPrevious() {
        return previous;
    }

    @JsonProperty("previous")
    public void setPrevious(Map<String, Object> previous) {
        this.previous = previous;
    }

    @JsonProperty("source")
    public String getSource() {
        return source;
    }

    @JsonProperty("source")
    public void setSource(String source) {
        this.source = source;
    }
}
