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

package org.infai.ses.senergy.models;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.infai.ses.senergy.operators.Helper;

import java.util.Map;

public class InputMessageModel {

    public enum FilterType
    {
        OPERATOR_ID, DEVICE_ID, IMPORT_ID
    }

    @JsonProperty("filterIdFirst")
    private String filterIdFirst;
    @JsonProperty("filterIdSecond")
    private String filterIdSecond;
    @JsonProperty("filterType")
    private FilterType filterType;
    @JsonProperty("value")
    private Map<String, Object> value;
    @JsonProperty("topic")
    private String topic;
    @JsonProperty("correction")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private CorrectionModel correction;
    @JsonProperty("correctionTime")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String correctionTime;

    @JsonProperty("inputTime")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String inputTime;

    private Boolean processed = false;

    @JsonProperty("filterIdFirst")
    public String getFilterIdFirst() {
        return filterIdFirst;
    }

    @JsonProperty("filterIdFirst")
    public void setFilterIdFirst(String filterIdFirst) {
        this.filterIdFirst = filterIdFirst;
    }

    @JsonProperty("filterIdSecond")
    public String getFilterIdSecond() {
        return filterIdSecond;
    }

    @JsonProperty("filterIdSecond")
    public void setFilterIdSecond(String filterIdSecond) {
        this.filterIdSecond = filterIdSecond;
    }

    @JsonProperty("filterType")
    public FilterType getFilterType() {
        return filterType;
    }

    @JsonProperty("filterType")
    public void setFilterType(FilterType filterType) {
        this.filterType = filterType;
    }

    @JsonProperty("value")
    public Map<String, Object> getValue() {
        return value;
    }

    @JsonProperty("value")
    public void setValue(Map<String, Object> value) {
        this.value = value;
    }

    @JsonProperty("topic")
    public String getTopic() {
        return topic;
    }

    @JsonProperty("topic")
    public void setTopic(String topic) {
        this.topic = topic;
    }

    @JsonProperty("correction")
    public CorrectionModel getCorrection() {
        return correction;
    }

    @JsonProperty("correction")
    public void setCorrection(CorrectionModel correction) {
        this.correction = correction;
    }

    /**
     * The time of the point a correction refers to (ISO 8601, UTC). Only set together with a correction.
     */
    @JsonProperty("correctionTime")
    public String getCorrectionTime() {
        return correctionTime;
    }

    @JsonProperty("correctionTime")
    public void setCorrectionTime(String correctionTime) {
        this.correctionTime = correctionTime;
    }

    /**
     * The time of the point this input carries (ISO 8601, UTC): the record time of a device message,
     * the "time" of an operator or import message.
     */
    @JsonProperty("inputTime")
    public String getInputTime() {
        return inputTime;
    }

    @JsonProperty("inputTime")
    public void setInputTime(String inputTime) {
        this.inputTime = inputTime;
    }

    @Override
    public String toString() {
        return Helper.getFromObject(this);
    }

    public void setProcessed() {
        this.processed = true;
    }

    public Boolean getProcessed(){
        return this.processed;
    }
}
