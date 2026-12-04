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

import org.infai.ses.senergy.exceptions.NoValueException;

public class Input {

    private Object value;
    private String source = "";
    private String inputTopic = "";
    private String filterId = "";
    private boolean current = Boolean.FALSE;
    private Object previous;

    /**
     * Set the value of the input.
     *
     * @param value Object
     */
    public void setValue(Object value){
        this.value = value;
    }

    /**
     * Return the value of the input as Double.
     *
     * @return Double
     */
    public Double getValue() throws NoValueException {
        return getValue(Double.class);
    }

    /**
     * Return the value of the input as String.
     *
     * @return String
     */
    public String getString() throws NoValueException {
        return getValue(String.class);
    }

    /**
     * Return the value of the input as Integer.
     *
     * @return Integer
     */
    public Integer getValueAsInt() throws NoValueException {
        return getValue(Integer.class);
    }

    public <T> T getValue(Class<T> tClass) throws NoValueException {
        if (this.value == null) {
            throw new NoValueException("No input value is set for: " + this.source);
        }
        return convert(this.value, tClass);
    }

    /**
     * Set the value this input had before the current correction.
     *
     * @param previous Object, null if the correction carries none for this input
     */
    protected void setPrevious(Object previous) {
        this.previous = previous;
    }

    /**
     * Whether the current message is a correction that names the previous value of this input.
     *
     * @return boolean
     */
    public boolean hasPrevious() {
        return this.previous != null;
    }

    /**
     * Return the previous value of the input as Double. Only set while a correction is processed.
     *
     * @return Double
     * @throws NoValueException if the correction names no previous value for this input
     */
    public Double getPrevious() throws NoValueException {
        return getPrevious(Double.class);
    }

    /**
     * Return the previous value of the input as String.
     *
     * @return String
     * @throws NoValueException if the correction names no previous value for this input
     */
    public String getPreviousString() throws NoValueException {
        return getPrevious(String.class);
    }

    /**
     * Return the previous value of the input as Integer.
     *
     * @return Integer
     * @throws NoValueException if the correction names no previous value for this input
     */
    public Integer getPreviousAsInt() throws NoValueException {
        return getPrevious(Integer.class);
    }

    public <T> T getPrevious(Class<T> tClass) throws NoValueException {
        if (this.previous == null) {
            throw new NoValueException("No previous value is set for: " + this.source);
        }
        return convert(this.previous, tClass);
    }

    private <T> T convert(Object object, Class<T> tClass) throws NoValueException {
        if (tClass.equals(String.class)) {
            return tClass.cast(object instanceof String ? object : String.valueOf(object));
        }
        if (tClass.equals(Double.class)) {
            return tClass.cast(toDouble(object));
        }
        if (tClass.equals(Integer.class)) {
            return tClass.cast(toInteger(object));
        }
        if (tClass.isInstance(object)) {
            return tClass.cast(object);
        }
        throw new NoValueException("Cannot use type to return value: " + tClass.getName());
    }

    private Double toDouble(Object object) throws NoValueException {
        if (object instanceof Double) return (Double) object;
        if (object instanceof Integer) return ((Integer) object).doubleValue();
        if (object instanceof String) {
            try {
                return Double.valueOf((String) object);
            } catch (NumberFormatException e) {
                throw new NoValueException("Cannot convert type to return value - " + e.getMessage());
            }
        }
        throw new NoValueException("Cannot convert to Double: " + object.getClass().getName());
    }

    private Integer toInteger(Object object) throws NoValueException {
        if (object instanceof Integer) return (Integer) object;
        if (object instanceof Double) return ((Double) object).intValue();
        if (object instanceof String) {
            try {
                return Double.valueOf((String) object).intValue();
            } catch (NumberFormatException e) {
                throw new NoValueException("Cannot convert type to return value - " + e.getMessage());
            }
        }
        throw new NoValueException("Cannot convert to Integer: " + object.getClass().getName());
    }

    /**
     * Get the current filterId of the input.
     *
     * @return String
     */
    public String getFilterId() {
        return filterId;
    }

    /**
     * Set the current status of the value.
     *
     * @param current Boolean
     */
    protected void setCurrent(boolean current){
        this.current = current;
    }

    /**
     * Get the current status of the input value.
     *
     * @return Boolean
     */
    protected boolean getCurrent(){
        return this.current;
    }

    /**
     * Set the filterId of the input.
     *
     * @param filterId String
     */
    protected void setFilterId(String filterId){
        this.filterId = filterId;
    }

    /**
     * Set the source mapping of the input.
     *
     * @param source String
     */
    protected void setSource(String source){
        this.source = source;
    }

    /**
     * Get the source of the input.
     *
     * @return String
     */
    protected String getSource(){
        return this.source;
    }

    /**
     * Set the inputTopic name of the input.
     *
     * @param inputTopic String
     */
    protected void setInputTopicName(String inputTopic){
        this.inputTopic = inputTopic;
    }

    /**
     * Get the input topic name of the input.
     *
     * @return String
     */
    protected String getInputTopicName(){
        return this.inputTopic;
    }
}
