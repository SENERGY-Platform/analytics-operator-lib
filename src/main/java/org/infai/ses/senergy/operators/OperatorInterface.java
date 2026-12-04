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

public interface OperatorInterface {
     void run(Message message);

     /**
      * Called instead of {@link #run(Message)} for a message that corrects an earlier point
      * (the envelope carries a "correction" member). A correction never reaches {@code run}.
      * The default ignores it, so an operator that does not override this keeps its state
      * untouched and writes nothing.
      *
      * @param message the correction, see {@link Message#isCorrection()}
      */
     default void correct(Message message) {
     }
     Message configMessage(Message message);
}
