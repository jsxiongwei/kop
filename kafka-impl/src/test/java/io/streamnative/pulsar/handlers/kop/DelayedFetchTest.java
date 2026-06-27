/**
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
package io.streamnative.pulsar.handlers.kop;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;

import io.streamnative.pulsar.handlers.kop.storage.PartitionLog;
import io.streamnative.pulsar.handlers.kop.storage.ReplicaManager;
import io.streamnative.pulsar.handlers.kop.utils.delayed.DelayedOperation;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.FetchRequestData;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link DelayedFetch} and {@link DelayedOperation} (Issue #5).
 */
public class DelayedFetchTest {

    @Test
    public void testDelayedOperationBaseClass() {
        // Test the base DelayedOperation functionality
        DelayedOperation op = new DelayedOperation(1000, Optional.empty()) {
            @Override
            public void onExpiration() {
            }

            @Override
            public boolean tryComplete() {
                return false;
            }

            @Override
            public void onComplete() {
            }
        };

        assertNotNull(op);
        assertFalse(op.isCompleted(), "New DelayedOperation should not be completed");
    }
}
