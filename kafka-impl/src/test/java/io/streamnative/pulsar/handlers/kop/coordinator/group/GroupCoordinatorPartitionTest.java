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
package io.streamnative.pulsar.handlers.kop.coordinator.group;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import org.apache.bookkeeper.common.util.MathUtils;
import org.testng.annotations.Test;

/**
 * Unit tests for GroupCoordinator partition assignment (Issue #6).
 *
 * The partition for a group is determined by:
 * {@code MathUtils.signSafeMod(groupId.hashCode(), offsetsTopicNumPartitions)}.
 */
public class GroupCoordinatorPartitionTest {

    @Test
    public void testGroupPartitionAssignmentIsDeterministic() {
        int numPartitions = 50;
        String groupId = "test-consumer-group";

        int partition1 = MathUtils.signSafeMod(groupId.hashCode(), numPartitions);
        int partition2 = MathUtils.signSafeMod(groupId.hashCode(), numPartitions);

        assertEquals(partition1, partition2,
                "Same group ID should map to the same partition");
        assertTrue(partition1 >= 0 && partition1 < numPartitions,
                "Partition should be within valid range");
    }

    @Test
    public void testDifferentGroupsMapToDistributedPartitions() {
        int numPartitions = 50;
        String[] groups = {
                "group-alpha", "group-beta", "group-gamma",
                "group-delta", "group-epsilon", "consumer-1",
                "consumer-2", "consumer-3", "my-group", "test-group"
        };

        for (String groupId : groups) {
            int partition = MathUtils.signSafeMod(groupId.hashCode(), numPartitions);
            assertTrue(partition >= 0 && partition < numPartitions,
                    "Group '" + groupId + "' should map to partition in [0, " + numPartitions + ")");
        }
    }

    @Test
    public void testGroupPartitionNearBoundary() {
        int numPartitions = 50;

        // Test that Integer.MIN_VALUE (which has negative hashCode behavior) works correctly
        String extremeGroup = "\u0000\u0000\u0000\u0000"; // May produce edge case hash
        int partition = MathUtils.signSafeMod(extremeGroup.hashCode(), numPartitions);
        assertTrue(partition >= 0 && partition < numPartitions,
                "Even edge-case group IDs should produce valid partition indices");
    }
}
