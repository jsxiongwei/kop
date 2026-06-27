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
package io.streamnative.pulsar.handlers.kop.storage;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.streamnative.pulsar.handlers.kop.KafkaTopicManager;
import io.streamnative.pulsar.handlers.kop.PendingTopicFutures;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link AppendRecordsContext} (Issue #4).
 */
public class AppendRecordsContextTest {

    @Test
    public void testAppendRecordsContextCreation() {
        KafkaTopicManager topicManager = mock(KafkaTopicManager.class);
        Consumer<Integer> startThrottle = i -> {};
        Consumer<Integer> completeThrottle = i -> {};
        Map<TopicPartition, PendingTopicFutures> pendingMap = new HashMap<>();
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);
        when(ctx.channel()).thenReturn(channel);

        AppendRecordsContext context = AppendRecordsContext.get(
                topicManager, startThrottle, completeThrottle, pendingMap, ctx);

        assertNotNull(context);
        assertEquals(context.getTopicManager(), topicManager);
        assertEquals(context.getStartSendOperationForThrottling(), startThrottle);
        assertEquals(context.getCompleteSendOperationForThrottling(), completeThrottle);
        assertEquals(context.getPendingTopicFuturesMap(), pendingMap);
    }
}
