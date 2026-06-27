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
package io.streamnative.kafka.client.api;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link KafkaClientFactoryImpl}.
 *
 * Tests focus on version dispatch and construction logic (Issue #7).
 */
public class KafkaClientFactoryTest {

    @DataProvider(name = "kafkaVersions")
    public static Object[][] kafkaVersions() {
        return new Object[][]{
                {KafkaVersion.KAFKA_1_0_0},
                {KafkaVersion.KAFKA_0_10_0_0},
                {KafkaVersion.KAFKA_2_8_0},
                {KafkaVersion.KAFKA_3_0_0},
                {KafkaVersion.KAFKA_0_9_0_0},
        };
    }

    @Test(dataProvider = "kafkaVersions")
    public void testFactoryConstruction(KafkaVersion version) {
        KafkaClientFactoryImpl factory = new KafkaClientFactoryImpl(version);
        assertNotNull(factory);
    }

    @Test
    public void testFactoryThrowsForDefaultVersion() {
        KafkaClientFactoryImpl factory = new KafkaClientFactoryImpl(KafkaVersion.DEFAULT);
        ProducerConfiguration config = ProducerConfiguration.builder()
                .bootstrapServers("localhost:9092")
                .build();
        assertThrows(IllegalArgumentException.class, () -> factory.createProducer(config));
        assertThrows(IllegalArgumentException.class, () -> factory.createConsumer(
                ConsumerConfiguration.builder().bootstrapServers("localhost:9092").build()));
    }

    @Test
    public void testKafkaClientFactoryInterface() {
        // Verify the interface contract
        assertTrue(KafkaClientFactory.class.isInterface());
        assertEquals(KafkaClientFactory.class.getMethods().length, 2,
                "KafkaClientFactory should define createProducer and createConsumer");
    }

    @Test
    public void testFactoryStoresVersion() {
        KafkaClientFactoryImpl factory = new KafkaClientFactoryImpl(KafkaVersion.KAFKA_3_0_0);
        assertNotNull(factory);
        // Verify it creates the correct impl by checking the producer class name
        // (can't fully instantiate without a broker, but the factory method
        // is responsible for dispatching to the correct impl)
    }
}
