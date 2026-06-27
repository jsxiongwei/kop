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
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for the kafka-client-api module.
 *
 * Tests cover KafkaVersion, Header, ReflectionUtils, and other
 * core abstraction layer classes (Issue #7 - Compatibility Adapters).
 */
public class KafkaClientApiTest {

    // ========== KafkaVersion ==========

    @DataProvider(name = "versionSupport")
    public static Object[][] versionSupportData() {
        return new Object[][]{
                {KafkaVersion.DEFAULT, true, true},
                {KafkaVersion.KAFKA_3_0_0, true, true},
                {KafkaVersion.KAFKA_2_8_0, true, true},
                {KafkaVersion.KAFKA_1_0_0, true, true},
                {KafkaVersion.KAFKA_0_10_0_0, false, true},
                {KafkaVersion.KAFKA_0_9_0_0, false, false},
        };
    }

    @Test(dataProvider = "versionSupport")
    public void testVersionFeatureSupport(KafkaVersion version,
                                          boolean expectsHeaderSupport,
                                          boolean expectsSaslPlainSupport) {
        assertEquals(version.supportHeader(), expectsHeaderSupport,
                version + " header support should be " + expectsHeaderSupport);
        assertEquals(version.supportSaslPlainAuthentication(), expectsSaslPlainSupport,
                version + " SASL/PLAIN support should be " + expectsSaslPlainSupport);
    }

    @Test
    public void testVersionValues() {
        KafkaVersion[] versions = KafkaVersion.values();
        assertTrue(versions.length >= 6, "Should have at least 6 version entries");
        assertEquals(KafkaVersion.valueOf("DEFAULT"), KafkaVersion.DEFAULT);
        assertEquals(KafkaVersion.valueOf("KAFKA_3_0_0"), KafkaVersion.KAFKA_3_0_0);
        assertEquals(KafkaVersion.valueOf("KAFKA_2_8_0"), KafkaVersion.KAFKA_2_8_0);
        assertEquals(KafkaVersion.valueOf("KAFKA_1_0_0"), KafkaVersion.KAFKA_1_0_0);
        assertEquals(KafkaVersion.valueOf("KAFKA_0_10_0_0"), KafkaVersion.KAFKA_0_10_0_0);
        assertEquals(KafkaVersion.valueOf("KAFKA_0_9_0_0"), KafkaVersion.KAFKA_0_9_0_0);
    }

    @DataProvider(name = "serializerNames")
    public static Object[][] serializerNames() {
        return new Object[][]{
                {KafkaVersion.DEFAULT, "org.apache.kafka.common.serialization.StringSerializer"},
                {KafkaVersion.KAFKA_3_0_0, "org.apache.kafka300.common.serialization.StringSerializer"},
                {KafkaVersion.KAFKA_2_8_0, "org.apache.kafka280.common.serialization.StringSerializer"},
                {KafkaVersion.KAFKA_1_0_0, "org.apache.kafka100.common.serialization.StringSerializer"},
                {KafkaVersion.KAFKA_0_10_0_0, "org.apache.kafka010.common.serialization.StringSerializer"},
                {KafkaVersion.KAFKA_0_9_0_0, "org.apache.kafka009.common.serialization.StringSerializer"},
        };
    }

    @Test(dataProvider = "serializerNames")
    public void testGetStringSerializer(KafkaVersion version, String expectedClass) {
        assertEquals(version.getStringSerializer(), expectedClass);
    }

    @Test(dataProvider = "serializerNames")
    public void testGetStringDeserializer(KafkaVersion version, String expectedClass) {
        String expected = expectedClass.replace("StringSerializer", "StringDeserializer");
        assertEquals(version.getStringDeserializer(), expected);
    }

    @Test
    public void testVersionName() {
        assertEquals(KafkaVersion.DEFAULT.getName(), "default");
        assertEquals(KafkaVersion.KAFKA_3_0_0.getName(), "300");
        assertEquals(KafkaVersion.KAFKA_2_8_0.getName(), "280");
        assertEquals(KafkaVersion.KAFKA_1_0_0.getName(), "100");
        assertEquals(KafkaVersion.KAFKA_0_10_0_0.getName(), "010");
        assertEquals(KafkaVersion.KAFKA_0_9_0_0.getName(), "009");
    }

    // ========== Header ==========

    @Test
    public void testHeaderConstruction() {
        Header header = new Header("content-type", "application/json");
        assertEquals(header.getKey(), "content-type");
        assertEquals(header.getValue(), "application/json");
    }

    @Test
    public void testHeaderEqualsAndHashCode() {
        Header h1 = new Header("key1", "value1");
        Header h2 = new Header("key1", "value1");
        Header h3 = new Header("key1", "value2");
        Header h4 = new Header("key2", "value1");

        assertEquals(h1, h2, "Headers with same key/value should be equal");
        assertEquals(h1.hashCode(), h2.hashCode(), "Hash codes should match for equal headers");
        assertFalse(h1.equals(h3), "Different values should not be equal");
        assertFalse(h1.equals(h4), "Different keys should not be equal");
        assertFalse(h1.equals(null), "Should not be equal to null");
        assertFalse(h1.equals("string"), "Should not be equal to different type");
    }

    @Test
    public void testFromHeadersWithNullInput() {
        assertNull(Header.fromHeaders(null), "Null input should return null");
    }

    @Test
    public void testFromHeadersWithEmptyInput() {
        assertNull(Header.fromHeaders(new Object[0]), "Empty array should return null");
    }

    @Test
    public void testToHeadersWithNullInput() {
        assertNull(Header.toHeaders(null, (k, v) -> null), "Null input should return null");
    }

    @Test
    public void testToHeadersWithEmptyList() {
        assertNull(Header.toHeaders(Collections.emptyList(), (k, v) -> null), "Empty list should return null");
    }

    @Test
    public void testToHeadersWithSingleHeader() {
        List<Header> headers = Collections.singletonList(new Header("key1", "value1"));
        List<String> result = Header.toHeaders(headers, (k, v) -> k + ":" + new String(v, StandardCharsets.UTF_8));
        assertNotNull(result);
        assertEquals(result.size(), 1);
        assertEquals(result.get(0), "key1:value1");
    }

    // ========== ReflectionUtils ==========

    @Test
    public void testReflectionUtilsInvoke() {
        String testStr = "hello";
        Object result = ReflectionUtils.invoke(String.class, "toUpperCase", testStr);
        assertEquals(result, "HELLO");
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testReflectionUtilsInvokeNonExistentMethod() {
        ReflectionUtils.invoke(String.class, "nonExistentMethod", "test");
    }

    // ========== ProducerConfiguration ==========

    @Test
    public void testProducerConfigurationBasic() {
        ProducerConfiguration config = ProducerConfiguration.builder()
                .bootstrapServers("localhost:9092")
                .keySerializer("org.apache.kafka.common.serialization.StringSerializer")
                .valueSerializer("org.apache.kafka.common.serialization.StringSerializer")
                .build();

        java.util.Properties props = config.toProperties();
        assertEquals(props.getProperty("bootstrap.servers"), "localhost:9092");
        assertEquals(props.getProperty("key.serializer"),
                "org.apache.kafka.common.serialization.StringSerializer");
    }

    @Test
    public void testProducerConfigurationWithAuth() {
        ProducerConfiguration config = ProducerConfiguration.builder()
                .bootstrapServers("localhost:9092")
                .securityProtocol("SASL_PLAINTEXT")
                .saslMechanism("PLAIN")
                .userName("admin")
                .password("admin")
                .keySerializer("org.apache.kafka.common.serialization.StringSerializer")
                .valueSerializer("org.apache.kafka.common.serialization.StringSerializer")
                .build();

        java.util.Properties props = config.toProperties();
        assertEquals(props.getProperty("security.protocol"), "SASL_PLAINTEXT");
        assertEquals(props.getProperty("sasl.mechanism"), "PLAIN");
        assertTrue(props.getProperty("sasl.jaas.config").contains("username=\"admin\""));
    }

    // ========== ConsumerConfiguration ==========

    @Test
    public void testConsumerConfigurationBasic() {
        ConsumerConfiguration config = ConsumerConfiguration.builder()
                .bootstrapServers("localhost:9092")
                .groupId("test-group")
                .build();

        java.util.Properties props = config.toProperties();
        assertEquals(props.getProperty("bootstrap.servers"), "localhost:9092");
        assertEquals(props.getProperty("group.id"), "test-group");
    }

    @Test
    public void testConsumerConfigurationFull() {
        ConsumerConfiguration config = ConsumerConfiguration.builder()
                .bootstrapServers("localhost:9092")
                .groupId("test-group")
                .keyDeserializer("org.apache.kafka.common.serialization.StringDeserializer")
                .valueDeserializer("org.apache.kafka.common.serialization.StringDeserializer")
                .fromEarliest(false)
                .build();

        java.util.Properties props = config.toProperties();
        assertEquals(props.getProperty("bootstrap.servers"), "localhost:9092");
        assertEquals(props.getProperty("group.id"), "test-group");
        assertEquals(props.getProperty("auto.offset.reset"), "latest");
    }

    // ========== TopicOffsetAndMetadata ==========

    @Test
    public void testTopicOffsetAndMetadata() {
        TopicOffsetAndMetadata offset = new TopicOffsetAndMetadata("test-topic", 0, 100L);
        assertEquals(offset.getTopic(), "test-topic");
        assertEquals(offset.getPartition(), 0);
        assertEquals(offset.getOffset(), 100L);
    }
}
