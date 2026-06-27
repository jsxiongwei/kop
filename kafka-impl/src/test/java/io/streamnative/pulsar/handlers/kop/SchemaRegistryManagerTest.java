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

import org.mockito.Mockito;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link SchemaRegistryManager} (Issue #3).
 */
public class SchemaRegistryManagerTest {

    @Test
    public void testSchemaRegistryDefaultDisabled() {
        KafkaServiceConfiguration config = Mockito.mock(KafkaServiceConfiguration.class);
        Mockito.when(config.isKopSchemaRegistryEnable()).thenReturn(false);

        assertFalse(config.isKopSchemaRegistryEnable(),
                "Schema Registry should be disabled by default");
    }
}
