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
package io.streamnative.pulsar.handlers.kop.security;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import io.streamnative.pulsar.handlers.kop.KafkaServiceConfiguration;
import java.util.Collections;
import java.util.Set;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link SaslAuthenticator}.
 *
 * Tracer bullet: verifies state machine lifecycle, error handling,
 * and edge cases of the SASL authentication flow (Issue #2).
 */
public class SaslAuthenticatorTest {

    private SaslAuthenticator authenticator;
    private PulsarAdmin mockAdmin;
    private AuthenticationService mockAuthService;
    private KafkaServiceConfiguration mockConfig;

    @BeforeClass
    public void setup() throws PulsarServerException {
        mockAdmin = mock(PulsarAdmin.class);
        mockAuthService = mock(AuthenticationService.class);
        mockConfig = mock(KafkaServiceConfiguration.class);
        when(mockConfig.getProxyRoles()).thenReturn(Collections.emptySet());
        when(mockConfig.getKopOauth2Properties()).thenReturn(new java.util.Properties());
        when(mockConfig.getRequestTimeoutMs()).thenReturn(30000);

        Set<String> allowedMechanisms = Collections.singleton("PLAIN");
        authenticator = new SaslAuthenticator(
                mockAdmin,
                mockAuthService,
                allowedMechanisms,
                mockConfig);
    }

    @Test
    // RED→GREEN Tracer Bullet #1: Initial state is NOT complete
    public void testInitialStateIsNotComplete() {
        assertFalse(authenticator.complete(),
                "SaslAuthenticator should NOT be complete before authentication");
    }

    @Test
    // RED→GREEN Tracer Bullet #2: Session is null before authentication
    public void testSessionIsNullInitially() {
        assertNull(authenticator.session(),
                "Session should be null before authentication completes");
    }

    @Test
    // RED→GREEN Tracer Bullet #3: Reset restores initial state
    public void testResetClearsState() {
        // Reset should not throw and should bring back to initial state
        authenticator.reset();
        assertFalse(authenticator.complete(),
                "After reset, authenticator should not be complete");
        assertNull(authenticator.session(),
                "After reset, session should be null");
    }

    @Test
    // RED→GREEN Tracer Bullet #4: Authentication service is accessible
    public void testAuthenticationServiceAccessible() {
        assertNotNull(authenticator.getAuthenticationService(),
                "AuthenticationService should be accessible");
        assertEquals(authenticator.getAuthenticationService(), mockAuthService,
                "Should return the same AuthenticationService instance");
    }

    // ========== Exception classes ==========

    @Test
    // RED→GREEN Tracer Bullet #5: IllegalStateException message format
    public void testIllegalStateException() {
        SaslAuthenticator.IllegalStateException e =
                new SaslAuthenticator.IllegalStateException("test error",
                        null, null);

        assertTrue(e instanceof AuthenticationException,
                "IllegalStateException should extend AuthenticationException");
        assertTrue(e.getMessage().contains("test error"),
                "Should contain the error message");
    }

    @Test
    // RED→GREEN Tracer Bullet #6: UnsupportedSaslMechanismException message
    public void testUnsupportedSaslMechanismException() {
        SaslAuthenticator.UnsupportedSaslMechanismException e =
                new SaslAuthenticator.UnsupportedSaslMechanismException("SCRAM-SHA-256");

        assertTrue(e instanceof AuthenticationException,
                "UnsupportedSaslMechanismException should extend AuthenticationException");
        assertTrue(e.getMessage().contains("SCRAM-SHA-256"),
                "Should contain the mechanism name");
        assertTrue(e.getMessage().contains("not supported"),
                "Should indicate the mechanism is not supported");
    }

    @Test
    // RED→GREEN Tracer Bullet #7: NoExpectedPropertyException message
    public void testNoExpectedPropertyException() {
        SaslAuthenticator.NoExpectedPropertyException e =
                new SaslAuthenticator.NoExpectedPropertyException("username", "property not found");

        assertTrue(e instanceof AuthenticationException,
                "NoExpectedPropertyException should extend AuthenticationException");
        assertTrue(e.getMessage().contains("username"),
                "Should contain the property name");
    }
}
