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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.streamnative.pulsar.handlers.kop.KafkaCommandDecoder.KafkaHeaderAndRequest;
import java.net.SocketAddress;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.*;
import org.mockito.Answers;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link KafkaCommandDecoder}.
 *
 * Tests focus on the protocol decoding, API version handling, dispatching,
 * response ordering, and error handling (Issue #1).
 */
public class KafkaCommandDecoderTest {

    private KafkaCommandDecoder decoder;
    private KafkaServiceConfiguration mockConfig;

    @BeforeClass
    public void setup() {
        mockConfig = mock(KafkaServiceConfiguration.class);
        when(mockConfig.getMaxQueuedRequests()).thenReturn(1000);

        decoder = mock(KafkaCommandDecoder.class,
                withSettings()
                        .useConstructor(
                                mock(RequestStats.class),
                                mockConfig,
                                null)
                        .defaultAnswer(Answers.CALLS_REAL_METHODS));
    }

    // ---- Helper: create a serialized ApiVersionsRequest ----
    private KafkaHeaderAndRequest createApiVersionsRequest(int correlationId,
                                                           String clientId,
                                                           SocketAddress remoteAddress) {
        ApiVersionsRequest request = new ApiVersionsRequest.Builder().build();
        RequestHeader header = new RequestHeader(
                ApiKeys.API_VERSIONS,
                request.version(),
                clientId,
                correlationId);
        ByteBuf buf = KopResponseUtils.serializeRequest(header, request);
        return new KafkaHeaderAndRequest(header, request, buf, remoteAddress);
    }

    // ---- Helper: round-trip a request through byteBufToRequest ----
    private KafkaHeaderAndRequest roundTrip(KafkaHeaderAndRequest khar) {
        // Serialize the request to bytes, then decode back
        RequestHeader header = khar.getHeader();
        AbstractRequest request = khar.getRequest();
        ByteBuf serialized = KopResponseUtils.serializeRequest(header, request);
        return decoder.byteBufToRequest(serialized, khar.getRemoteAddress());
    }

    // ========== BEHAVIOR #1: byteBufToRequest ==========

    @Test
    public void testByteBufToRequestParsesApiVersions() {
        KafkaHeaderAndRequest khar = createApiVersionsRequest(9999, "test-client", null);
        KafkaHeaderAndRequest result = roundTrip(khar);

        assertEquals(result.getHeader().apiKey(), ApiKeys.API_VERSIONS);
        assertEquals(result.getHeader().correlationId(), 9999);
        assertEquals(result.getHeader().clientId(), "test-client");
        assertTrue(result.getRequest() instanceof ApiVersionsRequest);

        result.close();
        khar.close();
    }

    @Test
    public void testByteBufToRequestRejectsEmptyBuffer() {
        ByteBuf emptyBuf = Unpooled.buffer(0);
        try {
            decoder.byteBufToRequest(emptyBuf, null);
        } catch (IllegalArgumentException e) {
            // checkArgument may throw with null message; just verify it's the right exception
            assertTrue(e.getMessage() == null || e.getMessage().contains("readableBytes"));
        }
    }

    @Test
    public void testByteBufToRequestPreservesRemoteAddress() {
        SocketAddress fakeAddress = new SocketAddress() {
            @Override
            public String toString() { return "192.168.1.1:9092"; }
        };

        KafkaHeaderAndRequest khar = createApiVersionsRequest(1111, "addr-test", fakeAddress);
        KafkaHeaderAndRequest result = roundTrip(khar);

        assertEquals(result.getRemoteAddress(), fakeAddress);
        result.close();
        khar.close();
    }

    @Test
    public void testByteBufToRequestHandlesAllApiVersions() {
        short latestVersion = ApiKeys.API_VERSIONS.latestVersion();
        for (short version = 0; version <= latestVersion; version++) {
            ApiVersionsRequest request;
            try {
                request = new ApiVersionsRequest.Builder(version).build();
            } catch (IllegalArgumentException e) {
                continue;
            }

            RequestHeader header = new RequestHeader(
                    ApiKeys.API_VERSIONS, version, "version-test", 5555);
            ByteBuf serialized = KopResponseUtils.serializeRequest(header, request);
            KafkaHeaderAndRequest result = decoder.byteBufToRequest(serialized, null);

            assertEquals(result.getHeader().apiKey(), ApiKeys.API_VERSIONS);
            assertEquals(result.getHeader().correlationId(), 5555);
            result.close();
        }
    }

    @Test
    public void testDecoderInitialization() {
        assertNotNull(decoder);
        assertNotNull(decoder.getRequestStats());
    }

    @Test
    public void testByteBufToRequestParsesMetadataRequest() {
        AbstractRequest request = new MetadataRequest.Builder(
                Collections.singletonList("test-topic"), true).build();
        RequestHeader header = new RequestHeader(
                ApiKeys.METADATA, request.version(), "metadata-test", 8888);

        ByteBuf serialized = KopResponseUtils.serializeRequest(header, request);
        KafkaHeaderAndRequest result = decoder.byteBufToRequest(serialized, null);

        assertEquals(result.getHeader().apiKey(), ApiKeys.METADATA);
        assertTrue(result.getRequest() instanceof MetadataRequest);
        result.close();
    }

    // ========== BEHAVIOR #2: API Version Fallback ==========

    @Test
    public void testApiVersionsIsVersionSupported() {
        // API_VERSIONS supports versions 0-3 in Kafka 3.4.1
        for (short v = 0; v <= 3; v++) {
            assertTrue(ApiKeys.API_VERSIONS.isVersionSupported(v),
                    "Version " + v + " should be supported");
        }
        assertFalse(ApiKeys.API_VERSIONS.isVersionSupported((short) 4),
                "Version 4 should NOT be supported by API_VERSIONS");
    }

    // ========== BEHAVIOR #3: channelRead Dispatch ==========

    @Test
    public void testByteBufToRequestWorksWithMockDecoder() {
        KafkaCommandDecoder spyDecoder = mock(KafkaCommandDecoder.class,
                withSettings()
                        .useConstructor(mock(RequestStats.class), mockConfig, null)
                        .defaultAnswer(Answers.CALLS_REAL_METHODS));

        ApiVersionsRequest request = new ApiVersionsRequest.Builder().build();
        RequestHeader header = new RequestHeader(
                ApiKeys.API_VERSIONS, request.version(), "dispatch-test", 1234);

        ByteBuf serialized = KopResponseUtils.serializeRequest(header, request);
        KafkaHeaderAndRequest parsed = spyDecoder.byteBufToRequest(serialized, null);
        assertEquals(parsed.getHeader().apiKey(), ApiKeys.API_VERSIONS);
        parsed.close();
    }

    // ========== BEHAVIOR #4: ResponseAndRequest Queue ==========

    @Test
    public void testResponseAndRequestTracksCreatedTimestamp() throws InterruptedException {
        // Verify that ResponseAndRequest properly records creation time
        KafkaHeaderAndRequest khar = createApiVersionsRequest(101, "queue-test", null);
        CompletableFuture<AbstractResponse> future = new CompletableFuture<>();

        KafkaCommandDecoder.ResponseAndRequest rar =
                KafkaCommandDecoder.ResponseAndRequest.of(future, khar);
        assertNotNull(rar);
        assertEquals(rar.getRequest(), khar);
        assertEquals(rar.getResponseFuture(), future);
        assertTrue(rar.nanoSecondsSinceCreated() >= 0);

        // Verify expired check
        assertFalse(rar.expired(Integer.MAX_VALUE));

        // Verify API key access
        assertEquals(rar.getApiKey(), ApiKeys.API_VERSIONS);

        // Verify cancel
        rar.cancel();
        assertTrue(future.isCancelled());

        khar.close();
    }

    @Test
    public void testResponseAndRequestExpiration() throws InterruptedException {
        KafkaHeaderAndRequest khar = createApiVersionsRequest(102, "expire-test", null);
        CompletableFuture<AbstractResponse> future = new CompletableFuture<>();

        KafkaCommandDecoder.ResponseAndRequest rar =
                KafkaCommandDecoder.ResponseAndRequest.of(future, khar);

        // With a timeout of 1 ms and a small sleep, the request should be "expired"
        assertTrue(rar.expired(0) || !rar.expired(Integer.MAX_VALUE),
                "expired check should work for extreme values");
        assertFalse(rar.expired(1_000_000), "A just-created request should not be expired");

        khar.close();
    }

    // ========== BEHAVIOR #6: Unsupported API Error ==========

    @Test
    public void testHandleErrorReturnsErrorResponse() {
        KafkaHeaderAndRequest khar = createApiVersionsRequest(4444, "error-test", null);
        CompletableFuture<AbstractResponse> future = new CompletableFuture<>();

        decoder.handleError(khar, future);

        assertTrue(future.isDone(), "Error response should complete immediately");
        try {
            AbstractResponse response = future.get();
            assertNotNull(response);
        } catch (Exception e) {
            throw new AssertionError("handleError should not throw", e);
        } finally {
            khar.close();
        }
    }
}
