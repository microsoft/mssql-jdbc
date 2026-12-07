package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/**
 * Unit test for TDSTokenHandler onDone method, specifically testing
 * severity 25 (fatal) error handling and SQLServerError generation.
 */
public class TDSTokenHandlerTest {

    private static final String INVALID_TDS = "simulated invalid TDS";
    private static final String FEATURE_ACK_INVALID_TDS = SQLServerException.getErrString("R_invalidTDS");
    private static final int MAX_TOKEN_DATA_LENGTH = 1024 * 1024;
    private SQLServerConnection con;
    private TDSCommand command;

    @BeforeEach
    void setUpPlpStreams() throws Exception {
        con = mock(SQLServerConnection.class);
        doThrow(new SQLServerException(INVALID_TDS, null)).when(con).throwInvalidTDS();
        command = mock(TDSCommand.class);
        when(command.getTDSWriter()).thenReturn(mock(TDSWriter.class));
        when(command.readingResponse()).thenReturn(false);
    }

    @ParameterizedTest
    @ValueSource(longs = {0x80000000L, 0xFFFFFFFFL, 0x100000000L, Long.MAX_VALUE, Long.MIN_VALUE, -3L})
    void testOutOfRangeDeclaredLengthIsRejected(long length) throws Exception {
        SQLServerException e = assertThrows(SQLServerException.class,
                () -> PLPInputStream.makeStream(reader(header(length)), InputStreamGetterArgs.getDefaultArgs(), null));
        assertEquals(INVALID_TDS, e.getMessage());
        e = assertThrows(SQLServerException.class, () -> PLPXMLInputStream.makeXMLStream(reader(header(length)),
                InputStreamGetterArgs.getDefaultArgs(), null));
        assertEquals(INVALID_TDS, e.getMessage());
    }

    @ParameterizedTest
    @ValueSource(longs = {Integer.MAX_VALUE, PLPInputStream.UNKNOWN_PLP_LEN})
    void testAccumulatedSizeIsLimitedWhenSkipping(long declaredLength) throws Exception {
        TDSReader reader = mockReader();
        when(reader.readUnsignedInt()).thenReturn((long) Integer.MAX_VALUE, 1L);
        try (PLPInputStream stream = new PLPInputStream(reader, declaredLength, false, false, null)) {
            IOException e = assertThrows(IOException.class, () -> stream.skip(Integer.MAX_VALUE));
            assertEquals(INVALID_TDS, e.getCause().getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {Integer.MAX_VALUE, PLPInputStream.UNKNOWN_PLP_LEN})
    void testMaximumTotalSizeIsAcceptedWithoutAllocatingPayload(long declaredLength) throws Exception {
        TDSReader reader = mockReader();
        when(reader.readUnsignedInt()).thenReturn((long) Integer.MAX_VALUE - 1, 1L, 0L);
        try (PLPInputStream stream = new PLPInputStream(reader, declaredLength, false, false, null)) {
            assertEquals(Integer.MAX_VALUE, stream.skip(Integer.MAX_VALUE));
            assertEquals(-1, stream.read());
        }
    }

    @Test
    void testChunksExceedingKnownLengthAreRejected() throws Exception {
        PLPInputStream stream = PLPInputStream.makeStream(reader(plp(2, new byte[] {1, 2, 3})),
                InputStreamGetterArgs.getDefaultArgs(), null);
        IOException e = assertThrows(IOException.class, stream::available);
        assertEquals(INVALID_TDS, e.getCause().getMessage());
    }

    @ParameterizedTest
    @ValueSource(longs = {5, PLPInputStream.UNKNOWN_PLP_LEN})
    void testNormalMultiChunkValue(long declaredLength) throws Exception {
        assertArrayEquals(new byte[] {1, 2, 3, 4, 5},
                readPlp(plp(declaredLength, new byte[] {1, 2}, new byte[] {3, 4, 5})));
    }

    @Test
    void testEmptyValues() throws Exception {
        assertArrayEquals(new byte[0], readPlp(plp(0)));
        assertArrayEquals(new byte[0], readPlp(plp(PLPInputStream.UNKNOWN_PLP_LEN)));
    }

    @Test
    void testXmlValue() throws Exception {
        PLPXMLInputStream stream = PLPXMLInputStream.makeXMLStream(reader(plp(4, new byte[] {1, 2, 3, 4})),
                InputStreamGetterArgs.getDefaultArgs(), null);
        assertArrayEquals(new byte[] {(byte) 0xFF, (byte) 0xFE, 1, 2, 3, 4}, stream.getBytes());
    }

    @Test
    void testMarkResetRestoresSizeAccounting() throws Exception {
        TDSReader reader = mockReader();
        when(reader.mark()).thenReturn(mock(TDSReaderMark.class));
        when(reader.readUnsignedInt()).thenReturn((long) Integer.MAX_VALUE - 1, 1L, 0L, 1L, 0L);
        try (PLPInputStream stream = new PLPInputStream(reader, PLPInputStream.UNKNOWN_PLP_LEN, false, false, null)) {
            assertEquals(1, stream.skip(1));
            stream.mark(Integer.MAX_VALUE);
            assertEquals((long) Integer.MAX_VALUE - 1, stream.skip(Integer.MAX_VALUE));
            stream.reset();
            assertEquals((long) Integer.MAX_VALUE - 1, stream.skip(Integer.MAX_VALUE));
        }
    }

    @Test
    void testMarkResetAcrossRealChunkBoundaries() throws Exception {
        PLPInputStream stream = PLPInputStream.makeStream(reader(plp(5, new byte[] {1, 2}, new byte[] {3, 4, 5})),
                InputStreamGetterArgs.getDefaultArgs(), null);
        assertEquals(1, stream.read());
        stream.mark(10);
        byte[] remaining = new byte[4];
        assertEquals(4, stream.read(remaining));
        assertArrayEquals(new byte[] {2, 3, 4, 5}, remaining);
        stream.reset();
        assertEquals(4, stream.read(remaining));
        assertArrayEquals(new byte[] {2, 3, 4, 5}, remaining);
    }

    @ParameterizedTest
    @ValueSource(longs = {3 * 1024 * 1024 + 123, PLPInputStream.UNKNOWN_PLP_LEN})
    void testLargeValueAboveInitialAllocation(long declaredLength) throws Exception {
        byte[] data = new byte[3 * 1024 * 1024 + 123];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i * 31 + 7);
        }
        byte[][] chunks = new byte[(data.length + 7999) / 8000][];
        for (int i = 0; i < chunks.length; i++) {
            chunks[i] = Arrays.copyOfRange(data, i * 8000, Math.min(data.length, (i + 1) * 8000));
        }
        assertArrayEquals(data, readPlp(plp(declaredLength, chunks)));
    }

    @Test
    void testValueEndingBeforeDeclaredLengthIsRejected() throws Exception {
        SQLServerException e = assertThrows(SQLServerException.class,
                () -> readPlp(plp(6, new byte[] {1, 2, 3, 4, 5})));
        assertEquals(INVALID_TDS, e.getMessage());

        PLPInputStream stream = PLPInputStream.makeStream(reader(plp(6, new byte[] {1, 2, 3, 4, 5})),
                InputStreamGetterArgs.getDefaultArgs(), null);
        IOException readError = assertThrows(IOException.class, () -> stream.read(new byte[10]));
        assertEquals(INVALID_TDS, readError.getCause().getMessage());
    }

    private TDSReader mockReader() throws SQLServerException {
        TDSReader reader = mock(TDSReader.class);
        doThrow(new SQLServerException(INVALID_TDS, null)).when(reader).throwInvalidTDS();
        // A zero mock packet size lets close release the stream without draining a fabricated large payload.
        when(reader.getConnection()).thenReturn(con);
        return reader;
    }

    private byte[] readPlp(byte[] wire) throws Exception {
        PLPInputStream stream = PLPInputStream.makeStream(reader(wire), InputStreamGetterArgs.getDefaultArgs(), null);
        assertNotNull(stream);
        return stream.getBytes();
    }

    private TDSReader reader(byte[] wire) {
        TDSReader reader = new TDSReader(null, con, command);
        TDSPacket previous = reader.mark().packet;
        for (int offset = 0; offset < wire.length; offset += 512) {
            byte[] payload = Arrays.copyOfRange(wire, offset, Math.min(wire.length, offset + 512));
            TDSPacket packet = new TDSPacket(payload.length);
            System.arraycopy(payload, 0, packet.payload, 0, payload.length);
            packet.payloadLength = payload.length;
            previous.next = packet;
            previous = packet;
        }
        return reader;
    }

    private byte[] header(long length) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(length).array();
    }

    private byte[] plp(long declaredLength, byte[]... chunks) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header(declaredLength), 0, 8);
        for (byte[] chunk : chunks) {
            byte[] length = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(chunk.length).array();
            out.write(length, 0, 4);
            out.write(chunk, 0, chunk.length);
        }
        out.write(new byte[4], 0, 4);
        return out.toByteArray();
    }

    @Mock
    private TDSReader mockTdsReader;
    
    @Mock
    private SQLServerConnection mockConnection;
    
    @Mock
    private IdleConnectionResiliency mockSessionRecovery;
    
    @Mock
    private TDSCommand mockCommand;
    
    @BeforeEach
    void setUp() throws SQLServerException {
        MockitoAnnotations.openMocks(this);
        
        // Setup basic mocks
        when(mockTdsReader.getConnection()).thenReturn(mockConnection);
        when(mockConnection.getSessionRecovery()).thenReturn(mockSessionRecovery);
        when(mockTdsReader.getCommand()).thenReturn(mockCommand);
        
        // Mock the TDS data reading methods that StreamDone.setFromTDS() needs
        when(mockTdsReader.readUnsignedByte()).thenReturn(TDS.TDS_DONE); // token type
        when(mockTdsReader.readShort()).thenReturn((short) 0); // status and curCmd
        when(mockTdsReader.readLong()).thenReturn(0L); // rowCount
    }
    
    /**
     * Simplified test case specifically for Severity 20 fatal error simulation.
     * This test mocks the TDS status flags to simulate a severity 20 error
     * and verifies that SQLServerError is properly generated.
     */
    @Test
    void testSeverity20FatalErrorSimulation() throws SQLServerException {
        // Arrange - Simulate severity 20 fatal error with DONE_SRVERROR status
        short severity20ErrorStatus = (short) (TDS.DONE_SRVERROR);
        
        // Mock TDSReader to return the error status that would be set for severity 20 errors
        when(mockTdsReader.peekStatusFlag()).thenReturn(severity20ErrorStatus);
        
        // Override the readShort to return the error status for the StreamDone.setFromTDS() call
        // The first readShort call is for the status field in StreamDone
        when(mockTdsReader.readShort())
            .thenReturn(severity20ErrorStatus);

        // Create token handler to test
        TDSTokenHandler handler = new TDSTokenHandler("Severity20Test");
        
        // Act - Call onDone method which should detect the error status and create SQLServerError
        handler.onDone(mockTdsReader);
        
        // Verify that SQLServerError was generated due to the error status
        SQLServerError generatedError = handler.getDatabaseError();
        assertNotNull(generatedError, "SQLServerError must be generated for severity 20 error condition");

        // Verify the error message is the expected server error message
        String expectedErrorMessage = SQLServerException.getErrString("R_severeError");
        assertEquals(expectedErrorMessage, generatedError.getErrorMessage(), 
                "Generated error should have R_severeError message for fatal errors");
       
    }

    /**
     * FEATUREEXTACK, SESSIONSTATE, and FEDAUTHINFO length validation and parsing tests.
     */
    @Nested
    class FeatureExtAckTests {
        private SQLServerConnection connection;
        private TDSCommand command;

        @BeforeEach
        void setUpFeatureExtAck() throws SQLServerException {
            connection = new SQLServerConnection("FeatureExtAckTest");
            connection.columnEncryptionSetting = ColumnEncryptionSetting.DISABLED.toString();
            command = mock(TDSCommand.class);
            when(command.getTDSWriter()).thenReturn(mock(TDSWriter.class));
            when(command.readingResponse()).thenReturn(false);
        }

        @ParameterizedTest
        @ValueSource(ints = {-1, Integer.MIN_VALUE})
        void testNegativeLengthsAreRejected(int declaredLength) {
            SQLServerException error = assertThrows(SQLServerException.class, () -> TDSParser.parse(
                    reader(feature(TDS.TDS_FEATURE_EXT_AE, declaredLength, new byte[0], false).array()),
                    "FeatureExtAckTest"));
            assertEquals(FEATURE_ACK_INVALID_TDS, error.getMessage());
        }

        @ParameterizedTest
        @ValueSource(ints = {1024 * 1024 + 1, 128 * 1024 * 1024, Integer.MAX_VALUE})
        void testOversizedLengthIsRejectedBeforeReadingBody(int declaredLength) throws SQLServerException {
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_AE, declaredLength);
        }

        @Test
        void testPerFeatureLimitsAreEnforcedBeforeReadingBody() throws SQLServerException {
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_FEDAUTH, 1);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_VECTORSUPPORT, 2);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_JSONSUPPORT, 2);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, 2);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_DATACLASSIFICATION, 3);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_UTF8SUPPORT, 5);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_AZURESQLDNSCACHING, 5);
            assertRejectedBeforeReadingBody(TDS.TDS_FEATURE_EXT_USERAGENT, 5);
        }

        @Test
        void testShortFixedLengthBodiesKeepFeatureErrors() {
            byte[] features = {TDS.TDS_FEATURE_EXT_DATACLASSIFICATION, TDS.TDS_FEATURE_EXT_VECTORSUPPORT,
                    TDS.TDS_FEATURE_EXT_JSONSUPPORT, TDS.TDS_FEATURE_EXT_ENHANCEDROUTING};
            String[] errors = {"R_UnknownDataClsTokenNumber", "R_unknownVectorSupportValue", "R_unknownJSONSupportValue",
                    "R_enhancedRoutingFeatureAckContainsExtraData"};
            for (int i = 0; i < features.length; i++) {
                byte[] response = feature(features[i], 0, new byte[0], true).array();
                SQLServerException error = assertThrows(SQLServerException.class,
                        () -> TDSParser.parse(reader(response), "FeatureExtAckTest"));
                assertEquals(SQLServerException.getErrString(errors[i]), error.getMessage());
            }
        }

        @Test
        void testSmallFeaturesAcceptBodiesUpToLimit() throws SQLServerException {
            byte[] features = {TDS.TDS_FEATURE_EXT_UTF8SUPPORT, TDS.TDS_FEATURE_EXT_AZURESQLDNSCACHING,
                    TDS.TDS_FEATURE_EXT_USERAGENT};
            for (byte featureId : features) {
                TDSParser.parse(reader(feature(featureId, 4, new byte[] {1, 0, 0, 0}, true).array()),
                        "FeatureExtAckTest");
            }
        }

        @Test
        void testIgnoredAcknowledgementsDuringRoutingKeepGeneralLimit() throws Exception {
            Field routingInfo = SQLServerConnection.class.getDeclaredField("routingInfo");
            routingInfo.setAccessible(true);
            routingInfo.set(connection, new ServerPortPlaceHolder("routed-server", 1433, null, "mydb", false));

            TDSParser.parse(reader(feature(TDS.TDS_FEATURE_EXT_FEDAUTH, 8, new byte[8], true).array()),
                    "FeatureExtAckTest");
        }

        @ParameterizedTest
        @ValueSource(ints = {0, 3, 4096, 4097})
        void testTruncatedBodiesAreRejected(int actualLength) {
            SQLServerException error = assertThrows(SQLServerException.class, () -> TDSParser.parse(
                    reader(feature(TDS.TDS_FEATURE_EXT_AE, actualLength + 1, aeBody(actualLength), false).array()),
                    "FeatureExtAckTest"));
            assertEquals(FEATURE_ACK_INVALID_TDS, error.getMessage());
        }

        @ParameterizedTest
        @ValueSource(ints = {128 * 1024 * 1024, Integer.MAX_VALUE})
        void testLargeDeclaredLengthWithoutBodyIsRejected(int declaredLength) {
            SQLServerException error = assertThrows(SQLServerException.class, () -> TDSParser.parse(
                    reader(feature(TDS.TDS_FEATURE_EXT_AE, declaredLength, new byte[0], false).array()),
                    "FeatureExtAckTest"));
            assertEquals(FEATURE_ACK_INVALID_TDS, error.getMessage());
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 5, 4096, 4097, 12001, 1024 * 1024})
        void testValidBodiesAcrossPacketsPreserveFollowingFeature(int length) throws SQLServerException {
            ByteBuffer wire = feature(TDS.TDS_FEATURE_EXT_AE, length, aeBody(length), false);
            ByteBuffer response = ByteBuffer.allocate(wire.capacity() + 7).order(ByteOrder.LITTLE_ENDIAN);
            response.put(wire.array()).put(TDS.TDS_FEATURE_EXT_VECTORSUPPORT).putInt(1).put((byte) 1)
                    .put((byte) TDS.FEATURE_EXT_TERMINATOR);

            TDSParser.parse(reader(response.array()), "FeatureExtAckTest");

            assertEquals(1, connection.getNegotiatedVectorVersion());
        }

        @ParameterizedTest
        @ValueSource(ints = {4089, 4090, 4091, 12001})
        void testSessionRecoveryBodyPreservedAcrossChunksAndPackets(int length) throws SQLServerException {
            byte[] state = new byte[length];
            for (int i = 0; i < state.length; i++) {
                state[i] = (byte) (i * 31 + i / 251);
            }
            int stateId = 42;
            int bodyLength = 6 + state.length;
            ByteBuffer response = ByteBuffer.allocate(6 + bodyLength + 7).order(ByteOrder.LITTLE_ENDIAN);
            response.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(TDS.TDS_FEATURE_EXT_SESSIONRECOVERY).putInt(bodyLength)
                    .put((byte) stateId).put((byte) 0xFF).putInt(state.length).put(state)
                    .put(TDS.TDS_FEATURE_EXT_VECTORSUPPORT).putInt(1).put((byte) 1).put((byte) TDS.FEATURE_EXT_TERMINATOR);
            IdleConnectionResiliency recovery = connection.getSessionRecovery();
            recovery.setSessionStateTable(new SessionStateTable());

            TDSParser.parse(reader(response.array()), "FeatureExtAckTest");

            assertArrayEquals(state, recovery.getSessionStateTable().getSessionStateInitial()[stateId]);
            assertTrue(recovery.isConnectionRecoveryPossible());
            assertEquals(1, connection.getNegotiatedVectorVersion());
        }

        @Test
        void testMalformedSessionRecoveryLengthsAreRejected() {
            byte[][] malformed = {
                    {42},
                    {42, (byte) 0xFF, 1, 0, 0},
                    {42, 2, 1},
                    {42, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F},
                    {42, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF}
            };
            connection.getSessionRecovery().setSessionStateTable(new SessionStateTable());
            for (byte[] body : malformed) {
                ByteBuffer response = ByteBuffer.allocate(7 + body.length).order(ByteOrder.LITTLE_ENDIAN);
                response.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(TDS.TDS_FEATURE_EXT_SESSIONRECOVERY)
                        .putInt(body.length).put(body).put((byte) TDS.FEATURE_EXT_TERMINATOR);
                SQLServerException error = assertThrows(SQLServerException.class,
                        () -> TDSParser.parse(reader(response.array()), "FeatureExtAckTest"));
                assertEquals(FEATURE_ACK_INVALID_TDS, error.getMessage());
            }
        }

        @Test
        void testFixedLengthFeaturesAcceptValidBodies() throws SQLServerException {
            byte[][] features = {
                    {TDS.TDS_FEATURE_EXT_DATACLASSIFICATION, 1, 1},
                    {TDS.TDS_FEATURE_EXT_VECTORSUPPORT, 1},
                    {TDS.TDS_FEATURE_EXT_JSONSUPPORT, 1},
                    {TDS.TDS_FEATURE_EXT_ENHANCEDROUTING, 1}
            };
            for (byte[] feature : features) {
                ByteBuffer response = ByteBuffer.allocate(6 + feature.length).order(ByteOrder.LITTLE_ENDIAN);
                response.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(feature[0]).putInt(feature.length - 1)
                        .put(feature, 1, feature.length - 1).put((byte) TDS.FEATURE_EXT_TERMINATOR);
                TDSParser.parse(reader(response.array()), "FeatureExtAckTest");
            }
        }

        @Test
        void testAlwaysEncryptedAcknowledgement() throws SQLServerException {
            byte[] response = {(byte) TDS.TDS_FEATURE_EXTENSION_ACK, TDS.TDS_FEATURE_EXT_AE, 1, 0, 0, 0,
                    TDS.COLUMNENCRYPTION_VERSION1, (byte) TDS.FEATURE_EXT_TERMINATOR};
            TDSParser.parse(reader(response), "FeatureExtAckTest");
        }

        @ParameterizedTest
        @ValueSource(ints = {TDS.TDS_FEDAUTH_LIBRARY_SECURITYTOKEN, TDS.TDS_FEDAUTH_LIBRARY_ADAL})
        void testFederatedAuthenticationAcknowledgement(int libraryType) throws Exception {
            Field requested = SQLServerConnection.class.getDeclaredField("federatedAuthenticationRequested");
            requested.setAccessible(true);
            requested.setBoolean(connection, true);
            Field data = SQLServerConnection.class.getDeclaredField("fedAuthFeatureExtensionData");
            data.setAccessible(true);
            data.set(connection, connection.new FederatedAuthenticationFeatureExtensionData(libraryType, false,
                    new byte[0]));
            byte[] response = {(byte) TDS.TDS_FEATURE_EXTENSION_ACK, TDS.TDS_FEATURE_EXT_FEDAUTH, 0, 0, 0, 0,
                    (byte) TDS.FEATURE_EXT_TERMINATOR};
            TDSParser.parse(reader(response), "FeatureExtAckTest");
        }

        @Test
        void testEmptyBodyStillReachesFeatureValidation() {
            SQLServerException error = assertThrows(SQLServerException.class, () -> connection.processFeatureExtAck(
                    reader(feature(TDS.TDS_FEATURE_EXT_UTF8SUPPORT, 0, new byte[0], true).array())));
            assertEquals(SQLServerException.getErrString("R_unknownUTF8SupportValue"), error.getMessage());
        }

        @Test
        void testTerminatorWithoutFeatures() throws SQLServerException {
            connection.processFeatureExtAck(
                    reader(new byte[] {(byte) TDS.TDS_FEATURE_EXTENSION_ACK, TDS.FEATURE_EXT_TERMINATOR}));
        }

        @Test
        void testOversizedSessionStateTokenIsRejectedBeforeReadingState() throws SQLServerException {
            enableSessionRecovery();
            TDSReader reader = invalidTdsReader();
            when(reader.readUnsignedByte()).thenReturn(TDS.TDS_SESSION_STATE);
            when(reader.readUnsignedInt()).thenReturn((long) MAX_TOKEN_DATA_LENGTH + 1);

            assertInvalidTds(() -> connection.processSessionState(reader));
            verify(reader, never()).readInt();
            verify(reader, never()).readBytes(any(byte[].class), anyInt(), anyInt());
            assertTrue(connection.getSessionRecovery().getSessionStateTable().isMasterRecoveryDisabled());
        }

        @ParameterizedTest
        @ValueSource(longs = {1L, Integer.MAX_VALUE, 0xFFFFFFFFL})
        void testSessionStateValueLengthIsRejectedBeforeAllocation(long declaredLength) throws SQLServerException {
            enableSessionRecovery();
            TDSReader reader = invalidTdsReader();
            when(reader.readUnsignedByte()).thenReturn(TDS.TDS_SESSION_STATE, 1, 42, 0xFF);
            when(reader.readUnsignedInt()).thenReturn(11L, declaredLength);

            assertInvalidTds(() -> connection.processSessionState(reader));
            verify(reader, never()).readBytes(any(byte[].class), anyInt(), anyInt());
            verify(reader, never()).readSkipBytes(anyInt());
            SessionStateTable table = connection.getSessionRecovery().getSessionStateTable();
            assertNull(table.getSessionStateDelta()[42]);
            assertTrue(table.isMasterRecoveryDisabled());
        }

        @ParameterizedTest
        @ValueSource(ints = {3, 300})
        void testValidSessionStateIsParsed(int length) throws SQLServerException {
            enableSessionRecovery();
            byte[] state = new byte[length];
            for (int i = 0; i < state.length; i++) {
                state[i] = (byte) i;
            }
            int lengthFieldSize = length < 0xFF ? 1 : 5;
            int dataLength = 4 + 1 + 1 + lengthFieldSize + length;
            ByteBuffer wire = ByteBuffer.allocate(5 + dataLength).order(ByteOrder.LITTLE_ENDIAN);
            wire.put((byte) TDS.TDS_SESSION_STATE).putInt(dataLength).putInt(0).put((byte) 1).put((byte) 42);
            if (length < 0xFF) {
                wire.put((byte) length);
            } else {
                wire.put((byte) 0xFF).putInt(length);
            }
            wire.put(state);

            connection.processSessionState(reader(wire.array()));

            assertArrayEquals(state, connection.getSessionRecovery().getSessionStateTable().getSessionStateDelta()[42]
                    .getData());
        }

        @Test
        void testOversizedFedAuthInfoTokenIsRejectedBeforeReadingBody() throws SQLServerException {
            TDSReader reader = invalidTdsReader();
            when(reader.readUnsignedByte()).thenReturn(TDS.TDS_FEDAUTHINFO);
            when(reader.readInt()).thenReturn(MAX_TOKEN_DATA_LENGTH + 1);

            assertInvalidTds(() -> connection.processFedAuthInfo(reader, null));
            verify(reader, times(1)).readInt();
            verify(reader, never()).readBytes(any(byte[].class), anyInt(), anyInt());
        }

        @ParameterizedTest
        @ValueSource(ints = {-1, 3, Integer.MAX_VALUE})
        void testFedAuthInfoOptionLengthIsRejectedBeforeAllocation(int optionLength) {
            ByteBuffer wire = ByteBuffer.allocate(20).order(ByteOrder.LITTLE_ENDIAN);
            wire.put((byte) TDS.TDS_FEDAUTHINFO).putInt(15).putInt(1).put(TDS.FEDAUTH_INFO_ID_SPN)
                    .putInt(optionLength).putInt(13).put(new byte[2]);

            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> connection.processFedAuthInfo(reader(wire.array()), null));
            assertEquals(SQLServerException.getErrString("R_FedAuthInfoFailedToReadData"), error.getMessage());
            assertNull(error.getCause());
        }

        @Test
        void testValidSqlVariantBinaryValueIsRead() throws SQLServerException {
            byte[] value = {1, 2, 3};
            assertArrayEquals(value, (byte[]) readSqlVariant(binaryVariant(value.length, value)));
        }

        @ParameterizedTest
        @ValueSource(ints = {8001, Integer.MAX_VALUE - 4})
        void testOversizedSqlVariantBinaryValueIsRejected(int dataLength) {
            byte[] value = dataLength <= 8001 ? new byte[dataLength] : new byte[0];
            assertInvalidTds(() -> readSqlVariant(binaryVariant(dataLength, value)));
        }

        @Test
        void testNegativeSqlVariantBinaryValueLengthIsRejected() {
            assertInvalidTds(() -> readSqlVariant(binaryVariant(-3, new byte[0])));
        }

        @Test
        void testOversizedSqlVariantCharacterValueIsRejected() {
            int dataLength = 8001;
            int variantLength = 2 + 7 + dataLength;
            ByteBuffer wire = ByteBuffer.allocate(11 + 4 + variantLength).order(ByteOrder.LITTLE_ENDIAN);
            putSqlVariantTypeInfo(wire, variantLength);
            wire.putInt(variantLength).put(TDSType.BIGVARCHAR.byteValue()).put((byte) 7)
                    .put(new byte[] {0x09, 0x04, (byte) 0xD0, 0x00, 0x34}).putShort((short) 8000)
                    .put(new byte[dataLength]);
            assertInvalidTds(() -> readSqlVariant(wire.array()));
        }

        private byte[] binaryVariant(int dataLength, byte[] value) {
            int variantLength = 2 + 2 + dataLength;
            ByteBuffer wire = ByteBuffer.allocate(11 + 8 + value.length).order(ByteOrder.LITTLE_ENDIAN);
            putSqlVariantTypeInfo(wire, Math.max(variantLength, 0));
            wire.putInt(variantLength).put(TDSType.BIGVARBINARY.byteValue()).put((byte) 2)
                    .putShort((short) Math.min(Math.max(dataLength, 0), 8000)).put(value);
            return wire.array();
        }

        private void putSqlVariantTypeInfo(ByteBuffer wire, int maxLength) {
            wire.putInt(0).putShort((short) 0).put(TDSType.SQL_VARIANT.byteValue()).putInt(maxLength);
        }

        private Object readSqlVariant(byte[] wire) throws SQLServerException {
            TDSReader reader = reader(wire);
            TypeInfo typeInfo = TypeInfo.getInstance(reader, true);
            return new DTV().getValue(JDBCType.SQL_VARIANT, 0, null, null, typeInfo, null, reader, null);
        }

        private void enableSessionRecovery() {
            IdleConnectionResiliency recovery = connection.getSessionRecovery();
            recovery.setSessionStateTable(new SessionStateTable());
            recovery.setConnectionRecoveryNegotiated(true);
        }

        private TDSReader invalidTdsReader() throws SQLServerException {
            TDSReader reader = mock(TDSReader.class);
            doThrow(new SQLServerException(FEATURE_ACK_INVALID_TDS, null)).when(reader).throwInvalidTDS();
            return reader;
        }

        private void assertInvalidTds(org.junit.jupiter.api.function.Executable executable) {
            SQLServerException error = assertThrows(SQLServerException.class, executable);
            assertEquals(FEATURE_ACK_INVALID_TDS, error.getMessage());
        }

        private void assertRejectedBeforeReadingBody(byte featureId, int declaredLength) throws SQLServerException {
            TDSReader reader = mock(TDSReader.class);
            when(reader.readUnsignedByte()).thenReturn(TDS.TDS_FEATURE_EXTENSION_ACK, (int) featureId);
            when(reader.readInt()).thenReturn(declaredLength);
            doThrow(new SQLServerException(FEATURE_ACK_INVALID_TDS, null)).when(reader).throwInvalidTDS();

            SQLServerException error = assertThrows(SQLServerException.class,
                    () -> connection.processFeatureExtAck(reader));
            assertEquals(FEATURE_ACK_INVALID_TDS, error.getMessage());
            verify(reader, never()).readBytes(any(byte[].class), anyInt(), anyInt());
        }

        /** Always Encrypted body: a supported version followed by bytes that are ignored without enclave settings. */
        private byte[] aeBody(int length) {
            byte[] body = new byte[length];
            if (length > 0) {
                body[0] = TDS.COLUMNENCRYPTION_VERSION1;
            }
            return body;
        }

        private ByteBuffer feature(byte featureId, int declaredLength, byte[] body, boolean terminate) {
            ByteBuffer wire = ByteBuffer.allocate(6 + body.length + (terminate ? 1 : 0)).order(ByteOrder.LITTLE_ENDIAN);
            wire.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(featureId).putInt(declaredLength).put(body);
            if (terminate) {
                wire.put((byte) TDS.FEATURE_EXT_TERMINATOR);
            }
            return wire;
        }

        private TDSReader reader(byte[] wire) {
            TDSReader reader = new TDSReader(null, connection, command);
            TDSPacket previous = reader.mark().packet;
            for (int offset = 0; offset < wire.length; offset += 512) {
                int length = Math.min(512, wire.length - offset);
                TDSPacket packet = new TDSPacket(length);
                System.arraycopy(wire, offset, packet.payload, 0, length);
                packet.payloadLength = length;
                previous.next = packet;
                previous = packet;
            }
            return reader;
        }
    }
}
