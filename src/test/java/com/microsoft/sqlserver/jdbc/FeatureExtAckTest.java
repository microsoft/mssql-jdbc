/*
 * Microsoft JDBC Driver for SQL Server
 * Copyright(c) Microsoft Corporation All rights reserved.
 * This program is made available under the terms of the MIT License.
 * See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;


class FeatureExtAckTest {
    private static final String INVALID_TDS = SQLServerException.getErrString("R_invalidTDS");
    private SQLServerConnection connection;
    private TDSCommand command;

    @BeforeEach
    void setUp() throws SQLServerException {
        connection = new SQLServerConnection("FeatureExtAckTest");
        connection.columnEncryptionSetting = ColumnEncryptionSetting.DISABLED.toString();
        command = mock(TDSCommand.class);
        when(command.getTDSWriter()).thenReturn(mock(TDSWriter.class));
        when(command.readingResponse()).thenReturn(false);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, Integer.MIN_VALUE})
    void testNegativeLengthsAreRejected(int declaredLength) {
        SQLServerException error = assertThrows(SQLServerException.class, () -> TDSParser
                .parse(reader(feature(declaredLength, new byte[0], false).array()), "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @ParameterizedTest
    @CsvSource({"2,1", "4,0", "4,513", "9,1", "9,3", "10,0", "10,2", "11,0", "11,2", "13,0", "13,2", "14,0", "14,2",
            "15,0", "15,2", "16,0", "16,2"})
    void testInvalidFeatureLengthsAreRejectedBeforeProcessing(int featureId, int length) {
        ByteBuffer wire = feature(length, new byte[length], true);
        wire.put(1, (byte) featureId);
        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader(wire.array()), "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @Test
    void testOversizedSessionStateIsRejected() {
        int length = 65536;
        ByteBuffer wire = feature(6 + length, new byte[6 + length], true);
        wire.put(1, TDS.TDS_FEATURE_EXT_SESSIONRECOVERY).put(6, (byte) 42).put(7, (byte) 0xFF).putInt(8, length);
        connection.getSessionRecovery().setSessionStateTable(new SessionStateTable());

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader(wire.array()), "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @Test
    void testUnrequestedSessionRecoveryIsRejected() {
        ByteBuffer wire = feature(0, new byte[0], true);
        wire.put(1, TDS.TDS_FEATURE_EXT_SESSIONRECOVERY);

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader(wire.array()), "FeatureExtAckTest"));

        assertEquals(INVALID_TDS, error.getMessage());
    }

    @ParameterizedTest
    @CsvSource({"1,0,0", "2,255,0", "5,255,0", "6,255,-1", "6,255,65536", "6,255,1", "2,1,0"})
    void testInvalidSessionStateLengthsAreRejected(int bodyLength, int byteLength, int stateLength) {
        ByteBuffer wire = feature(bodyLength, new byte[bodyLength], true);
        wire.put(1, TDS.TDS_FEATURE_EXT_SESSIONRECOVERY).put(6, (byte) 42);
        if (bodyLength >= 2) {
            wire.put(7, (byte) byteLength);
        }
        if (bodyLength >= 6) {
            wire.putInt(8, stateLength);
        }
        connection.getSessionRecovery().setSessionStateTable(new SessionStateTable());

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader(wire.array()), "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @Test
    void testSessionStateCannotConsumeFollowingFeature() throws SQLServerException {
        ByteBuffer wire = ByteBuffer.allocate(19).order(ByteOrder.LITTLE_ENDIAN);
        wire.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(TDS.TDS_FEATURE_EXT_SESSIONRECOVERY).putInt(6).put((byte) 42)
                .put((byte) 0xFF).putInt(1).put(TDS.TDS_FEATURE_EXT_VECTORSUPPORT).putInt(1).put((byte) 1)
                .put((byte) TDS.FEATURE_EXT_TERMINATOR);
        connection.getSessionRecovery().setSessionStateTable(new SessionStateTable());
        TDSReader reader = reader(wire.array());

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader, "FeatureExtAckTest"));

        assertEquals(INVALID_TDS, error.getMessage());
        assertEquals(TDS.TDS_FEATURE_EXT_VECTORSUPPORT, reader.readUnsignedByte());
    }

    @Test
    void testBodyCannotCrossMessageBoundary() {
        TDSReader reader = reader(feature(1, new byte[0], false).array());
        TDSPacket first = reader.mark().packet.next;
        TDSPacket followingMessage = new TDSPacket(2);
        followingMessage.payload[0] = 1;
        followingMessage.payload[1] = (byte) TDS.FEATURE_EXT_TERMINATOR;
        followingMessage.payloadLength = 2;
        followingMessage.header[TDS.PACKET_HEADER_MESSAGE_STATUS] = TDS.STATUS_BIT_EOM;
        first.next = followingMessage;

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader, "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {4097, 128 * 1024 * 1024, Integer.MAX_VALUE})
    void testOversizedFeatureLengthRejectedBeforeBodyRead(int declaredLength) throws SQLServerException {
        TDSReader reader = mock(TDSReader.class);
        when(reader.readUnsignedByte()).thenReturn(TDS.TDS_FEATURE_EXTENSION_ACK);
        when(reader.readBoundedBytes(1, 1)).thenReturn(new byte[] {TDS.TDS_FEATURE_EXT_UTF8SUPPORT});
        when(reader.readBoundedBytes(4, 4))
                .thenReturn(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(declaredLength).array());
        when(reader.readBoundedBytes(declaredLength, 1)).thenCallRealMethod();
        doThrow(new SQLServerException(INVALID_TDS, null)).when(reader).throwInvalidTDS();

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> connection.processFeatureExtAck(reader));
        assertEquals(INVALID_TDS, error.getMessage());
        verify(reader, never()).mark();
        verify(reader, never()).readBytes(any(byte[].class), anyInt(), anyInt());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 3, 4096, 4097})
    void testTruncatedBodiesAreRejected(int actualLength) {
        ByteBuffer wire = feature(7 + actualLength, new byte[6 + actualLength], false);
        wire.put(1, TDS.TDS_FEATURE_EXT_SESSIONRECOVERY).put(6, (byte) 42).put(7, (byte) 0xFF).putInt(8,
                actualLength + 1);
        connection.getSessionRecovery().setSessionStateTable(new SessionStateTable());
        SQLServerException error = assertThrows(SQLServerException.class,
                () -> TDSParser.parse(reader(wire.array()), "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {128 * 1024 * 1024, Integer.MAX_VALUE})
    void testLargeDeclaredLengthWithoutBodyIsRejected(int declaredLength) {
        SQLServerException error = assertThrows(SQLServerException.class, () -> TDSParser
                .parse(reader(feature(declaredLength, new byte[0], false).array()), "FeatureExtAckTest"));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @ParameterizedTest
    @CsvSource({"4,1", "9,2", "10,1", "11,1", "13,1", "14,1", "15,1", "16,1"})
    void testFixedBodyPreservesFollowingFeature(int featureId, int length) throws SQLServerException {
        byte[] body = new byte[length];
        body[0] = 1;
        ByteBuffer wire = feature(length, body, false);
        wire.put(1, (byte) featureId);
        ByteBuffer response = ByteBuffer.allocate(wire.capacity() + 7).order(ByteOrder.LITTLE_ENDIAN);
        response.put(wire.array()).put(TDS.TDS_FEATURE_EXT_VECTORSUPPORT).putInt(1).put((byte) 1)
                .put((byte) TDS.FEATURE_EXT_TERMINATOR);

        TDSParser.parse(reader(response.array()), "FeatureExtAckTest");

        assertEquals(1, connection.getNegotiatedVectorVersion());
    }

    @ParameterizedTest
    @ValueSource(ints = {254, 255, 4089, 4090, 4091, 12001, 65535})
    void testSessionRecoveryBodyPreservedAcrossPackets(int length) throws SQLServerException {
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
    void testMultipleSessionStatesAndShortLengths() throws SQLServerException {
        byte[] first = new byte[254];
        byte[] second = new byte[255];
        Arrays.fill(first, (byte) 0x31);
        Arrays.fill(second, (byte) 0x72);
        int bodyLength = 2 + first.length + 6 + second.length + 2;
        ByteBuffer wire = ByteBuffer.allocate(6 + bodyLength + 1).order(ByteOrder.LITTLE_ENDIAN);
        wire.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(TDS.TDS_FEATURE_EXT_SESSIONRECOVERY).putInt(bodyLength)
                .put((byte) 1).put((byte) first.length).put(first).put((byte) 2).put((byte) 0xFF).putInt(second.length)
                .put(second).put((byte) 3).put((byte) 0).put((byte) TDS.FEATURE_EXT_TERMINATOR);
        connection.getSessionRecovery().setSessionStateTable(new SessionStateTable());

        TDSParser.parse(reader(wire.array()), "FeatureExtAckTest");

        byte[][] state = connection.getSessionRecovery().getSessionStateTable().getSessionStateInitial();
        assertArrayEquals(first, state[1]);
        assertArrayEquals(second, state[2]);
        assertArrayEquals(new byte[0], state[3]);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBoundedReadPreservesStreamingMode(boolean streaming) throws SQLServerException {
        byte[] bytes = new byte[1600];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 31 + i / 251);
        }
        TDSReader reader = reader(bytes);
        TDSPacket second = reader.mark().packet.next.next;
        if (streaming) {
            reader.stream();
        }

        assertArrayEquals(Arrays.copyOf(bytes, 600), reader.readBoundedBytes(600, 65535));
        reader.skip(500);

        if (streaming) {
            assertNull(second.next);
        } else {
            assertNotNull(second.next);
        }
    }

    @Test
    void testEmptyFixedBodyIsRejected() {
        SQLServerException error = assertThrows(SQLServerException.class,
                () -> connection.processFeatureExtAck(reader(feature(0, new byte[0], true).array())));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @Test
    void testTerminatorWithoutFeatures() throws SQLServerException {
        connection.processFeatureExtAck(
                reader(new byte[] {(byte) TDS.TDS_FEATURE_EXTENSION_ACK, TDS.FEATURE_EXT_TERMINATOR}));
    }

    private ByteBuffer feature(int declaredLength, byte[] body, boolean terminate) {
        ByteBuffer wire = ByteBuffer.allocate(6 + body.length + (terminate ? 1 : 0)).order(ByteOrder.LITTLE_ENDIAN);
        wire.put((byte) TDS.TDS_FEATURE_EXTENSION_ACK).put(TDS.TDS_FEATURE_EXT_UTF8SUPPORT).putInt(declaredLength)
                .put(body);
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
        previous.header[TDS.PACKET_HEADER_MESSAGE_STATUS] = TDS.STATUS_BIT_EOM;
        return reader;
    }
}
