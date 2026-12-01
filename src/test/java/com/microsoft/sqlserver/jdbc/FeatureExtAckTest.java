/*
 * Microsoft JDBC Driver for SQL Server
 * Copyright(c) Microsoft Corporation All rights reserved.
 * This program is made available under the terms of the MIT License.
 * See the LICENSE file in the project root for more information.
 */

package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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
    @ValueSource(ints = {4097, 128 * 1024 * 1024, Integer.MAX_VALUE})
    void testDeclaredLengthDoesNotDetermineInitialAllocation(int declaredLength) throws SQLServerException {
        TDSReader reader = mock(TDSReader.class);
        when(reader.readUnsignedByte()).thenReturn(TDS.TDS_FEATURE_EXTENSION_ACK,
                (int) TDS.TDS_FEATURE_EXT_UTF8SUPPORT);
        when(reader.readInt()).thenReturn(declaredLength);
        doAnswer(invocation -> {
            byte[] buffer = invocation.getArgument(0);
            assertTrue(buffer.length <= 4096);
            assertTrue(invocation.<Integer>getArgument(2) <= buffer.length);
            throw new SQLServerException(INVALID_TDS, null);
        }).when(reader).readBytes(any(byte[].class), anyInt(), anyInt());

        SQLServerException error = assertThrows(SQLServerException.class,
                () -> connection.processFeatureExtAck(reader));
        assertEquals(INVALID_TDS, error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 3, 4096, 4097})
    void testTruncatedBodiesAreRejected(int actualLength) {
        SQLServerException error = assertThrows(SQLServerException.class, () -> TDSParser
                .parse(reader(feature(actualLength + 1, new byte[actualLength], false).array()), "FeatureExtAckTest"));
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
    @ValueSource(ints = {1, 4096, 4097, 12001})
    void testValidBodiesAcrossPacketsPreserveFollowingFeature(int length) throws SQLServerException {
        ByteBuffer wire = feature(length, new byte[length], false);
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
    void testEmptyBodyStillReachesFeatureValidation() {
        SQLServerException error = assertThrows(SQLServerException.class,
                () -> connection.processFeatureExtAck(reader(feature(0, new byte[0], true).array())));
        assertEquals(SQLServerException.getErrString("R_unknownUTF8SupportValue"), error.getMessage());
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
        return reader;
    }
}
