/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;


/**
 * Exercises the actual FedAuth command and packet diagnostics using synthetic tokens and in-memory transport.
 */
@ResourceLock("com.microsoft.sqlserver.jdbc.internals.TDS.DATA")
class FedAuthTokenLoggingTest {
    private static final String LOGGER_NAME = "com.microsoft.sqlserver.jdbc.internals.TDS.DATA";
    private static final String TOKEN = "synthetic-fedauth-token";

    /**
     * Masking must bracket the token write, and normal diagnostics must resume even when that write fails.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRestoresDataLoggingAfterTokenWrite(boolean failWrite) throws Exception {
        try (SQLServerConnection connection = new SQLServerConnection("FedAuthTokenLoggingTest")) {
            TDSWriter writer = mock(TDSWriter.class);
            TDSReader reader = mock(TDSReader.class);
            SQLServerConnection.FedAuthTokenCommand command = connection.new FedAuthTokenCommand(
                    new SqlAuthenticationToken(TOKEN, Long.MAX_VALUE), new TDSTokenHandler("FedAuthTokenLoggingTest"));
            byte[] tokenBytes = TOKEN.getBytes(StandardCharsets.UTF_16LE);
            when(reader.peekTokenType()).thenReturn(-1);
            when(reader.getCommand()).thenReturn(command);

            if (failWrite) {
                SQLServerException failure = new SQLServerException("Simulated token write failure", null);
                doThrow(failure).when(writer).writeBytes(tokenBytes, 0, tokenBytes.length);
                // This offline connection is closed, so command cleanup must not attempt response I/O.
                when(reader.getConnection()).thenReturn(connection);
                assertSame(failure, assertThrows(SQLServerException.class, () -> command.execute(writer, reader)));
                verify(writer, never()).endMessage();
            } else {
                assertTrue(command.execute(writer, reader));
            }

            InOrder writes = inOrder(writer);
            writes.verify(writer).startMessage(command, TDS.PKT_FEDAUTH_TOKEN_MESSAGE);
            writes.verify(writer).writeInt(tokenBytes.length + 4);
            writes.verify(writer).writeInt(tokenBytes.length);
            writes.verify(writer).setDataLoggable(false);
            writes.verify(writer).writeBytes(tokenBytes, 0, tokenBytes.length);
            writes.verify(writer).setDataLoggable(true);
            if (!failWrite) {
                writes.verify(writer).endMessage();
            }
        }
    }

    /**
     * Integrates the command, writer, reader, and real log sink without an Azure account or network connection.
     */
    @ParameterizedTest
    @MethodSource("tokenSizes")
    void testMasksPacketDiagnosticsWithoutChangingWireBytes(int tokenLength, boolean loggingEnabled) throws Exception {
        char[] characters = new char[tokenLength];
        Arrays.fill(characters, 'Q');
        byte[] tokenBytes = new String(characters).getBytes(StandardCharsets.UTF_16LE);

        // The channel snapshots the logger setting during construction, so configure it first.
        try (PacketCapture capture = new PacketCapture(loggingEnabled);
                SQLServerConnection connection = new SQLServerConnection("FedAuthTokenLoggingTest");
                Socket socket = new Socket(); ByteArrayOutputStream wire = new ByteArrayOutputStream()) {
            // Normal connection setup initializes this setting before constructing a response reader.
            connection.columnEncryptionSetting = ColumnEncryptionSetting.DISABLED.toString();
            TDSChannel channel = new TDSChannel(connection);
            setChannelField(channel, "tcpSocket", socket);
            setChannelField(channel, "outputStream", wire);
            // A DONE reply with no rows lets the real reader and parser finish the offline exchange.
            byte[] reply = new byte[TDS.PACKET_HEADER_SIZE + 13];
            reply[0] = TDS.PKT_REPLY;
            reply[1] = TDS.STATUS_BIT_EOM;
            reply[3] = (byte) reply.length;
            reply[6] = 1;
            reply[TDS.PACKET_HEADER_SIZE] = (byte) TDS.TDS_DONE;
            setChannelField(channel, "inputStream", new ByteArrayInputStream(reply));
            SQLServerConnection.FedAuthTokenCommand command = connection.new FedAuthTokenCommand(
                    new SqlAuthenticationToken(new String(characters), Long.MAX_VALUE),
                    new TDSTokenHandler("FedAuthTokenLoggingTest"));

            assertTrue(command.execute(channel.getWriter(), channel.getReader(command)));
            assertArrayEquals(expectedPackets(tokenBytes, connection.getTDSPacketSize(), false), wire.toByteArray(),
                    "Token bytes, lengths, and packet headers must remain unchanged");
            if (loggingEnabled) {
                assertArrayEquals(expectedPackets(tokenBytes, connection.getTDSPacketSize(), true),
                        capture.packetBytes(), "Every token byte must be masked, including across packet boundaries");
            } else {
                assertEquals(0, capture.packetBytes().length, "Disabled packet diagnostics must stay disabled");
            }
        }
    }

    private static Stream<Arguments> tokenSizes() {
        // Two length fields and the first packet header leave this many UTF-16 code units in one packet.
        int singlePacketTokenLength = (TDS.INITIAL_PACKET_SIZE - TDS.PACKET_HEADER_SIZE - 8) / 2;
        return Stream.of(Arguments.of(8, true), Arguments.of(singlePacketTokenLength, true),
                Arguments.of(singlePacketTokenLength + 1, true), Arguments.of(3 * singlePacketTokenLength, true),
                Arguments.of(3 * singlePacketTokenLength, false));
    }

    /**
     * Independently constructs complete expected packets; only the token region differs in diagnostic output.
     */
    private static byte[] expectedPackets(byte[] token, int packetSize, boolean maskToken) {
        byte[] payload = ByteBuffer.allocate(8 + token.length).order(ByteOrder.LITTLE_ENDIAN).putInt(token.length + 4)
                .putInt(token.length).put(token).array();
        if (maskToken) {
            Arrays.fill(payload, 8, payload.length, (byte) 0xFE);
        }
        ByteArrayOutputStream packets = new ByteArrayOutputStream();
        int sequence = 1;
        for (int offset = 0; offset < payload.length;) {
            int length = Math.min(packetSize - TDS.PACKET_HEADER_SIZE, payload.length - offset);
            int packetLength = length + TDS.PACKET_HEADER_SIZE;
            byte status = offset + length == payload.length ? TDS.STATUS_BIT_EOM : 0;
            byte[] header = {TDS.PKT_FEDAUTH_TOKEN_MESSAGE, status, (byte) (packetLength >> 8), (byte) packetLength, 0,
                    0, (byte) sequence++, 0};
            packets.write(header, 0, header.length);
            packets.write(payload, offset, length);
            offset += length;
        }
        return packets.toByteArray();
    }

    /**
     * Installs in-memory transport while leaving production packet construction and logging intact.
     */
    private static void setChannelField(TDSChannel channel, String name, Object value) throws Exception {
        Field field = TDSChannel.class.getDeclaredField(name);
        field.setAccessible(true);
        if (value instanceof InputStream) {
            // The channel wraps its input in a private proxy, including for this in-memory reply.
            Constructor<?> constructor = field.getType().getDeclaredConstructor(TDSChannel.class, InputStream.class);
            constructor.setAccessible(true);
            value = constructor.newInstance(channel, value);
        }
        field.set(channel, value);
    }

    /**
     * Captures outgoing packet records and restores the shared logger configuration when the test ends.
     */
    private static final class PacketCapture extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(LOGGER_NAME);
        private final Level previousLevel = logger.getLevel();
        private final boolean previousUseParentHandlers = logger.getUseParentHandlers();
        private final List<String> messages = new ArrayList<>();

        PacketCapture(boolean enabled) {
            setLevel(Level.FINEST);
            logger.setUseParentHandlers(false);
            logger.setLevel(enabled ? Level.FINEST : Level.OFF);
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (isLoggable(record) && record.getMessage().contains(" sending packet (")) {
                messages.add(record.getMessage());
            }
        }

        /**
         * Reads only the fixed-width hex columns, excluding printable text and the diagnostic headline.
         */
        byte[] packetBytes() {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            for (String message : messages) {
                String[] lines = message.split("\\r?\\n");
                for (int line = 1; line < lines.length; line++) {
                    for (int column = 0; column < 48 && lines[line].charAt(column) != ' '; column += 3) {
                        bytes.write(Integer.parseInt(lines[line].substring(column, column + 2), 16));
                    }
                }
            }
            return bytes.toByteArray();
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
            logger.setLevel(previousLevel);
            logger.setUseParentHandlers(previousUseParentHandlers);
        }
    }
}
