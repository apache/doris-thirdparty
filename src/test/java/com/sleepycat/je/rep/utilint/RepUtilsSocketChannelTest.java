/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.sleepycat.je.rep.utilint;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.channels.UnresolvedAddressException;

import org.junit.Test;

import com.sleepycat.je.rep.net.DataChannelFactory.ConnectOptions;

public class RepUtilsSocketChannelTest {
    @Test
    public void blockingFailureReleasesLocalAddress() throws Exception {
        assertFailureReleasesLocalAddress(true);
    }

    @Test
    public void nonBlockingFailureReleasesLocalAddress() throws Exception {
        assertFailureReleasesLocalAddress(false);
    }

    private void assertFailureReleasesLocalAddress(boolean blocking)
        throws Exception {

        final InetSocketAddress localAddress;
        try (ServerSocket reservation = new ServerSocket()) {
            reservation.bind(new InetSocketAddress("127.0.0.1", 0));
            localAddress =
                (InetSocketAddress) reservation.getLocalSocketAddress();
        }
        final InetSocketAddress unresolved =
            InetSocketAddress.createUnresolved("missing-helper.invalid", 5001);
        try (SocketChannel unexpected = RepUtils.openSocketChannel(
                 unresolved, localAddress,
                 new ConnectOptions().setBlocking(blocking))) {
            fail("An unresolved helper must fail to connect");
        } catch (IOException | UnresolvedAddressException expected) {
            assertTrue(expected.toString(), blocking ?
                       expected instanceof UnknownHostException :
                       expected instanceof UnresolvedAddressException);
        }
        /* No connection was made, so there is no TIME_WAIT to retain a bind. */
        try (ServerSocket probe = new ServerSocket()) {
            probe.setReuseAddress(false);
            try {
                probe.bind(localAddress);
            } catch (BindException leakedSocket) {
                fail("Failed connect leaked its local socket bind: " +
                     leakedSocket);
            }
        }
    }

    @Test
    public void successfulBlockingConnectTransfersOpenChannel()
        throws Exception {

        assertSuccessfulConnectTransfersOpenChannel(true);
    }

    @Test
    public void successfulNonBlockingConnectTransfersOpenChannel()
        throws Exception {

        assertSuccessfulConnectTransfersOpenChannel(false);
    }

    private void assertSuccessfulConnectTransfersOpenChannel(boolean blocking)
        throws Exception {

        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(5000);
            try (SocketChannel channel = RepUtils.openSocketChannel(
                     (InetSocketAddress) server.getLocalSocketAddress(), null,
                     new ConnectOptions().setOpenTimeout(5000)
                                         .setBlocking(blocking))) {
                assertTrue(channel.isOpen());
                assertEquals(blocking, channel.isBlocking());
                assertTrue(channel.isConnected() ||
                           channel.isConnectionPending());
                channel.configureBlocking(true);
                assertTrue(channel.finishConnect());
                try (Socket accepted = server.accept()) {
                    accepted.setSoTimeout(5000);
                    assertEquals(1, channel.write(
                        ByteBuffer.wrap(new byte[] {42})));
                    assertEquals(42, accepted.getInputStream().read());
                }
            }
        }
    }
}
