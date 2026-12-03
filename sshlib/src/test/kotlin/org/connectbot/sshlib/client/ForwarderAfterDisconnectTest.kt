/*
 * ConnectBot SSH Library
 * Copyright 2026 Kenny Root
 *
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

package org.connectbot.sshlib.client

import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.connectbot.sshlib.HostKeyVerifier
import org.connectbot.sshlib.PortForwarder
import org.connectbot.sshlib.transport.Transport
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.net.InetSocketAddress
import java.net.Socket
import java.util.Collections
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * A local client connecting to a forwarder after the SSH connection dropped.
 *
 * Observed in the MultiConnect app (03/12/2026): a WebView kept loading from a local forward after
 * the connection fell, `openDirectTcpipChannel` hit `SshChannelRegistry.register` on a
 * disconnected registry, and the `IllegalStateException("Channel registry is disconnected")`
 * escaped the accept loop's child coroutine and killed the process.
 */
class ForwarderAfterDisconnectTest {

    private val uncaught = Collections.synchronizedList(mutableListOf<Throwable>())
    private val scope = CoroutineScope(
        SupervisorJob() + Dispatchers.IO + CoroutineExceptionHandler { _, e -> uncaught += e },
    )

    @AfterEach
    fun tearDown() {
        scope.cancel()
    }

    @Test
    fun `opening a direct-tcpip channel on a disconnected registry returns null instead of throwing`() = runBlocking {
        val connection = droppedConnection()

        val channel = connection.openDirectTcpipChannel("localhost", 80, "127.0.0.1", 50000)

        assertNull(channel)
        assertTrue(connection.isClosed)
    }

    @Test
    fun `local forwarder closes the client and stops itself when the connection is gone`() = runBlocking {
        val connection = droppedConnection()
        val forwarder = LocalPortForwarder.create(
            scope,
            connection,
            InetSocketAddress("127.0.0.1", 0),
            "localhost",
            80,
        )

        assertEquals(-1, connectAndRead(forwarder))
        awaitStopped(forwarder)
        assertTrue(uncaught.isEmpty(), "uncaught: $uncaught")
    }

    @Test
    fun `dynamic forwarder closes the client and stops itself when the connection is gone`() = runBlocking {
        val connection = droppedConnection()
        val forwarder = DynamicPortForwarder.create(scope, connection, InetSocketAddress("127.0.0.1", 0))

        val result = Socket("127.0.0.1", forwarder.boundPort).use { socket ->
            socket.soTimeout = 5_000
            val out = socket.getOutputStream()
            val input = socket.getInputStream()
            out.write(byteArrayOf(5, 1, 0)) // greeting: no auth
            out.flush()
            assertEquals(5, input.read())
            assertEquals(0, input.read())
            // CONNECT 127.0.0.1:80
            out.write(byteArrayOf(5, 1, 0, 1, 127, 0, 0, 1, 0, 80))
            out.flush()
            // Whatever the SOCKS reply says, the stream must end: no tunnel behind it.
            input.readBytes()
        }

        assertTrue(result.size <= 10, "unexpected data after the SOCKS reply: ${result.size} bytes")
        awaitStopped(forwarder)
        assertTrue(uncaught.isEmpty(), "uncaught: $uncaught")
    }

    private suspend fun droppedConnection(): SshConnection {
        val connection = SshConnection(
            transport = NullTransport(),
            hostKeyVerifier = object : HostKeyVerifier {
                override suspend fun verify(key: org.connectbot.sshlib.PublicKey): Boolean = true
            },
        )
        // What the packet loop does when the transport dies.
        connection.channelRegistry.disconnectAll(Exception("Packet loop terminated"))
        return connection
    }

    private fun connectAndRead(forwarder: PortForwarder): Int = Socket("127.0.0.1", forwarder.boundPort).use { socket ->
        socket.soTimeout = 5_000
        socket.getInputStream().read()
    }

    private suspend fun awaitStopped(forwarder: PortForwarder) {
        withTimeout(5_000) {
            while (forwarder.isActive) delay(20)
        }
        assertFalse(forwarder.isActive)
    }

    private class NullTransport : Transport {
        override val isConnected: Boolean = false
        override suspend fun read(count: Int): ByteArray = throw UnsupportedOperationException()
        override suspend fun write(data: ByteArray) = Unit
        override suspend fun close() = Unit
    }
}
