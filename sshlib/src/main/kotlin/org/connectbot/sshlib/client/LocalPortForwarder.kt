/*
 * ConnectBot SSH Library
 * Copyright 2025 Kenny Root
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

import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.ServerSocket
import io.ktor.network.sockets.Socket
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.network.sockets.toJavaAddress
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.connectbot.sshlib.PortForwarder
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress

internal class LocalPortForwarder(
    private val scope: CoroutineScope,
    private val connection: SshConnection,
    private val remoteHost: String,
    private val remotePort: Int,
    private val serverSocket: ServerSocket,
    override val boundHost: String,
    override val boundPort: Int,
) : PortForwarder {
    companion object {
        private val logger = LoggerFactory.getLogger(LocalPortForwarder::class.java)

        suspend fun create(
            scope: CoroutineScope,
            connection: SshConnection,
            bindAddress: InetSocketAddress,
            remoteHost: String,
            remotePort: Int,
        ): LocalPortForwarder {
            val selectorManager = SelectorManager(Dispatchers.IO)
            val serverSocket = aSocket(selectorManager).tcp().bind(bindAddress.hostString, bindAddress.port)
            val actualAddress = serverSocket.localAddress.toJavaAddress() as InetSocketAddress

            val forwarder = LocalPortForwarder(
                scope,
                connection,
                remoteHost,
                remotePort,
                serverSocket,
                actualAddress.hostString,
                actualAddress.port,
            )
            forwarder.startAcceptLoop()
            return forwarder
        }
    }

    private var acceptJob: Job? = null
    private val dataForwarders = mutableListOf<DataForwarder>()
    @Volatile
    private var _isActive = true

    override val isActive: Boolean get() = _isActive

    private fun startAcceptLoop() {
        acceptJob = scope.launch {
            try {
                while (isActive) {
                    val socket = serverSocket.accept()
                    launch { handleConnection(socket) }
                }
            } catch (_: kotlinx.coroutines.CancellationException) {
                // Normal shutdown
            } catch (e: Exception) {
                logger.debug("Accept loop ended: ${e.message}")
            }
        }
    }

    private suspend fun handleConnection(socket: Socket) {
        // Nothing thrown here may escape: this runs in a child of the accept loop, inside the
        // client's forwarding scope, and an uncaught exception there reaches the thread's default
        // handler — on Android that kills the whole app because one local client connected after
        // the SSH connection dropped ("Channel registry is disconnected").
        try {
            forward(socket)
        } catch (e: kotlinx.coroutines.CancellationException) {
            closeQuietly(socket)
            throw e
        } catch (e: Exception) {
            logger.warn("Local forwarding to $remoteHost:$remotePort failed: ${e.message}")
            closeQuietly(socket)
        }
        stopIfConnectionClosed()
    }

    private suspend fun forward(socket: Socket) {
        val remoteAddr = socket.remoteAddress.toJavaAddress() as? InetSocketAddress
        val originAddr = remoteAddr?.hostString ?: "127.0.0.1"
        val originPort = remoteAddr?.port ?: 0

        logger.debug("Accepted connection from $originAddr:$originPort, forwarding to $remoteHost:$remotePort")

        val sshChannel = connection.openDirectTcpipChannel(
            remoteHost,
            remotePort,
            originAddr,
            originPort,
        )

        if (sshChannel == null) {
            logger.warn("Failed to open direct-tcpip channel for $remoteHost:$remotePort")
            closeQuietly(socket)
            return
        }

        val readChannel = socket.openReadChannel()
        val writeChannel = socket.openWriteChannel(autoFlush = false)

        val forwarder = DataForwarder(scope, sshChannel, readChannel, writeChannel)
        synchronized(dataForwarders) { dataForwarders.add(forwarder) }
        forwarder.start()
    }

    /**
     * A forwarder whose SSH connection is gone can only fail every client it accepts, and keeps
     * the local port bound for nobody. Stop it, so [isActive] tells the owner to recreate it on
     * the next connection. Launched outside the accept loop: [stop] joins that loop, and this is
     * called from one of its children.
     */
    private fun stopIfConnectionClosed() {
        if (!_isActive || !connection.isClosed) return
        logger.info("SSH connection closed; stopping local forwarding on $boundHost:$boundPort")
        scope.launch {
            try {
                stop()
            } catch (e: Exception) {
                logger.debug("Failed to stop local forwarding: ${e.message}")
            }
        }
    }

    private fun closeQuietly(socket: Socket) {
        try {
            socket.close()
        } catch (_: Exception) {}
    }

    override suspend fun stop() {
        if (!_isActive) return
        _isActive = false

        acceptJob?.cancelAndJoin()
        synchronized(dataForwarders) {
            dataForwarders.toList()
        }.forEach { it.stop() }

        try {
            serverSocket.close()
        } catch (_: Exception) {}
    }
}
