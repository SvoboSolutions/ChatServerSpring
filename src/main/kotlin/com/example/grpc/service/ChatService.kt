package com.example.grpc.service

import com.example.grpc.chat.*
import io.grpc.stub.StreamObserver
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import net.devh.boot.grpc.server.service.GrpcService
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.time.Instant
import java.util.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList

@GrpcService
class ChatServiceImpl : ChatServiceGrpcKt.ChatServiceCoroutineImplBase() {
    
    private val logger = LoggerFactory.getLogger(ChatServiceImpl::class.java)
    
    private val messageHistory = CopyOnWriteArrayList<ChatMessage>()
    private val activeClients = ConcurrentHashMap<String, Channel<ChatMessage>>()
    
    override suspend fun sendMessage(request: ChatMessage): MessageResponse {
        return try {
            val message = ChatMessage.newBuilder()
                .setUsername(request.username)
                .setMessage(request.message)
                .setTimestamp(Instant.now().toEpochMilli())
                .setMessageId(UUID.randomUUID().toString())
                .build()
            
            messageHistory.add(message)
            logger.info("💬 [{}]: {}", message.username, message.message)
            
            // Broadcast zu allen Clients
            broadcastMessage(message)
            
            MessageResponse.newBuilder()
                .setSuccess(true)
                .build()
                
        } catch (e: Exception) {
            logger.error("❌ Fehler beim Senden der Nachricht", e)
            MessageResponse.newBuilder()
                .setSuccess(false)
                .setError(e.message ?: "Unknown error")
                .build()
        }
    }
    
    override fun joinChat(request: UserInfo): Flow<ChatMessage> = flow {
        val username = request.username
        val clientId = "${username}_${System.currentTimeMillis()}"
        val clientChannel = Channel<ChatMessage>(Channel.UNLIMITED)
        
        logger.info("👋 {} ist dem Chat beigetreten", username)
        
        try {
            activeClients[clientId] = clientChannel
            
            // Historie senden
            messageHistory.forEach { message ->
                emit(message)
            }
            
            // Neue Nachrichten streamen
            for (message in clientChannel) {
                emit(message)
            }
            
        } catch (e: Exception) {
            logger.info("👋 {} hat den Chat verlassen ({})", username, e.message)
        } finally {
            activeClients.remove(clientId)
            clientChannel.close()
        }
    }
    
    private suspend fun broadcastMessage(message: ChatMessage) {
        val deadClients = mutableListOf<String>()
        
        activeClients.forEach { (clientId, channel) ->
            try {
                if (!channel.trySend(message).isSuccess) {
                    deadClients.add(clientId)
                }
            } catch (e: Exception) {
                logger.warn("Client {} ist nicht mehr erreichbar", clientId)
                deadClients.add(clientId)
            }
        }
        
        // Tote Clients entfernen
        deadClients.forEach { clientId ->
            activeClients.remove(clientId)?.close()
        }
    }
}