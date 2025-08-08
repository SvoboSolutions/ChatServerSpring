package com.example.grpc

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class GrpcChatServerApplication

fun main(args: Array<String>) {
    runApplication<GrpcChatServerApplication>(*args)
    println("💬 Spring Boot gRPC Chat Server gestartet!")
    println("🚀 Server läuft auf Port 9090")
}