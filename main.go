package main

import (
	"fmt"
	"log"
	"net"
)

const Port = 6969
const SafeMode = true

func safeRemoteAddr(conn net.Conn) string {
	if SafeMode {
		return "[REDACTED]"
	} else {
		return conn.RemoteAddr().String()
	}
}

type MessageType int

const (
	ClientConnected MessageType = iota + 1
	ClientDisconnected
	NewMessage
)

type Message struct {
	Type MessageType
	Conn net.Conn
	Text string
}

func server(messages chan Message) {
	conns := map[string]net.Conn{}
	for {
		msg := <-messages
		switch msg.Type {
		case ClientConnected:
			conns[msg.Conn.RemoteAddr().String()] = msg.Conn
			log.Printf("Client %s connected", safeRemoteAddr(msg.Conn))

		case ClientDisconnected:
			delete(conns, msg.Conn.RemoteAddr().String())
			log.Printf("Client  %s disconnected", safeRemoteAddr(msg.Conn))
		case NewMessage:
			log.Printf("Client  %s sent message %s", safeRemoteAddr(msg.Conn), msg.Text)
			for _, conn := range conns {

				if conn.RemoteAddr().String() != msg.Conn.RemoteAddr().String() {
					_, err := conn.Write([]byte(msg.Text))
					if err != nil {
						//remove conn
						log.Printf("could not send data to %s: %v", safeRemoteAddr(conn), err)
					}
				}
			}
		}
	}
}

// type Client struct {
// 	conn     net.Conn
// 	outgoing chan string
// }

func client(conn net.Conn, messages chan Message) {
	buffer := make([]byte, 512)
	for {
		n, err := conn.Read(buffer)
		if err != nil {
			log.Printf("Couyldnt read from %s: %s", safeRemoteAddr(conn), err)
			messages <- Message{
				Type: ClientDisconnected,
				Conn: conn,
			}
			return
		}
		text := string(buffer[0:n])
		messages <- Message{
			Type: NewMessage,
			Text: text,
			Conn: conn,
		}
	}
}

func main() {

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", Port))
	if err != nil {
		log.Fatalf("ERROR: couldn't listen to port %d: %v\n", Port, err)
	}
	log.Printf("Listening to TCP connections on port %d...\n", Port)

	messages := make(chan Message)
	go server(messages)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("ERROR: couldn't accept a connection: %s \n", err)
		}
		messages <- Message{
			Type: ClientConnected,
			Conn: conn,
		}

		go client(conn, messages)

	}

}
