package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

type Client struct {
	conn     net.Conn
	name     string
	sendChan chan string
}

type ChatServer struct {
	listener       net.Listener
	clients        map[*Client]bool
	clientsMu      sync.RWMutex
	broadcastChan  chan string
	registerChan   chan *Client
	unregisterChan chan *Client
	displayChan    chan string
}

func NewChatServer() *ChatServer {
	return &ChatServer{
		clients:        make(map[*Client]bool),
		broadcastChan:  make(chan string),
		registerChan:   make(chan *Client),
		unregisterChan: make(chan *Client),
		displayChan:    make(chan string, 10),
	}
}

func (s *ChatServer) Start(port string) error {
	var err error
	s.listener, err = net.Listen("tcp", ":"+port)
	if err != nil {
		return err
	}

	fmt.Printf("Сервер запущен на порту %s\n", port)

	go s.handleMessages()
	go s.displayMessages()
	go s.acceptConnections()

	return nil
}

func (s *ChatServer) acceptConnections() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			continue
		}
		go s.handleClient(conn)
	}
}

func (s *ChatServer) handleClient(conn net.Conn) {
	conn.Write([]byte("Введите ваше имя: "))

	reader := bufio.NewReader(conn)
	name, err := reader.ReadString('\n')
	if err != nil {
		conn.Close()
		return
	}
	name = strings.TrimSpace(name)

	client := &Client{
		conn:     conn,
		name:     name,
		sendChan: make(chan string, 10),
	}

	s.registerChan <- client

	welcomeMsg := fmt.Sprintf("=== %s присоединился к чату ===", name)
	s.broadcastChan <- welcomeMsg
	s.displayChan <- welcomeMsg

	go s.writeToClient(client)

	for {
		message, err := reader.ReadString('\n')
		if err != nil {
			break
		}
		message = strings.TrimSpace(message)

		if message == "" {
			continue
		}

		formattedMsg := fmt.Sprintf("[%s] %s: %s",
			time.Now().Format("15:04:05"), client.name, message)

		s.broadcastChan <- formattedMsg
		s.displayChan <- formattedMsg
	}

	s.unregisterChan <- client

	leaveMsg := fmt.Sprintf("=== %s покинул чат ===", client.name)
	s.broadcastChan <- leaveMsg
	s.displayChan <- leaveMsg

	client.conn.Close()
}

func (s *ChatServer) writeToClient(client *Client) {
	for message := range client.sendChan {
		_, err := client.conn.Write([]byte(message + "\n"))
		if err != nil {
			break
		}
	}
}

func (s *ChatServer) handleMessages() {
	for {
		select {
		case client := <-s.registerChan:
			s.clientsMu.Lock()
			s.clients[client] = true
			s.clientsMu.Unlock()
			fmt.Printf("Клиент '%s' подключился\n", client.name)

		case client := <-s.unregisterChan:
			s.clientsMu.Lock()
			if _, ok := s.clients[client]; ok {
				delete(s.clients, client)
				close(client.sendChan)
			}
			s.clientsMu.Unlock()
			fmt.Printf("Клиент '%s' отключился\n", client.name)

		case message := <-s.broadcastChan:
			s.clientsMu.RLock()
			for client := range s.clients {
				select {
				case client.sendChan <- message:
				default:
				}
			}
			s.clientsMu.RUnlock()
		}
	}
}

func (s *ChatServer) displayMessages() {
	for message := range s.displayChan {
		fmt.Println(message)
	}
}

func (s *ChatServer) Stop() error {
	close(s.displayChan)
	close(s.broadcastChan)
	close(s.registerChan)
	close(s.unregisterChan)
	return s.listener.Close()
}

func main() {
	server := NewChatServer()

	if err := server.Start("8080"); err != nil {
		fmt.Printf("Ошибка запуска сервера: %v\n", err)
		return
	}

	select {}
}
