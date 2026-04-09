package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strings"
)

type ChatClient struct {
	conn        net.Conn
	name        string
	receiveChan chan string
}

func NewChatClient(serverAddr string) (*ChatClient, error) {
	conn, err := net.Dial("tcp", serverAddr)
	if err != nil {
		return nil, err
	}

	return &ChatClient{
		conn:        conn,
		receiveChan: make(chan string, 5),
	}, nil
}

func (c *ChatClient) Start() error {
	fmt.Print("Введите ваше имя: ")
	reader := bufio.NewReader(os.Stdin)
	name, err := reader.ReadString('\n')
	if err != nil {
		return err
	}
	c.name = strings.TrimSpace(name)

	_, err = c.conn.Write([]byte(c.name + "\n"))
	if err != nil {
		return err
	}

	fmt.Printf("Добро пожаловать в чат, %s!\n", c.name)
	fmt.Println("Для выхода введите '/exit'")
	fmt.Println(strings.Repeat("-", 50))

	go c.receiveMessages()
	go c.displayMessages()

	c.sendMessages()

	return nil
}

func (c *ChatClient) receiveMessages() {
	reader := bufio.NewReader(c.conn)
	for {
		message, err := reader.ReadString('\n')
		if err != nil {
			fmt.Println("\nСоединение с сервером разорвано")
			os.Exit(0)
		}
		message = strings.TrimSpace(message)
		c.receiveChan <- message
	}
}

func (c *ChatClient) displayMessages() {
	for message := range c.receiveChan {
		fmt.Println(message)
	}
}

func (c *ChatClient) sendMessages() {
	scanner := bufio.NewScanner(os.Stdin)

	for scanner.Scan() {
		message := strings.TrimSpace(scanner.Text())

		if message == "/exit" {
			fmt.Println("Выход из чата...")
			c.conn.Close()
			os.Exit(0)
		}

		if message == "" {
			continue
		}

		_, err := c.conn.Write([]byte(message + "\n"))
		if err != nil {
			fmt.Println("Ошибка отправки сообщения")
			return
		}
	}
}

func (c *ChatClient) Close() error {
	close(c.receiveChan)
	return c.conn.Close()
}

func main() {
	serverAddr := "localhost:8080"
	if len(os.Args) > 1 {
		serverAddr = os.Args[1]
	}

	client, err := NewChatClient(serverAddr)
	if err != nil {
		fmt.Printf("Ошибка подключения к серверу: %v\n", err)
		return
	}
	defer client.Close()

	if err := client.Start(); err != nil {
		fmt.Printf("Ошибка: %v\n", err)
	}
}
