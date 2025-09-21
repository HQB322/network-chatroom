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
	nickname string
	channel  chan string
}

type ChatRoom struct {
	clients   map[*Client]bool
	broadcast chan string
	join      chan *Client
	leave     chan *Client
	mutex     sync.Mutex
}

func (cr *ChatRoom) broadcastMessages() {
	for {
		select {
		//有人加入聊天室
		case client := <-cr.join:
			cr.mutex.Lock()
			cr.clients[client] = true
			cr.mutex.Unlock()

		//有人离开聊天室
		case client := <-cr.leave:
			cr.mutex.Lock()
			if _, exists := cr.clients[client]; exists {
				delete(cr.clients, client)
				close(client.channel)
				cr.broadcast <- fmt.Sprintf("%s 离开了聊天室", client.nickname)
				fmt.Printf("%s 离开聊天室\n", client.nickname)
			}
			cr.mutex.Unlock()
		//有广播消息
		case msg := <-cr.broadcast:
			cr.mutex.Lock()
			fmt.Println(msg)
			for client := range cr.clients {
				select {
				case client.channel <- msg:
				case <-time.After(1 * time.Second): // 添加超时
					// 处理断开连接
					go func(c *Client) {
						cr.leave <- c
						c.conn.Close()
					}(client)
				}
			}
			cr.mutex.Unlock()
		}
	}
}

func (cr *ChatRoom) handleClient(conn net.Conn) {
	//延迟捕获错误，防止整个程序崩溃
	defer func() {
		if r := recover(); r != nil {
			fmt.Println("处理客户端时发生异常:", r)
		}
		conn.Close()
	}()

	// 设置读取超时，5分钟后超时，所有读取操作立即返回超时错误
	conn.SetReadDeadline(time.Now().Add(5 * time.Minute))

	conn.Write([]byte("输入你的昵称：\n"))
	// 创建一个从连接 conn 读取数据的 Scanner
	scanner := bufio.NewScanner(conn)
	// 尝试读取一行数据，如果读取失败（如连接关闭）则直接返回
	if !scanner.Scan() {
		return
	}
	// 获取刚刚读取到的文本内容作为昵称
	nickname := scanner.Text()

	client := &Client{
		conn:     conn,
		nickname: nickname,
		channel:  make(chan string, 10), // 添加缓冲区
	}

	cr.join <- client
	defer func() {
		cr.leave <- client
	}()

	cr.broadcast <- fmt.Sprintf("%s 加入聊天室！", nickname)

	// 重置超时
	conn.SetReadDeadline(time.Time{})

	// 读取消息
	go func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Println("读取消息时异常:", r)
			}
		}()

		for scanner.Scan() {
			msg := scanner.Text()
			if msg == "" {
				continue
			}

			// 添加私聊功能
			if strings.HasPrefix(msg, "/whisper ") || strings.HasPrefix(msg, "/w ") {
				parts := strings.SplitN(msg, " ", 3)
				if len(parts) < 3 {
					client.channel <- "私聊格式错误，请使用: /whisper [昵称] [消息] 或 /w [昵称] [消息]"
					continue
				}

				//从后面两个项中提取目标昵称和消息内容
				targetNickname := parts[1]
				privateMsg := parts[2]

				// 查找目标用户
				var targetClient *Client
				cr.mutex.Lock()
				for c := range cr.clients {
					if c.nickname == targetNickname {
						targetClient = c
						break
					}
				}
				cr.mutex.Unlock()

				if targetClient == nil {
					client.channel <- fmt.Sprintf("用户 '%s' 不在聊天室中", targetNickname)
				} else if targetClient == client {
					client.channel <- "你不能给自己发私聊消息"
				} else {
					// 发送私聊消息
					targetClient.channel <- fmt.Sprintf("[私聊来自 %s]: %s", nickname, privateMsg)
					client.channel <- fmt.Sprintf("[私聊发送给 %s]: %s", targetNickname, privateMsg)
				}
			} else {
				// 普通消息广播
				cr.broadcast <- fmt.Sprintf("%s: %s", nickname, msg)
			}
		}
	}()

	// 发送消息到客户端
	for msg := range client.channel {
		conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		_, err := conn.Write([]byte(msg + "\n"))
		if err != nil {
			break
		}
	}
}

func main() {
	listener, err := net.Listen("tcp", ":8080") // 使用8080端口
	if err != nil {
		fmt.Println("Listen err:", err)
		return
	}
	defer listener.Close()

	fmt.Println("聊天室服务器启动在 :8080")

	chatRoom := &ChatRoom{
		clients:   make(map[*Client]bool),
		broadcast: make(chan string, 100),
		join:      make(chan *Client),
		leave:     make(chan *Client),
	}

	//处理消息
	go chatRoom.broadcastMessages()

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Accept connection err:", err)
			continue
		}
		//处理链接过来的客户端
		go chatRoom.handleClient(conn)
	}
}
