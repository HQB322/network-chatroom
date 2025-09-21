package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"sync"
)

func main() {
	// 连接服务器
	conn, err := net.Dial("tcp", "localhost:8080")
	if err != nil {
		fmt.Printf("无法连接到服务器: %v\n", err)
		return
	}
	defer conn.Close()

	fmt.Println("已连接到聊天室服务器!")
	fmt.Println("使用 /w [昵称] [消息] 或 /whisper [昵称] [消息] 发送私聊消息")
	fmt.Println("输入 /exit 或 /quit 退出聊天室")
	fmt.Println("输入普通消息进行广播")

	fmt.Println("----------------------------------------")

	var wg sync.WaitGroup
	wg.Add(2)

	//  goroutine 用于接收服务器消息
	go func() {
		defer wg.Done()
		reader := bufio.NewReader(conn)
		for {
			message, err := reader.ReadString('\n')
			if err != nil {
				fmt.Printf("与服务器的连接已断开: %v\n", err)
				os.Exit(1)
			}
			fmt.Print(message)
		}
	}()

	// goroutine 用于发送消息到服务器
	go func() {
		defer wg.Done()
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			text := scanner.Text()
			if text == "/quit" || text == "/exit" {
				fmt.Println("退出聊天室")
				conn.Close()
				os.Exit(0)
			}

			_, err = conn.Write([]byte(text + "\n"))

			if err != nil {
				fmt.Printf("发送消息失败: %v\n", err)
				break
			}
		}
	}()

	wg.Wait()
}
