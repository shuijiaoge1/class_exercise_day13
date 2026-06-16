// channelDemo1: 无缓冲channel（同步channel）
// 无缓冲channel: 发送操作会阻塞直到有协程接收，接收操作会阻塞直到有协程发送
// 天然实现协程间的同步通信
package main

import (
	"fmt"
	"time"
)

func main() {
	// 创建一个无缓冲int类型channel
	ch := make(chan int)

	// 接收协程
	go func() {
		fmt.Println("接收协程: 等待接收数据...")
		for i := 0; i < 3; i++ {
			val := <-ch // 阻塞等待
			fmt.Printf("接收协程: 收到 %d\n", val)
		}
		fmt.Println("接收协程: 退出")
	}()

	// 发送方
	time.Sleep(500 * time.Millisecond)
	for i := 1; i <= 3; i++ {
		fmt.Printf("主协程: 发送 %d...\n", i)
		ch <- i // 发送会阻塞直到接收方准备好
		fmt.Printf("主协程: 发送 %d 成功\n", i)
		time.Sleep(200 * time.Millisecond)
	}

	time.Sleep(300 * time.Millisecond)
	// 演示无缓冲channel的同步特性：两个协程互相等待
	fmt.Println("\n=== 同步特性演示 ===")
	done := make(chan bool)

	go func() {
		fmt.Println("子协程: 开始干活...")
		time.Sleep(1 * time.Second)
		fmt.Println("子协程: 活干完了，发信号")
		done <- true // 发送信号
	}()

	fmt.Println("主协程: 等子协程干完...")
	<-done // 阻塞等待信号
	fmt.Println("主协程: 收到信号，继续执行")
}
