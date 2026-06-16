// channelDemo4: select 多路复用
// select 可以同时监听多个channel操作，哪个先就绪就执行哪个
// 如果多个同时就绪，随机选一个执行（公平性）
package main

import (
	"fmt"
	"time"
)

func main() {
	ch1 := make(chan string)
	ch2 := make(chan string)

	// 协程1: 每500ms发送一次
	go func() {
		for i := 1; i <= 3; i++ {
			time.Sleep(500 * time.Millisecond)
			ch1 <- fmt.Sprintf("ch1-消息%d", i)
		}
	}()

	// 协程2: 每800ms发送一次
	go func() {
		for i := 1; i <= 3; i++ {
			time.Sleep(800 * time.Millisecond)
			ch2 <- fmt.Sprintf("ch2-消息%d", i)
		}
	}()

	// select 监听两个channel
	fmt.Println("=== select 多路复用（接收5条消息后退出）===")
	receivedCount := 0
	for receivedCount < 5 {
		select {
		case msg := <-ch1:
			fmt.Println("  [ch1]", msg)
			receivedCount++

		case msg := <-ch2:
			fmt.Println("  [ch2]", msg)
			receivedCount++
		}
	}
	fmt.Println()

	// ========== select的default分支（非阻塞操作） ==========
	fmt.Println("=== select default 非阻塞模式 ===")
	ch3 := make(chan int, 2)

	// default分支：当所有case都不满足时立即执行

	ch3 <- 1
	// 第一次有数据
	select {
	case v := <-ch3:
		fmt.Println("读取到:", v)
	default:
		fmt.Println("channel为空，走default")
	}

	// 第二次channel已空
	select {
	case v := <-ch3:
		fmt.Println("读取到:", v)
	default:
		fmt.Println("channel为空，走default（非阻塞）")
	}

	// 发送非阻塞
	ch4 := make(chan int, 1)
	ch4 <- 1 // 已满

	select {
	case ch4 <- 2:
		fmt.Println("发送成功")
	default:
		fmt.Println("channel已满，发送失败（非阻塞）")
	}
}
