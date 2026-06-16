// channelDemo2: 有缓冲channel
// 缓冲区满时发送阻塞，缓冲区空时接收阻塞
// 可以异步发送，减少协程间的同步等待
package main

import (
	"fmt"
	"sync"
	"time"
)

func main() {
	// 创建缓冲区容量为3的channel
	ch := make(chan string, 3)

	// ========== 1. 演示缓冲区非阻塞写入 ==========
	fmt.Println("=== 缓冲区写入演示 ===")
	ch <- "消息1"
	fmt.Println("写入: 消息1 (缓冲区 1/3)")
	ch <- "消息2"
	fmt.Println("写入: 消息2 (缓冲区 2/3)")
	ch <- "消息3"
	fmt.Println("写入: 消息3 (缓冲区 3/3)")

	// 此时缓冲区满了，再写入会阻塞
	fmt.Println("缓冲区已满，第四次写入将在子协程中阻塞等待...")
	go func() {
		ch <- "消息4"
		fmt.Println("写入: 消息4 (缓冲区有空位后写入成功)")
	}()

	fmt.Println("读取开始...")
	time.Sleep(300 * time.Millisecond)
	for i := 0; i < 4; i++ {
		msg := <-ch
		fmt.Printf("读取: %s\n", msg)
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Println()

	// ========== 2. 使用有缓冲channel提高并发吞吐 ==========
	fmt.Println("=== 缓冲channel处理任务演示 ===")
	taskCh := make(chan int, 5)
	var wg sync.WaitGroup

	// 3个worker协程从channel取任务
	for w := 1; w <= 3; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for task := range taskCh {
				fmt.Printf("  worker-%d 处理任务 %d\n", workerID, task)
				time.Sleep(300 * time.Millisecond)
			}
		}(w)
	}

	// 主协程发送10个任务，缓冲区让发送不被接收速度拖慢
	for t := 1; t <= 10; t++ {
		taskCh <- t
		fmt.Printf("发送任务 %d\n", t)
	}
	close(taskCh) // 关闭channel通知worker没有更多任务

	wg.Wait()
	fmt.Println("所有任务处理完毕")
}
