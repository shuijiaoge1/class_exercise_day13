// channelDemo3: channel关闭、for range遍历、ok模式
// 关闭channel: close(ch) 表示没有更多数据，接收方可以检测到
// for range: 自动迭代channel直到关闭
// ok模式: val, ok := <-ch 判断channel是否已关闭
package main

import (
	"fmt"
	"time"
)

// 发送方的职责是关闭channel，接收方检测关闭
func producer(ch chan int) {
	for i := 1; i <= 5; i++ {
		fmt.Printf("producer: 发送 %d\n", i)
		ch <- i
		time.Sleep(200 * time.Millisecond)
	}
	fmt.Println("producer: 发送完毕，关闭channel")
	close(ch) // 关闭channel，通知接收方
}

func main() {
	ch := make(chan int, 3)

	go producer(ch)

	// ========== 方式1: for range 遍历channel（最常用） ==========
	fmt.Println("=== for range 遍历 ===")
	// for range 会自动在channel关闭且为空时退出循环
	for val := range ch {
		fmt.Printf("consumer: 收到 %d\n", val)
	}
	fmt.Println("consumer: channel已关闭，退出循环")
	fmt.Println()

	// ========== 方式2: ok模式手动检测 ==========
	fmt.Println("=== ok模式检测关闭 ===")
	ch2 := make(chan int, 2)

	go func() {
		ch2 <- 100
		ch2 <- 200
		close(ch2)
	}()

	time.Sleep(100 * time.Millisecond)
	for {
		val, ok := <-ch2
		if !ok {
			fmt.Println("consumer2: 检测到channel已关闭，退出")
			break
		}
		fmt.Printf("consumer2: 收到 %d\n", val)
	}
	fmt.Println()

	// ========== 3. 从已关闭channel读取：返回零值 ==========
	fmt.Println("=== 从已关闭channel读取 ===")
	closedCh := make(chan int, 1)
	closedCh <- 42
	close(closedCh)

	v1, ok1 := <-closedCh
	fmt.Printf("第1次读取: val=%d, ok=%v\n", v1, ok1)

	v2, ok2 := <-closedCh
	fmt.Printf("第2次读取: val=%d, ok=%v (已关闭且空，返回零值)\n", v2, ok2)

	// ========== 4. 向已关闭channel发送：panic ==========
	// 取消下一行注释会panic: send on closed channel
	// closedCh <- 3
	fmt.Println("注意: 向已关闭channel发送数据会panic!")
}
