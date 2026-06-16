// channelDemo5: select + time.After 超时控制、定时任务、优雅退出
// time.After 返回一个channel，在指定时间后发送一个值
// time.Ticker 按固定间隔发送信号的定时器
package main

import (
	"fmt"
	"time"
)

func slowTask(ch chan string) {
	// 模拟一个可能执行很慢的任务
	delay := 2 * time.Second
	time.Sleep(delay)
	ch <- fmt.Sprintf("任务结果 (耗时%v)", delay)
}

func main() {
	// ========== 1. 超时控制 ==========
	fmt.Println("=== 超时控制（等待1秒）===")
	ch := make(chan string)
	go slowTask(ch)

	select {
	case result := <-ch:
		fmt.Println("收到结果:", result)
	case <-time.After(1 * time.Second):
		fmt.Println("超时！超过1秒未收到响应，放弃等待")
	}
	fmt.Println()

	// ========== 2. 定时执行任务 ==========
	fmt.Println("=== 定时器模拟心跳 ===")
	ticker := time.NewTicker(300 * time.Millisecond)
	done := make(chan bool)

	go func() {
		for {
			select {
			case t := <-ticker.C:
				fmt.Println("心跳:", t.Format("15:04:05.000"))
			case <-done:
				ticker.Stop()
				fmt.Println("心跳停止")
				return
			}
		}
	}()

	// 主协程等待1.2秒后停止心跳
	time.Sleep(1200 * time.Millisecond)
	done <- true
	fmt.Println()

	// ========== 3. 多channel超时轮询 ==========
	fmt.Println("=== 多任务超时竞速 ===")
	fastCh := make(chan string)
	mediumCh := make(chan string)

	go func() {
		time.Sleep(200 * time.Millisecond)
		fastCh <- "快速任务完成"
	}()
	go func() {
		time.Sleep(500 * time.Millisecond)
		mediumCh <- "中速任务完成"
	}()

	// 哪个先完成就获取哪个的结果，同时有超时保护
	select {
	case result := <-fastCh:
		fmt.Println("fast:", result)
	case result := <-mediumCh:
		fmt.Println("medium:", result)
	case <-time.After(400 * time.Millisecond):
		fmt.Println("超时: 400ms内没有任何任务完成")
	}
	fmt.Println()

	// ========== 4. 使用select实现goroutine优雅退出 ==========
	fmt.Println("=== 优雅退出模式 ===")
	stop := make(chan struct{}) // 空struct不占内存，常用作信号channel

	workerNum := 3
	for i := 1; i <= workerNum; i++ {
		go func(id int) {
			ticker := time.NewTicker(200 * time.Millisecond)
			defer ticker.Stop()
			count := 0
			for {
				select {
				case <-ticker.C:
					count++
					fmt.Printf("  worker-%d: 第%d次工作\n", id, count)
				case <-stop:
					fmt.Printf("  worker-%d: 收到停止信号，安全退出\n", id)
					return
				}
			}
		}(i)
	}

	time.Sleep(800 * time.Millisecond)
	close(stop) // 关闭channel会广播给所有接收者
	fmt.Println("已发送停止信号")
	time.Sleep(300 * time.Millisecond)
	fmt.Println("主程序退出")
}
