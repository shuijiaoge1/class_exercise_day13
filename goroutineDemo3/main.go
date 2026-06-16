// goroutineDemo3: sync.Mutex 互斥锁保护共享资源
// 多个协程并发累加同一个变量时，必须用锁保护，否则会产生竞态条件(race condition)
// 运行方式: go run -race main.go 可检测竞态
package main

import (
	"fmt"
	"sync"
	"time"
)

var (
	counter int      // 共享计数器
	mu      sync.Mutex // 保护counter的互斥锁
)

// 不加锁的累加（会产生竞态）
func incrementUnsafe(wg *sync.WaitGroup) {
	defer wg.Done()
	for i := 0; i < 10000; i++ {
		counter++
	}
}

// 加锁的累加（安全）
func incrementSafe(wg *sync.WaitGroup) {
	defer wg.Done()
	for i := 0; i < 10000; i++ {
		mu.Lock()   // 获取锁
		counter++   // 临界区代码
		mu.Unlock() // 释放锁
	}
}

func main() {
	var wg sync.WaitGroup
	goroutineNum := 10

	// ========== 不安全版本：多个协程同时修改counter ==========
	fmt.Println("=== 不加锁版本（预期结果不是100000, 存在竞态）===")
	counter = 0
	wg.Add(goroutineNum)
	for i := 0; i < goroutineNum; i++ {
		go incrementUnsafe(&wg)
	}
	wg.Wait()
	fmt.Printf("不加锁结果: counter = %d (期望: %d)\n\n", counter, goroutineNum*10000)

	// ========== 安全版本：使用互斥锁保护 ==========
	time.Sleep(100 * time.Millisecond) // 等待上面输出完毕
	fmt.Println("=== 加锁版本（结果精确为100000）===")
	counter = 0
	wg.Add(goroutineNum)
	for i := 0; i < goroutineNum; i++ {
		go incrementSafe(&wg)
	}
	wg.Wait()
	fmt.Printf("加锁结果: counter = %d (期望: %d)\n", counter, goroutineNum*10000)
}
