// goroutineDemo2: sync.WaitGroup 等待一组协程完成
// 与day12中通过time.Sleep等待不同，WaitGroup提供精确的协程同步机制
package main

import (
	"fmt"
	"sync"
)

// 每个协程执行的任务
func worker(id int, wg *sync.WaitGroup) {
	// defer确保无论协程如何退出都会调用Done
	defer wg.Done()
	fmt.Printf("worker %d 开始执行\n", id)
	// 模拟耗时任务
	sum := 0
	for i := 1; i <= 1000; i++ {
		sum += i
	}
	fmt.Printf("worker %d 执行完毕, 计算结果: %d\n", id, sum)
}

func main() {
	var wg sync.WaitGroup

	workerCount := 5
	// WaitGroup.Add必须在启动协程前调用，设置需要等待的协程数量
	wg.Add(workerCount)

	fmt.Println("主线程启动", workerCount, "个worker协程...")
	for i := 1; i <= workerCount; i++ {
		go worker(i, &wg)
	}

	// Wait会阻塞主线程，直到所有协程都调用了Done
	wg.Wait()
	fmt.Println("所有worker协程执行完毕，主线程退出")
}
