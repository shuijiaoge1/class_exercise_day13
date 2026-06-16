// goroutineExercise1: 生产者-消费者模式
// 多个生产者同时生成数据放入channel，多个消费者同时从channel取出处理
// 结合WaitGroup、channel、select的综合性练习
package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// 任务结构体
type Task struct {
	ID       int
	Producer int    // 由哪个生产者创建
	Content  string // 任务内容
}

// 生产者：生成任务放入channel
func producer(id int, taskCh chan<- Task, count int, wg *sync.WaitGroup) {
	defer wg.Done()
	for i := 1; i <= count; i++ {
		task := Task{
			ID:       id*100 + i,
			Producer: id,
			Content:  fmt.Sprintf("生产者%d生产的第%d个任务", id, i),
		}
		taskCh <- task
		fmt.Printf("  生产者-%d 生产了任务[%d]\n", id, task.ID)
		// 模拟生产耗时
		time.Sleep(time.Duration(50+rand.Intn(200)) * time.Millisecond)
	}
}

// 消费者：从channel取出任务并处理
func consumer(id int, taskCh <-chan Task, wg *sync.WaitGroup) {
	defer wg.Done()
	for task := range taskCh {
		fmt.Printf("    消费者-%d 开始处理任务[%d]: %s\n", id, task.ID, task.Content)
		// 模拟处理耗时
		time.Sleep(time.Duration(100+rand.Intn(300)) * time.Millisecond)
		fmt.Printf("    消费者-%d 完成处理任务[%d]\n", id, task.ID)
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	// 有缓冲channel，缓冲10个任务
	taskCh := make(chan Task, 10)

	producerNum := 3  // 生产者数量
	consumerNum := 4  // 消费者数量
	taskPerProducer := 5 // 每个生产者生产的任务数

	var producerWg sync.WaitGroup
	var consumerWg sync.WaitGroup

	start := time.Now()

	// 启动消费者
	consumerWg.Add(consumerNum)
	for i := 1; i <= consumerNum; i++ {
		go consumer(i, taskCh, &consumerWg)
	}

	// 启动生产者
	producerWg.Add(producerNum)
	for i := 1; i <= producerNum; i++ {
		go producer(i, taskCh, taskPerProducer, &producerWg)
	}

	// 等待所有生产者完成，然后关闭channel
	producerWg.Wait()
	close(taskCh) // 关闭channel，通知消费者不再有新任务

	// 等待所有消费者处理完剩余任务
	consumerWg.Wait()

	elapsed := time.Since(start)
	fmt.Printf("\n所有任务生产消费完毕！生产者: %d个, 消费者: %d个, 总耗时: %v\n",
		producerNum, consumerNum, elapsed)
}
