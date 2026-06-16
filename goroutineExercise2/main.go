// goroutineExercise2: 固定goroutine池（Worker Pool）模式
// 控制并发数量，防止goroutine无限增长耗尽系统资源
// 适用于需要限制并发请求数、数据库连接数等场景
package main

import (
	"fmt"
	"sync"
	"time"
)

// 工作任务
type Job struct {
	ID int
	Data string
}

// 工作结果
type Result struct {
	JobID int
	WorkerID int
	Output  string
	Elapsed time.Duration
}

// worker从jobs channel读取任务，处理后将结果发送到results channel
func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		start := time.Now()
		fmt.Printf("  [worker-%d] 开始处理 job-%d: %s\n", id, job.ID, job.Data)

		// 模拟不同任务的处理时间
		sleepTime := 100 + (job.ID%5)*50 // 100ms ~ 350ms
		time.Sleep(time.Duration(sleepTime) * time.Millisecond)

		result := Result{
			JobID:    job.ID,
			WorkerID: id,
			Output:   fmt.Sprintf("已处理: %s", job.Data),
			Elapsed:  time.Since(start),
		}
		results <- result
		fmt.Printf("  [worker-%d] 完成 job-%d (耗时%v)\n", id, job.ID, result.Elapsed)
	}
}

func main() {
	fmt.Println("=== Worker Pool 模式 ===")

	poolSize := 3    // 固定3个worker
	jobCount := 12   // 总共12个任务

	jobs := make(chan Job, jobCount)
	results := make(chan Result, jobCount)

	var wg sync.WaitGroup

	// 启动固定数量的worker
	wg.Add(poolSize)
	for w := 1; w <= poolSize; w++ {
		go worker(w, jobs, results, &wg)
	}

	// 发送任务
	startTime := time.Now()
	fmt.Printf("发送 %d 个任务给 %d 个worker处理...\n\n", jobCount, poolSize)
	for j := 1; j <= jobCount; j++ {
		jobs <- Job{
			ID:   j,
			Data: fmt.Sprintf("数据项 #%d", j),
		}
	}
	close(jobs) // 不再有新任务

	// 等待所有worker完成再关闭results
	wg.Wait()
	close(results)

	// 收集结果
	fmt.Println("\n=== 处理结果汇总 ===")
	totalElapsed := time.Since(startTime)
	var totalProcessTime time.Duration
	resultCount := 0

	for result := range results {
		resultCount++
		totalProcessTime += result.Elapsed
		fmt.Printf("Job[%02d] -> worker-%d | 单次耗时: %v | %s\n",
			result.JobID, result.WorkerID, result.Elapsed, result.Output)
	}

	fmt.Printf("\n统计: %d个任务由%d个worker处理\n", resultCount, poolSize)
	fmt.Printf("总耗时: %v\n", totalElapsed)
	fmt.Printf("各worker处理时间累计: %v\n", totalProcessTime)
	fmt.Printf("并行效率: 若单线程需%v，%d个worker实际%v\n",
		totalProcessTime, poolSize, totalElapsed)
}
