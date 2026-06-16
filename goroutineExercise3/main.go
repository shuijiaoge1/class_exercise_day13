// goroutineExercise3: 并发计算素数（扇出-扇入模式 Fan-out/Fan-in）
// 将一个大任务分成多个小任务并行处理，然后合并结果
// 扇出(fan-out): 一个channel分发给多个worker
// 扇入(fan-in): 多个worker的结果合并到一个channel
package main

import (
	"fmt"
	"math"
	"sync"
	"time"
)

// 判断一个数是否为素数
func isPrime(n int) bool {
	if n < 2 {
		return false
	}
	sqrtN := int(math.Sqrt(float64(n)))
	for i := 2; i <= sqrtN; i++ {
		if n%i == 0 {
			return false
		}
	}
	return true
}

// 生成待检查的数字序列
func generateNumbers(start, end int) <-chan int {
	out := make(chan int)
	go func() {
		for n := start; n <= end; n++ {
			out <- n
		}
		close(out)
	}()
	return out
}

// worker从in channel读取数字，判断素数后发送到out channel
func primeWorker(in <-chan int, out chan<- int, wg *sync.WaitGroup) {
	defer wg.Done()
	for n := range in {
		if isPrime(n) {
			out <- n
		}
	}
}

// 扇入：将多个output channel合并到一个channel
func fanIn(channels ...<-chan int) <-chan int {
	out := make(chan int)
	var wg sync.WaitGroup
	wg.Add(len(channels))
	for _, ch := range channels {
		go func(c <-chan int) {
			defer wg.Done()
			for v := range c {
				out <- v
			}
		}(ch)
	}
	// 等待所有输入channel关闭后关闭output
	go func() {
		wg.Wait()
		close(out)
	}()
	return out
}

func main() {
	start := 2
	end := 100000
	workerNum := 4

	fmt.Printf("使用 %d 个worker并发找出 %d~%d 之间的所有素数\n", workerNum, start, end)
	fmt.Println()

	// ========== 单线程版本（对比基准） ==========
	startTime := time.Now()
	singleCount := 0
	for n := start; n <= end; n++ {
		if isPrime(n) {
			singleCount++
		}
	}
	singleElapsed := time.Since(startTime)
	fmt.Printf("单线程: 找到 %d 个素数, 耗时: %v\n", singleCount, singleElapsed)

	// ========== 并发版本（扇出-扇入） ==========
	startTime = time.Now()

	// 生成数字序列
	numbersCh := generateNumbers(start, end)

	// 创建多个worker，将任务扇出
	workerOutputs := make([]<-chan int, workerNum)
	// 保留写入端引用，worker完成后需要关闭
	workerWriters := make([]chan int, workerNum)
	var workerWg sync.WaitGroup

	for i := 0; i < workerNum; i++ {
		// 每个worker有一个独立的输出channel
		workerCh := make(chan int, 100)
		workerOutputs[i] = workerCh
		workerWriters[i] = workerCh // 保留write-end引用用于关闭
		workerWg.Add(1)
		go func(out chan int) {
			primeWorker(numbersCh, out, &workerWg)
		}(workerCh)
	}

	// worker完成后关闭其输出channel
	go func() {
		workerWg.Wait()
		for _, ch := range workerWriters {
			close(ch)
		}
	}()

	// 扇入：合并所有worker的结果
	resultCh := fanIn(workerOutputs...)

	// 收集结果
	concurrentCount := 0
	var primes []int
	for p := range resultCh {
		concurrentCount++
		if concurrentCount <= 10 {
			primes = append(primes, p)
		}
	}
	concurrentElapsed := time.Since(startTime)

	fmt.Printf("并发(%d worker): 找到 %d 个素数, 耗时: %v\n",
		workerNum, concurrentCount, concurrentElapsed)
	fmt.Printf("前10个素数: %v\n", primes)
	if concurrentElapsed > 0 {
		fmt.Printf("加速比: %.2fx\n", float64(singleElapsed)/float64(concurrentElapsed))
	}
}
