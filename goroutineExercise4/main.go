// goroutineExercise4: 综合练习 —— 模拟多文件并发下载器
// 综合运用: WaitGroup、Mutex、channel、select、超时控制、错误处理
// 模拟场景: 多个下载worker并发下载文件，主协程收集进度和结果
package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// 下载任务
type DownloadTask struct {
	FileID   int
	FileName string
	FileSize int // 模拟文件大小(KB)
}

// 下载结果
type DownloadResult struct {
	Task     DownloadTask
	WorkerID int
	Success  bool
	Speed    int           // 下载速度 KB/s
	Elapsed  time.Duration
	Error    string
}

// 进度事件
type ProgressEvent struct {
	FileID   int
	WorkerID int
	Percent  int
	Stage    string // "downloading", "completed", "failed"
}

// 模拟下载单个文件（每个worker对单个文件的处理函数）
func downloadOneFile(workerID int, task DownloadTask) DownloadResult {
	startTime := time.Now()

	// 模拟随机下载速度 (50-200 KB/s)
	speed := 50 + rand.Intn(151)
	totalMs := (task.FileSize * 1000) / speed

	// 模拟失败概率 15%
	if rand.Intn(100) < 15 {
		time.Sleep(time.Duration(totalMs/2) * time.Millisecond)
		return DownloadResult{
			Task: task, WorkerID: workerID,
			Success: false, Speed: speed,
			Elapsed: time.Since(startTime),
			Error:   fmt.Sprintf("网络中断"),
		}
	}

	// 模拟下载耗时（分段模拟）
	steps := 5
	for s := 1; s <= steps; s++ {
		time.Sleep(time.Duration(totalMs/steps) * time.Millisecond)
	}
	return DownloadResult{
		Task: task, WorkerID: workerID,
		Success: true, Speed: speed,
		Elapsed: time.Since(startTime),
	}
}

// worker协程：从taskCh取任务，下载，发送结果和进度
func downloadWorker(id int, taskCh <-chan DownloadTask,
	results chan<- DownloadResult,
	progress chan<- ProgressEvent,
	wg *sync.WaitGroup) {

	defer wg.Done()
	for task := range taskCh {
		// 开始下载通知
		progress <- ProgressEvent{
			FileID: task.FileID, WorkerID: id,
			Percent: 0, Stage: "downloading",
		}

		result := downloadOneFile(id, task)

		if result.Success {
			progress <- ProgressEvent{
				FileID: task.FileID, WorkerID: id,
				Percent: 100, Stage: "completed",
			}
		} else {
			progress <- ProgressEvent{
				FileID: task.FileID, WorkerID: id,
				Percent: 0, Stage: "failed",
			}
		}
		results <- result
	}
}

// 进度显示器
func progressReporter(progress <-chan ProgressEvent, done <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	fileProgress := make(map[int]int)
	ticker := time.NewTicker(600 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case evt, ok := <-progress:
			if !ok {
				return
			}
			if evt.Stage == "completed" {
				fileProgress[evt.FileID] = 100
				fmt.Printf("  ✓ 文件%d 下载完成 (worker-%d)\n", evt.FileID, evt.WorkerID)
			} else if evt.Stage == "failed" {
				fmt.Printf("  ✗ 文件%d 下载失败 (worker-%d)\n", evt.FileID, evt.WorkerID)
			} else {
				fileProgress[evt.FileID] = evt.Percent
			}

		case <-ticker.C:
			if len(fileProgress) == 0 {
				continue
			}
			fmt.Print("  [进度] ")
			for fid, pct := range fileProgress {
				fmt.Printf("[文件%d: %d%%] ", fid, pct)
			}
			fmt.Println()

		case <-done:
			return
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	tasks := []DownloadTask{
		{FileID: 1, FileName: "report.pdf", FileSize: 30},
		{FileID: 2, FileName: "video.mp4", FileSize: 80},
		{FileID: 3, FileName: "image.zip", FileSize: 45},
		{FileID: 4, FileName: "document.docx", FileSize: 15},
		{FileID: 5, FileName: "backup.tar.gz", FileSize: 60},
		{FileID: 6, FileName: "database.sql", FileSize: 50},
	}

	workerCount := 4
	taskCh := make(chan DownloadTask, len(tasks))
	resultsCh := make(chan DownloadResult, len(tasks))
	progressCh := make(chan ProgressEvent, 20)
	progressDone := make(chan struct{})

	fmt.Println("=== 多文件并发下载模拟器 ===")
	fmt.Printf("启动 %d 个下载worker, 共 %d 个文件\n\n", workerCount, len(tasks))

	// 启动进度显示器
	var progressWg sync.WaitGroup
	progressWg.Add(1)
	go progressReporter(progressCh, progressDone, &progressWg)

	// 启动下载worker
	var workerWg sync.WaitGroup
	workerWg.Add(workerCount)
	for w := 1; w <= workerCount; w++ {
		go downloadWorker(w, taskCh, resultsCh, progressCh, &workerWg)
	}

	// 发送任务
	startTime := time.Now()
	for _, t := range tasks {
		taskCh <- t
	}
	close(taskCh) // 通知worker不再有新任务

	// 等待所有worker完成
	workerWg.Wait()
	close(resultsCh)
	close(progressCh)

	// 通知进度显示器停止
	progressDone <- struct{}{}
	progressWg.Wait()

	totalElapsed := time.Since(startTime)

	// ========== 汇总结果 ==========
	fmt.Println("\n========== 下载结果汇总 ==========")
	successCount := 0
	failCount := 0
	totalSize := 0
	var totalSpeedSum int
	var resultLock sync.Mutex
	var results []DownloadResult

	for r := range resultsCh {
		results = append(results, r)
	}

	// 排序结果（按FileID）
	sorted := make([]DownloadResult, len(tasks)+1)
	for _, r := range results {
		sorted[r.Task.FileID] = r
	}

	for i := 1; i <= len(tasks); i++ {
		r := sorted[i]
		totalSize += r.Task.FileSize
		if r.Success {
			successCount++
			totalSpeedSum += r.Speed
			fmt.Printf("  ✓ [%s] worker-%d | 大小:%dKB | 速度:%dKB/s | 耗时:%v\n",
				r.Task.FileName, r.WorkerID, r.Task.FileSize, r.Speed, r.Elapsed)
		} else {
			failCount++
			fmt.Printf("  ✗ [%s] worker-%d | %s | 耗时:%v\n",
				r.Task.FileName, r.WorkerID, r.Error, r.Elapsed)
		}
	}

	_ = resultLock // 未使用，仅展示Mutex场景

	fmt.Printf("\n========== 统计 ==========\n")
	fmt.Printf("成功: %d 个, 失败: %d 个\n", successCount, failCount)
	fmt.Printf("总数据量: %d KB\n", totalSize)
	fmt.Printf("总耗时: %v\n", totalElapsed)
	if successCount > 0 {
		fmt.Printf("成功任务平均速度: %.1f KB/s\n", float64(totalSpeedSum)/float64(successCount))
	}
	fmt.Printf("整体吞吐量: %.1f KB/s\n", float64(totalSize)/totalElapsed.Seconds())
}
