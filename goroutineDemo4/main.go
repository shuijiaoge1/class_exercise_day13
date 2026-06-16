// goroutineDemo4: sync.RWMutex 读写互斥锁
// 读操作远多于写操作时，RWMutex比Mutex性能更好
// 多个协程可同时持有读锁，写锁是互斥的
package main

import (
	"fmt"
	"sync"
	"time"
)

// 共享配置
type Config struct {
	rwMu sync.RWMutex
	data map[string]string
}

// 读配置（使用读锁，允许多个协程同时读取）
func (c *Config) Get(key string) string {
	c.rwMu.RLock()         // 读锁
	defer c.rwMu.RUnlock() // 释放读锁
	return c.data[key]
}

// 写配置（使用写锁，互斥访问）
func (c *Config) Set(key, value string) {
	c.rwMu.Lock()         // 写锁
	defer c.rwMu.Unlock() // 释放写锁
	c.data[key] = value
}

func main() {
	config := &Config{
		data: map[string]string{"host": "localhost", "port": "8080"},
	}

	var wg sync.WaitGroup

	// 启动3个读协程，可以同时运行
	for i := 1; i <= 3; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				host := config.Get("host")
				port := config.Get("port")
				fmt.Printf("reader-%d 第%d次读取: host=%s, port=%s\n", id, j+1, host, port)
				time.Sleep(100 * time.Millisecond)
			}
		}(i)
	}

	// 启动1个写协程，修改配置
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 3; j++ {
			key := fmt.Sprintf("key-%d", j)
			val := fmt.Sprintf("value-%d", time.Now().UnixNano())
			config.Set(key, val)
			fmt.Printf("writer 写入: %s = %s\n", key, val)
			time.Sleep(200 * time.Millisecond)
		}
	}()

	wg.Wait()
	fmt.Println("\n最终配置:")
	fmt.Println("host:", config.Get("host"))
	fmt.Println("port:", config.Get("port"))
	for i := 0; i < 3; i++ {
		fmt.Printf("key-%d: %s\n", i, config.Get(fmt.Sprintf("key-%d", i)))
	}
}
