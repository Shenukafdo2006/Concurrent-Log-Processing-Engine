package main

import (
	"fmt"
	"strings"
	"sync"
)

type Log struct {
	Message string
}

func worker(id int, logs <-chan Log, wg *sync.WaitGroup, results chan<- string) {
	defer wg.Done()

	for log := range logs {
		msg := log.Message

		if strings.Contains(msg, "ERROR") {
			results <- fmt.Sprintf("Worker %d -> ERROR detected: %s", id, msg)
		} else if strings.Contains(msg, "WARN") {
			results <- fmt.Sprintf("Worker %d -> WARNING: %s", id, msg)
		} else {
			results <- fmt.Sprintf("Worker %d -> INFO: %s", id, msg)
		}
	}
}

func main() {
	logs := []Log{
		{"System boot complete"},
		{"ERROR: disk failure"},
		{"WARN: high memory usage"},
		{"User login successful"},
		{"ERROR: network timeout"},
	}

	logChannel := make(chan Log, len(logs))
	resultChannel := make(chan string, len(logs))

	var wg sync.WaitGroup

	numWorkers := 3
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, logChannel, &wg, resultChannel)
	}

	for _, log := range logs {
		logChannel <- log
	}
	close(logChannel)

	wg.Wait()
	close(resultChannel)

	fmt.Println("\nProcessed Logs:\n")
	for result := range resultChannel {
		fmt.Println(result)
	}
}
