package main

import (
	"bufio"
	"context"
	"crypto/tls"

	// "crypto/x509"
	"fmt"
	"io"

	// "net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/fatih/color"
	"golang.org/x/net/html"
)

const (
	maxConcurrentRequests = 5
	requestTimeout        = 5 * time.Second
	retryCount            = 2
	outputFile            = "results.txt"
)

var (
	green  = color.New(color.FgGreen).SprintFunc()
	red    = color.New(color.FgRed).SprintFunc()
	yellow = color.New(color.FgYellow).SprintFunc()
	blue   = color.New(color.FgBlue).SprintFunc()
)

func main() {
	startTime := time.Now()
	urls := readURLs()
	if len(urls) == 0 {
		fmt.Println(red("Нет URL для проверки"))
		return
	}

	file, err := os.Create(outputFile)
	if err != nil {
		fmt.Println(red("Ошибка создания файла:"), err)
		return
	}
	defer file.Close()

	results := make(chan string)
	var wg sync.WaitGroup
	sem := make(chan struct{}, maxConcurrentRequests)
	stats := &Stats{Total: len(urls)}

	// Запуск воркеров
	for _, url := range urls {
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			result := processURL(u, stats)
			results <- result
			file.WriteString(result + "\n")
		}(url)
	}

	// Вывод прогресса в реальном времени
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		// for {
		// 	select {
		// 	case <-ticker.C:
		// 		stats.PrintProgress()
		// 	}
		// }
		for range ticker.C {
			stats.PrintProgress()
		}
	}()

	// Обработка результатов
	go func() {
		wg.Wait()
		close(results)
		stats.Done = true
	}()

	// Вывод результатов
	for res := range results {
		fmt.Print(res)
	}

	// Итоговая статистика
	stats.PrintFinal(time.Since(startTime))
	fmt.Printf("\nРезультаты сохранены в %s\n", blue(outputFile))
}

// Считывание сылок из консоли
func readURLs() []string {
	scanner := bufio.NewScanner(os.Stdin)
	var urls []string

	fmt.Println("Введите URL (пустая строка - завершение):")
	for scanner.Scan() {
		url := strings.TrimSpace(scanner.Text())
		if url == "" {
			break
		}
		if !strings.HasPrefix(url, "http") {
			url = "https://" + url
		}
		urls = append(urls, url)
	}
	return urls
}

func processURL(url string, stats *Stats) string {
	stats.mu.Lock()
	stats.Processing++
	stats.mu.Unlock()

	defer func() {
		stats.mu.Lock()
		stats.Processing--
		stats.Completed++
		stats.mu.Unlock()
	}()

	var (
		statusCode int
		err        error
		title      string
		certInfo   string
	)

	// Попытки с ретраями
	for attempt := 0; attempt <= retryCount; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		defer cancel()

		statusCode, title, certInfo, err = checkURLFull(ctx, url)
		if err == nil {
			break
		}

		if attempt < retryCount {
			time.Sleep(time.Second * time.Duration(attempt+1))
		}
	}

	// Форматирование результата
	result := formatResult(url, statusCode, err, title, certInfo)
	return result
}

// // Проверка ссылок
// func checkURLWithTitle(ctx context.Context, url string) (int, error, string) {
// 	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
// 	if err != nil {
// 		return 0, err, ""
// 	}

// 	client := http.DefaultClient
// 	resp, err := client.Do(req)
// 	if err != nil {
// 		return 0, err, ""
// 	}
// 	defer resp.Body.Close()

// 	title, _ := extractTitle(resp.Body)
// 	return resp.StatusCode, nil, title
// }

func checkURLFull(ctx context.Context, url string) (int, string, string, error) {
	// Настройка TLS проверки
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: false,
		},
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   requestTimeout,
	}

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return 0, "", "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, "", "", err
	}
	defer resp.Body.Close()

	// Парсинг SSL сертификата
	certInfo := ""
	if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
		cert := resp.TLS.PeerCertificates[0]
		certInfo = fmt.Sprintf("SSL: %s (до: %s)", cert.Issuer.CommonName, cert.NotAfter.Format("2006-01-02"))
	}

	title, _ := extractTitle(resp.Body)
	return resp.StatusCode, title, certInfo, nil
}

// остальные функции остаются
type Stats struct {
	Total      int
	Completed  int
	Processing int
	Done       bool
	mu         sync.Mutex
}

func (s *Stats) PrintProgress() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.Done {
		return
	}

	fmt.Printf("\r%s Обработано: %d/%d | Активных: %d",
		blue("Статус:"),
		s.Completed,
		s.Total,
		s.Processing)
}

func (s *Stats) PrintFinal(duration time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	fmt.Printf("\n%s\n", green(strings.Repeat("=", 50)))
	fmt.Printf("%s %d\n", green("Всего URL:"), s.Total)
	fmt.Printf("%s %s\n", green("Время выполнения:"), duration.Round(time.Millisecond))
	fmt.Printf("%s %s\n", green("Среднее время на URL:"), duration/time.Duration(s.Total))
	fmt.Println(green(strings.Repeat("=", 50)))
}

func formatResult(url string, status int, err error, title, cert string) string {
	var statusStr, errStr string

	if status == 0 {
		statusStr = red("FAIL")
	} else if status >= 200 && status < 300 {
		statusStr = green(status)
	} else if status >= 300 && status < 400 {
		statusStr = yellow(status)
	} else {
		statusStr = red(status)
	}

	if err != nil {
		errStr = red(err.Error())
	} else {
		errStr = green("OK")
	}

	builder := strings.Builder{}
	builder.WriteString(strings.Repeat("-", 50) + "\n")
	builder.WriteString(fmt.Sprintf("%s %s\n", blue("URL:"), url))
	builder.WriteString(fmt.Sprintf("%s %s\n", blue("Статус:"), statusStr))
	builder.WriteString(fmt.Sprintf("%s %s\n", blue("Ошибка:"), errStr))

	if title != "" {
		builder.WriteString(fmt.Sprintf("%s %s\n", blue("Title:"), title))
	}

	if cert != "" {
		builder.WriteString(fmt.Sprintf("%s %s\n", blue("Сертификат:"), yellow(cert)))
	}

	return builder.String()
}

// Извлечение загаловка (парсинг)
func extractTitle(r io.Reader) (string, error) {
	doc, err := html.Parse(r)
	if err != nil {
		return "", err
	}

	var title string
	var f func(*html.Node)
	f = func(n *html.Node) {
		if n.Type == html.ElementNode && n.Data == "title" && n.FirstChild != nil {
			title = n.FirstChild.Data
			return
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			f(c)
		}
	}
	f(doc)

	return strings.TrimSpace(title), nil
}
