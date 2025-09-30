package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"

	"golang.org/x/net/html"
)

type Crawler struct {
	workers  int
	maxDepth int
	seen     map[string]bool
	mu       sync.Mutex
}

func NewCrawler(workers, maxDepth int) *Crawler {
	return &Crawler{
		workers:  workers,
		maxDepth: maxDepth,
		seen:     make(map[string]bool),
	}
}

func (c *Crawler) Crawl(startURL string) <-chan string {
	jobs := make(chan job, 100)
	results := make(chan string, 100)

	var wg sync.WaitGroup

	// Iniciar workers
	for i := 0; i < c.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				links := c.fetchLinks(j.url)
				for _, link := range links {
					if !c.isSeen(link) {
						c.setSeen(link)
						if j.depth < c.maxDepth {
							jobs <- job{url: link, depth: j.depth + 1}
						}
					}
					results <- link
				}
			}
		}()
	}

	// Enviar primeira URL
	jobs <- job{url: startURL, depth: 0}

	// Fechar jobs quando todos os workers terminarem
	go func() {
		wg.Wait()
		close(jobs)
	}()

	// Fechar results quando todos os resultados forem consumidos
	go func() {
		wg.Wait()
		close(results)
	}()

	return results
}

type job struct {
	url   string
	depth int
}

func (c *Crawler) fetchLinks(u string) []string {
	resp, err := http.Get(u)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	doc, err := html.Parse(resp.Body)
	if err != nil {
		return nil
	}

	var links []string
	var f func(*html.Node)
	f = func(n *html.Node) {
		if n.Type == html.ElementNode && n.Data == "a" {
			for _, a := range n.Attr {
				if a.Key == "href" {
					link, err := resp.Request.URL.Parse(a.Val)
					if err == nil {
						links = append(links, link.String())
					}
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			f(c)
		}
	}
	f(doc)

	return links
}

func (c *Crawler) isSeen(url string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seen[url]
}

func (c *Crawler) setSeen(url string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen[url] = true
}

func main() {
	workersEnv := os.Getenv("WORKERS")
	workers := 5
	if w, err := strconv.Atoi(workersEnv); err == nil {
		workers = w
	}

	maxDepthEnv := os.Getenv("MAX_DEPTH")
	maxDepth := 2
	if d, err := strconv.Atoi(maxDepthEnv); err == nil {
		maxDepth = d
	}

	file, err := os.Open("urls.txt")
	if err != nil {
		panic(err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	var urls []string
	for scanner.Scan() {
		url := scanner.Text()
		if url != "" {
			urls = append(urls, url)
		}
	}

	if err := scanner.Err(); err != nil {
		panic(err)
	}

	crawler := NewCrawler(workers, maxDepth)

	var mu sync.Mutex
	var results []string

	for _, url := range urls {
		ch := crawler.Crawl(url)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for link := range ch {
					fmt.Println("Visited:", link)

					mu.Lock()
					results = append(results, link)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
	}

	// Salvar resultados em JSON
	output, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		panic(err)
	}

	err = os.WriteFile("results.json", output, 0644)
	if err != nil {
		panic(err)
	}

	fmt.Println("\nResultados salvos em results.json")
}