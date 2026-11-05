package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"
)

const (
	ColorReset  = "\033[0m"
	ColorRed    = "\033[31m"
	ColorGreen  = "\033[32m"
	ColorYellow = "\033[33m"
	ColorBlue   = "\033[34m"
	ColorCyan   = "\033[36m"
)

var defaultHttpClient = &http.Client{
	Timeout: 30 * time.Second,
}

const DukascopyURL = "https://datafeed.dukascopy.com/datafeed"

func buildURL(symbol string, t time.Time) string {
	year := t.Year()
	month := int(t.Month()) - 1
	day := t.Day()
	hour := t.Hour()
	return fmt.Sprintf(
		"%s/%s/%04d/%02d/%02d/%02dh_ticks.bi5",
		DukascopyURL, symbol, year, month, day, hour,
	)
}

func downloadAndSave(requestURL string, fullPath string) error {
	resp, err := defaultHttpClient.Get(requestURL)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			log.Printf(ColorYellow+"[WARN ] Failed to close response body for %s: %v"+ColorReset, requestURL, err)
		}
	}()

	if resp.StatusCode == http.StatusOK {
		return writeFileAtomically(fullPath, resp.Body)
	}

	if resp.StatusCode == http.StatusNotFound {
		return writeFileAtomically(fullPath, strings.NewReader(""))
	}

	return fmt.Errorf("bad status code: %d", resp.StatusCode)
}

func writeFileAtomically(fullPath string, content io.Reader) error {
	temporaryPath := fullPath + ".part"
	file, err := os.Create(temporaryPath)
	if err != nil {
		return fmt.Errorf("could not create temporary file '%s': %w", temporaryPath, err)
	}

	_, copyErr := io.Copy(file, content)
	closeErr := file.Close()
	if copyErr != nil || closeErr != nil {
		if removeErr := os.Remove(temporaryPath); removeErr != nil && !os.IsNotExist(removeErr) {
			log.Printf(ColorYellow+"[WARN ] Could not remove incomplete file %s: %v"+ColorReset, temporaryPath, removeErr)
		}
		if copyErr != nil {
			return fmt.Errorf("could not write temporary file: %w", copyErr)
		}
		return fmt.Errorf("could not close temporary file: %w", closeErr)
	}

	if err := os.Rename(temporaryPath, fullPath); err != nil {
		if removeErr := os.Remove(temporaryPath); removeErr != nil && !os.IsNotExist(removeErr) {
			log.Printf(ColorYellow+"[WARN ] Could not remove temporary file %s: %v"+ColorReset, temporaryPath, removeErr)
		}
		return fmt.Errorf("could not finalize file '%s': %w", fullPath, err)
	}
	return nil
}

type Job struct {
	symbol     string
	targetTime time.Time
}

func worker(id int, jobs <-chan Job, wg *sync.WaitGroup, outputRoot string) {
	for j := range jobs {
		year := j.targetTime.Year()
		outputDir := filepath.Join(outputRoot, j.symbol, fmt.Sprintf("%04d", year))
		outputFilename := fmt.Sprintf(
			"%s-%s.bi5",
			j.symbol,
			j.targetTime.Format("2006-01-02-15"),
		)
		fullPath := filepath.Join(outputDir, outputFilename)

		if _, err := os.Stat(fullPath); err == nil {
			log.Printf(ColorCyan+"[CACHE] Worker %-2d ↦ Skipping   %-6s @ %s (already exists)"+ColorReset, id, j.symbol, j.targetTime.Format("2006-01-02 15:04"))
			wg.Done()
			continue
		}

		if err := os.MkdirAll(outputDir, 0755); err != nil {
			log.Fatalf(ColorRed+"\n[FATAL] Worker %-2d | %s @ %s | Could not create directory: %v"+ColorReset, id, j.symbol, j.targetTime.Format(time.RFC3339), err)
		} else {
			requestURL := buildURL(j.symbol, j.targetTime)

			if err := downloadAndSave(requestURL, fullPath); err != nil {
				log.Fatalf(ColorRed+"\n[FATAL] Unrecoverable download error, stopping all processes. Details:\nWorker %-2d | %s @ %s | %v"+ColorReset, id, j.symbol, j.targetTime.Format(time.RFC3339), err)
			} else {
				log.Printf(ColorGreen+"[OK   ] Worker %-2d ✔ Success    %-6s @ %s"+ColorReset, id, j.symbol, j.targetTime.Format("2006-01-02 15:04"))
			}
		}
		wg.Done()
	}
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)

	if err := godotenv.Load(); err != nil {
		log.Printf(ColorYellow + "[WARN ] .env file not found." + ColorReset)
	}

	numWorkers := 15
	if configuredWorkers := strings.TrimSpace(os.Getenv("DOWNLOAD_WORKERS")); configuredWorkers != "" {
		parsedWorkers, err := strconv.Atoi(configuredWorkers)
		if err != nil || parsedWorkers < 1 || parsedWorkers > 100 {
			log.Fatalf(ColorRed + "[FATAL] DOWNLOAD_WORKERS must be an integer between 1 and 100" + ColorReset)
		}
		numWorkers = parsedWorkers
	}
	outputRoot := strings.TrimSpace(os.Getenv("BI5_ROOT"))
	if outputRoot == "" {
		outputRoot = filepath.Join("resources", "bi5")
	}
	instruments, err := selectedInstruments(os.Getenv("INSTRUMENT"))
	if err != nil {
		log.Fatalf(ColorRed+"[FATAL] Invalid instrument configuration: %v"+ColorReset, err)
	}
	log.Printf(ColorBlue+"[INFO ] Instruments: %s"+ColorReset, strings.Join(instruments, ","))
	log.Printf(ColorBlue+"[INFO ] BI5 root: %s"+ColorReset, outputRoot)

	jobs := make(chan Job, 100)
	var wg sync.WaitGroup

	log.Printf(ColorBlue+"[INFO ] Initializing %d workers..."+ColorReset, numWorkers)
	for w := 1; w <= numWorkers; w++ {
		go worker(w, jobs, &wg, outputRoot)
	}

	totalStartTime := time.Now()
	missingFilePath := "missing-bi5.txt"

	if _, err := os.Stat(missingFilePath); err == nil {
		log.Printf(ColorBlue+"[INFO ] Found %s. Processing based on this file."+ColorReset, missingFilePath)
		file, err := os.Open(missingFilePath)
		if err != nil {
			log.Fatalf(ColorRed+"[FATAL] Could not open %s: %v"+ColorReset, missingFilePath, err)
		}
		defer file.Close()

		scanner := bufio.NewScanner(file)
		jobCount := 0
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			parts := strings.Split(line, "-")
			if len(parts) != 5 {
				log.Printf(ColorYellow+"[WARN ] Skipping invalid line in %s: %s"+ColorReset, missingFilePath, line)
				continue
			}
			symbol := parts[0]
			dateStr := fmt.Sprintf("%s-%s-%s", parts[1], parts[2], parts[3])
			hourStr := parts[4]

			targetTime, err := time.Parse("2006-01-02 15", dateStr+" "+hourStr)
			if err != nil {
				log.Printf(ColorYellow+"[WARN ] Skipping invalid date/time format in %s ('%s %s'): %v"+ColorReset, missingFilePath, dateStr, hourStr, err)
				continue
			}

			wg.Add(1)
			jobs <- Job{symbol: symbol, targetTime: targetTime}
			jobCount++
		}

		if err := scanner.Err(); err != nil {
			log.Fatalf(ColorRed+"[FATAL] Error reading %s: %v"+ColorReset, missingFilePath, err)
		}
		log.Printf(ColorBlue+"[INFO ] Queued %d jobs from %s."+ColorReset, jobCount, missingFilePath)

	} else {
		log.Printf(ColorBlue+"[INFO ] %s not found. Using date range from .env."+ColorReset, missingFilePath)
		var startDate, endDate time.Time
		if os.Getenv("START_DATE") == "" || os.Getenv("END_DATE") == "" {
			log.Printf(ColorYellow + "[WARN ] START_DATE/END_DATE not found. Defaulting to today's date." + ColorReset)
			today := time.Now().UTC()
			startDate, endDate = today, today
		} else {
			dateLayout := "2006-01-02"
			startDateStr, endDateStr := os.Getenv("START_DATE"), os.Getenv("END_DATE")
			var parseErr error
			startDate, parseErr = time.Parse(dateLayout, startDateStr)
			if parseErr != nil {
				log.Fatalf(ColorRed+"[FATAL] Invalid START_DATE format in .env. Please use YYYY-MM-DD. Error: %v"+ColorReset, parseErr)
			}
			endDate, parseErr = time.Parse(dateLayout, endDateStr)
			if parseErr != nil {
				log.Fatalf(ColorRed+"[FATAL] Invalid END_DATE format in .env. Please use YYYY-MM-DD. Error: %v"+ColorReset, parseErr)
			}
			log.Printf(ColorBlue+"[INFO ] .env file loaded. Using date range: %s to %s"+ColorReset, startDate.Format(dateLayout), endDate.Format(dateLayout))
		}

		jobCount := 0
		for d := startDate; !d.After(endDate); d = d.AddDate(0, 0, 1) {
			for _, symbol := range instruments {
				for h := 0; h < 24; h++ {
					wg.Add(1)
					targetTime := time.Date(d.Year(), d.Month(), d.Day(), h, 0, 0, 0, time.UTC)
					jobs <- Job{symbol: symbol, targetTime: targetTime}
					jobCount++
				}
			}
		}
		log.Printf(ColorBlue+"[INFO ] Queued %d jobs from date range."+ColorReset, jobCount)
	}

	log.Printf(ColorBlue + "[INFO ] All jobs queued. Closing job channel and waiting for workers to finish..." + ColorReset)
	close(jobs)
	wg.Wait()

	totalDuration := time.Since(totalStartTime)
	log.Printf(ColorGreen+"\n[DONE ] All download tasks completed. (Total time: %v)"+ColorReset, totalDuration.Round(time.Millisecond))
}

func selectedInstruments(configured string) ([]string, error) {
	all := []string{
		"XAUUSD", "AUDJPY", "CHFJPY", "CADJPY", "GBPJPY", "EURJPY",
		"NZDJPY", "USDJPY", "GBPUSD", "EURUSD", "USDCHF", "USDCAD",
		"AUDUSD", "NZDUSD", "EURGBP", "EURNZD",
	}

	configured = strings.ToUpper(strings.TrimSpace(configured))
	if configured == "" {
		return all, nil
	}

	for _, instrument := range all {
		if configured == instrument {
			return []string{instrument}, nil
		}
	}

	return nil, fmt.Errorf("unsupported INSTRUMENT %q", configured)
}
