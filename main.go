package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type WeatherData struct {
	City        string    `json:"city"`
	Timestamp   time.Time `json:"timestamp"`
	Temperature float64   `json:"temperature"`
	Humidity    float64   `json:"humidity"`
	Pressure    float64   `json:"pressure"`
	WindSpeed   float64   `json:"wind_speed"`
	WindDeg     float64   `json:"wind_deg"`
	Weather     string    `json:"weather"`
}

type AlertRule struct {
	Type     string  `json:"type"`
	Operator string  `json:"operator"`
	Value    float64 `json:"value"`
}

type AlertLog struct {
	Timestamp time.Time `json:"timestamp"`
	City      string    `json:"city"`
	RuleType  string    `json:"rule_type"`
	Value     float64   `json:"value"`
	Threshold float64   `json:"threshold"`
	Message   string    `json:"message"`
}

var (
	cities      []string
	apiKey      string
	dataDir     = "weather_data"
	alertDir    = "alerts"
	dataCache   = make(map[string][]WeatherData)
	cacheMutex  sync.RWMutex
	fileMutexes = make(map[string]*sync.Mutex)
	alertRules  = []AlertRule{
		{Type: "temperature", Operator: ">", Value: 35},
		{Type: "temperature", Operator: "<", Value: -10},
		{Type: "wind_speed", Operator: ">", Value: 20},
		{Type: "humidity", Operator: ">", Value: 90},
	}
)

func main() {
	citiesFlag := flag.String("cities", "Beijing,Shanghai", "Comma-separated list of cities")
	keyFlag := flag.String("key", "", "OpenWeatherMap API key")
	flag.Parse()

	cities = strings.Split(*citiesFlag, ",")
	apiKey = *keyFlag

	if apiKey == "" {
		fmt.Println("Error: API key is required. Use --key YOUR_API_KEY")
		os.Exit(1)
	}

	for _, city := range cities {
		fileMutexes[city] = &sync.Mutex{}
	}

	os.MkdirAll(dataDir, 0755)
	os.MkdirAll(alertDir, 0755)

	loadExistingData()

	go startDataCollection()

	http.HandleFunc("/", serveIndex)
	http.HandleFunc("/api/weather", handleWeather)
	http.HandleFunc("/api/alerts", handleAlerts)
	http.HandleFunc("/api/cities", handleCities)
	http.HandleFunc("/api/export", handleExport)

	fmt.Println("Server starting on http://localhost:8080")
	fmt.Printf("Monitoring cities: %v\n", cities)
	http.ListenAndServe(":8080", nil)
}

func loadExistingData() {
	for _, city := range cities {
		filename := fmt.Sprintf("%s/%s.jsonl", dataDir, city)
		file, err := os.Open(filename)
		if err != nil {
			continue
		}
		defer file.Close()

		var data []WeatherData
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			var wd WeatherData
			if err := json.Unmarshal(scanner.Bytes(), &wd); err == nil {
				data = append(data, wd)
			}
		}
		cacheMutex.Lock()
		dataCache[city] = data
		cacheMutex.Unlock()
	}
}

func startDataCollection() {
	collectAllCities()
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		collectAllCities()
	}
}

func collectAllCities() {
	for _, city := range cities {
		go collectCityData(city)
	}
}

func collectCityData(city string) {
	url := fmt.Sprintf("https://api.openweathermap.org/data/2.5/weather?q=%s&appid=%s&units=metric", city, apiKey)
	resp, err := http.Get(url)
	if err != nil {
		fmt.Printf("Error fetching data for %s: %v\n", city, err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	var result map[string]interface{}
	json.Unmarshal(body, &result)

	if result["cod"] != nil && result["cod"].(float64) != 200 {
		fmt.Printf("API error for %s: %v\n", city, result["message"])
		return
	}

	wd := WeatherData{
		City:        city,
		Timestamp:   time.Now(),
		Temperature: getFloat(result, "main", "temp"),
		Humidity:    getFloat(result, "main", "humidity"),
		Pressure:    getFloat(result, "main", "pressure"),
		WindSpeed:   getFloat(result, "wind", "speed"),
		WindDeg:     getFloat(result, "wind", "deg"),
		Weather:     getWeather(result),
	}

	saveWeatherData(wd)
	checkAlerts(wd)
}

func getFloat(m map[string]interface{}, keys ...string) float64 {
	current := m
	for i, key := range keys {
		if i == len(keys)-1 {
			if v, ok := current[key].(float64); ok {
				return v
			}
			return 0
		}
		if next, ok := current[key].(map[string]interface{}); ok {
			current = next
		} else {
			return 0
		}
	}
	return 0
}

func getWeather(m map[string]interface{}) string {
	if weather, ok := m["weather"].([]interface{}); ok && len(weather) > 0 {
		if w, ok := weather[0].(map[string]interface{}); ok {
			if main, ok := w["main"].(string); ok {
				return main
			}
		}
	}
	return "Unknown"
}

func saveWeatherData(wd WeatherData) {
	cacheMutex.Lock()
	dataCache[wd.City] = append(dataCache[wd.City], wd)
	if len(dataCache[wd.City]) > 200 {
		dataCache[wd.City] = dataCache[wd.City][len(dataCache[wd.City])-200:]
	}
	cacheMutex.Unlock()

	if mutex, ok := fileMutexes[wd.City]; ok {
		mutex.Lock()
		defer mutex.Unlock()
	}

	filename := fmt.Sprintf("%s/%s.jsonl", dataDir, wd.City)
	file, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer file.Close()

	line, _ := json.Marshal(wd)
	file.Write(append(line, '\n'))
}

func checkAlerts(wd WeatherData) {
	for _, rule := range alertRules {
		value := 0.0
		switch rule.Type {
		case "temperature":
			value = wd.Temperature
		case "wind_speed":
			value = wd.WindSpeed
		case "humidity":
			value = wd.Humidity
		case "pressure":
			value = wd.Pressure
		}

		triggered := false
		switch rule.Operator {
		case ">":
			triggered = value > rule.Value
		case "<":
			triggered = value < rule.Value
		}

		if triggered {
			alert := AlertLog{
				Timestamp: time.Now(),
				City:      wd.City,
				RuleType:  rule.Type,
				Value:     value,
				Threshold: rule.Value,
				Message:   fmt.Sprintf("%s %s %.1f (current: %.1f)", rule.Type, rule.Operator, rule.Value, value),
			}
			saveAlert(alert)
		}
	}
}

func saveAlert(alert AlertLog) {
	filename := fmt.Sprintf("%s/alerts.jsonl", alertDir)
	file, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer file.Close()

	line, _ := json.Marshal(alert)
	file.Write(append(line, '\n'))
}

func serveIndex(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "index.html")
}

func handleWeather(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	city := r.URL.Query().Get("city")
	hours, _ := strconv.Atoi(r.URL.Query().Get("hours"))
	if hours == 0 {
		hours = 24
	}

	cacheMutex.RLock()
	defer cacheMutex.RUnlock()

	result := make(map[string][]WeatherData)
	if city != "" {
		result[city] = filterRecent(dataCache[city], hours)
	} else {
		for c, data := range dataCache {
			result[c] = filterRecent(data, hours)
		}
	}

	json.NewEncoder(w).Encode(result)
}

func filterRecent(data []WeatherData, hours int) []WeatherData {
	cutoff := time.Now().Add(-time.Duration(hours) * time.Hour)
	var result []WeatherData
	for _, d := range data {
		if d.Timestamp.After(cutoff) {
			result = append(result, d)
		}
	}
	return result
}

func handleCities(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(cities)
}

func handleAlerts(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	filename := fmt.Sprintf("%s/alerts.jsonl", alertDir)
	file, err := os.Open(filename)
	if err != nil {
		json.NewEncoder(w).Encode([]AlertLog{})
		return
	}
	defer file.Close()

	var alerts []AlertLog
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var alert AlertLog
		if err := json.Unmarshal(scanner.Bytes(), &alert); err == nil {
			alerts = append(alerts, alert)
		}
	}

	if len(alerts) > 50 {
		alerts = alerts[len(alerts)-50:]
	}

	json.NewEncoder(w).Encode(alerts)
}

func handleExport(w http.ResponseWriter, r *http.Request) {
	city := r.URL.Query().Get("city")
	startStr := r.URL.Query().Get("start")
	endStr := r.URL.Query().Get("end")

	if city == "" {
		http.Error(w, "City required", 400)
		return
	}

	var startTime, endTime time.Time
	if startStr != "" {
		startTime, _ = time.Parse(time.RFC3339, startStr)
	}
	if endStr != "" {
		endTime, _ = time.Parse(time.RFC3339, endStr)
	}
	if startTime.IsZero() {
		startTime = time.Now().Add(-24 * time.Hour)
	}
	if endTime.IsZero() {
		endTime = time.Now()
	}

	cacheMutex.RLock()
	data := dataCache[city]
	cacheMutex.RUnlock()

	w.Header().Set("Content-Type", "text/csv")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%s_weather.csv", city))

	writer := csv.NewWriter(w)
	defer writer.Flush()

	writer.Write([]string{"Timestamp", "City", "Temperature(C)", "Humidity(%)", "Pressure(hPa)", "WindSpeed(m/s)", "WindDeg", "Weather"})

	for _, d := range data {
		if d.Timestamp.After(startTime) && d.Timestamp.Before(endTime) {
			writer.Write([]string{
				d.Timestamp.Format(time.RFC3339),
				d.City,
				fmt.Sprintf("%.1f", d.Temperature),
				fmt.Sprintf("%.0f", d.Humidity),
				fmt.Sprintf("%.0f", d.Pressure),
				fmt.Sprintf("%.1f", d.WindSpeed),
				fmt.Sprintf("%.0f", d.WindDeg),
				d.Weather,
			})
		}
	}
}
