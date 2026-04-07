package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	BaseURL        string
	APIKey         string
	AccountID      string
	OrgID          string
	ProjectID      string
	ExecutionID    string
	OutputFile     string
	ShowAll        bool
	SkipTLSVerify  bool
	RequestTimeout time.Duration
}

type StepStatus struct {
	Path      string
	Name      string
	Status    string
	StepType  string
	NodeType  string
	StartTime *time.Time
	EndTime   *time.Time
	Duration  time.Duration
}

func main() {
	_ = godotenv.Load(".env")
	cfg := parseFlags()

	// Handle output directory from .env
	outputDir := os.Getenv("HARNESS_OUTPUT_DIR")
	if outputDir != "" {
		if err := os.MkdirAll(outputDir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "error creating output directory: %v\n", err)
			os.Exit(1)
		}
		timestamp := time.Now().Format("20060102_150405")
		filename := fmt.Sprintf("pipeline_status_%s_%s.json", cfg.ExecutionID, timestamp)
		cfg.OutputFile = filepath.Join(outputDir, filename)
	}

	body, err := fetchExecution(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error fetching execution: %v\n", err)
		os.Exit(1)
	}

	root, err := unwrapPayload(body)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error parsing response: %v\n", err)
		os.Exit(1)
	}

	steps := collectSteps(root, "")
	if len(steps) == 0 {
		fmt.Fprintln(os.Stderr, "no step statuses found in the execution payload")
		os.Exit(1)
	}

	sort.Slice(steps, func(i, j int) bool {
		return steps[i].Path < steps[j].Path
	})

	jsonData, err := json.MarshalIndent(steps, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error marshaling to JSON: %v\n", err)
		os.Exit(1)
	}

	if cfg.OutputFile != "" {
		err = os.WriteFile(cfg.OutputFile, jsonData, 0644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error writing to file: %v\n", err)
			os.Exit(1)
		}
	} else {
		fmt.Println(string(jsonData))
	}
	fmt.Println("Pipeline step statuses collected successfully and saved to", cfg.OutputFile)
}

func parseFlags() Config {
	cfg := Config{}
	baseURLDefault := os.Getenv("HARNESS_BASE_URL")
	if baseURLDefault == "" {
		baseURLDefault = "https://app.harness.io/gateway/api"
	}
	flag.StringVar(&cfg.BaseURL, "base-url", baseURLDefault, "Harness API base URL (or set HARNESS_BASE_URL or define in .env)")
	flag.StringVar(&cfg.APIKey, "api-key", os.Getenv("HARNESS_API_KEY"), "Harness API key (or set HARNESS_API_KEY or define in .env)")
	flag.StringVar(&cfg.AccountID, "account-id", os.Getenv("HARNESS_ACCOUNT_ID"), "Harness account ID (or set HARNESS_ACCOUNT_ID or define in .env)")
	flag.StringVar(&cfg.OrgID, "org-id", os.Getenv("HARNESS_ORG_ID"), "Harness org ID (or set HARNESS_ORG_ID or define in .env)")
	flag.StringVar(&cfg.ProjectID, "project-id", os.Getenv("HARNESS_PROJECT_ID"), "Harness project ID (or set HARNESS_PROJECT_ID or define in .env)")
	flag.StringVar(&cfg.OutputFile, "output", "", "Output file for JSON results (default: stdout, overridden by HARNESS_OUTPUT_DIR)")
	flag.DurationVar(&cfg.RequestTimeout, "timeout", 30*time.Second, "HTTP request timeout")
	flag.BoolVar(&cfg.ShowAll, "all", false, "Show all steps even if filter is set")
	flag.Parse()

	if cfg.APIKey == "" {
		fmt.Fprintln(os.Stderr, "HARNESS_API_KEY or --api-key is required")
		os.Exit(1)
	}
	if cfg.AccountID == "" {
		fmt.Fprintln(os.Stderr, "HARNESS_ACCOUNT_ID or --account-id is required")
		os.Exit(1)
	}
	if cfg.ExecutionID == "" {
		cfg.ExecutionID = os.Getenv("HARNESS_EXECUTION_ID")
	}
	if cfg.ExecutionID == "" {
		if flag.NArg() > 0 {
			cfg.ExecutionID = flag.Arg(0)
		}
	}
	if cfg.ExecutionID == "" {
		fmt.Fprintln(os.Stderr, "pipeline execution ID is required (set HARNESS_EXECUTION_ID or provide as argument)")
		os.Exit(1)
	}

	return cfg
}

func fetchExecution(cfg Config) ([]byte, error) {
	base := strings.TrimRight(cfg.BaseURL, "/")
	urlValues := url.Values{}
	urlValues.Set("accountId", cfg.AccountID)
	if cfg.OrgID != "" {
		urlValues.Set("orgId", cfg.OrgID)
	}
	if cfg.ProjectID != "" {
		urlValues.Set("projectId", cfg.ProjectID)
	}

	endpoint := fmt.Sprintf("%s/pipeline-execution/%s?%s", base, url.PathEscape(cfg.ExecutionID), urlValues.Encode())
	req, err := http.NewRequest(http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("x-api-key", cfg.APIKey)
	req.Header.Set("Accept", "application/json")

	client := &http.Client{Timeout: cfg.RequestTimeout}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	return body, nil
}

func unwrapPayload(body []byte) (interface{}, error) {
	var raw interface{}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}

	obj, ok := raw.(map[string]interface{})
	if !ok {
		return raw, nil
	}

	// Harness payloads often wrap response in data or resource fields.
	for _, key := range []string{"data", "resource", "pipelineExecution", "execution"} {
		if v, exists := obj[key]; exists {
			return v, nil
		}
	}

	return raw, nil
}

func collectSteps(raw interface{}, prefix string) []StepStatus {
	var result []StepStatus

	switch v := raw.(type) {
	case map[string]interface{}:
		name, _ := v["name"].(string)
		status, _ := v["status"].(string)
		stepType, _ := v["stepType"].(string)
		nodeType, _ := v["nodeType"].(string)
		path := prefix
		if path == "" && name != "" {
			path = name
		}
		if name != "" && status != "" {
			step := StepStatus{Path: path, Name: name, Status: status, StepType: stepType, NodeType: nodeType}

			// Extract timing
			if startTs, ok := v["startTime"].(float64); ok {
				startTime := time.UnixMilli(int64(startTs))
				step.StartTime = &startTime
			}
			if endTs, ok := v["endTime"].(float64); ok {
				endTime := time.UnixMilli(int64(endTs))
				step.EndTime = &endTime
			}
			if step.StartTime != nil && step.EndTime != nil {
				step.Duration = step.EndTime.Sub(*step.StartTime)
			}

			result = append(result, step)
		}

		for k, item := range v {
			childPrefix := prefix
			if childPrefix == "" {
				childPrefix = k
			} else {
				childPrefix = fmt.Sprintf("%s/%s", prefix, k)
			}
			result = append(result, collectSteps(item, childPrefix)...)
		}

	case []interface{}:
		for _, item := range v {
			result = append(result, collectSteps(item, prefix)...)
		}
	}

	return result
}
