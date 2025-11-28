package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const banner = `##:::'##::'#######::'##::: ##::'######:::::::'######::'####::'######:::'##::::'##:'########:
 ##::'##::'##.... ##: ###:: ##:'##... ##:::::'##... ##:. ##::'##... ##:: ##:::: ##:... ##..::
 ##:'##::: ##:::: ##: ####: ##: ##:::..:::::: ##:::..::: ##:: ##:::..::: ##:::: ##:::: ##::::
 #####:::: ##:::: ##: ## ## ##: ##::'####::::. ######::: ##:: ##::'####: #########:::: ##::::
 ##. ##::: ##:::: ##: ##. ####: ##::: ##::::::..... ##:: ##:: ##::: ##:: ##.... ##:::: ##::::
 ##:. ##:: ##:::: ##: ##:. ###: ##::: ##:::::'##::: ##:: ##:: ##::: ##:: ##:::: ##:::: ##::::
 ##::. ##:. #######:: ##::. ##:. ######::::::. ######::'####:. ######::: ##:::: ##:::: ##::::
..::::..:::.......:::..::::..:::......::::::::......:::....:::......::::..:::::..:::::..:::::                                            
              created by SUDO_MONKEY
`

// ===== CLI / Config =====

type stringSlice []string

func (s *stringSlice) String() string {
	return strings.Join(*s, ", ")
}
func (s *stringSlice) Set(v string) error {
	*s = append(*s, v)
	return nil
}

type Config struct {
	TargetsFile   string
	ParamListFile string
	RequestTmpl   string
	Mutate        bool
	ExportFile    string
	ExportFormat  string
	Proxy         string
	UserAgent     string
	Headers       stringSlice
	Rate          float64
	DelayMS       int
	Jitter        bool
	Threads       int
	Timeout       int
	Verbose       bool
	Silent        bool
	NoBanner      bool
}

// ===== Built-in param names =====

var defaultParamNames = []string{
	"id", "user", "username", "uid", "gid",
	"email", "mail", "account", "profile",
	"admin", "role", "is_admin", "debug", "test",
	"file", "path", "dir", "folder", "page",
	"redirect", "url", "next", "return", "goto",
	"token", "auth", "auth_token", "access_token",
	"session", "sid", "csrf", "csrf_token",
	"search", "q", "query", "filter", "sort",
	"lang", "locale", "country",
}

// ===== HTTP + Throttling =====

type Throttler struct {
	mu          sync.Mutex
	minInterval time.Duration
	jitterPct   float64
	last        time.Time
}

func NewThrottler(rate float64, delay time.Duration, jitter bool) *Throttler {
	var interval time.Duration
	if rate > 0 {
		interval = time.Second / time.Duration(rate)
	}
	if delay > 0 {
		if interval == 0 || delay > interval {
			interval = delay
		}
	}
	jp := 0.0
	if jitter {
		jp = 0.3
	}
	return &Throttler{
		minInterval: interval,
		jitterPct:   jp,
	}
}

func (t *Throttler) beforeRequest() {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.minInterval == 0 {
		t.last = time.Now()
		return
	}

	interval := t.minInterval
	if t.jitterPct > 0 {
		delta := (rand.Float64()*2 - 1) * t.jitterPct
		interval = time.Duration(float64(interval) * (1.0 + delta))
		if interval < 0 {
			interval = 0
		}
	}

	now := time.Now()
	wait := t.last.Add(interval).Sub(now)
	if wait > 0 {
		time.Sleep(wait)
	}
	t.last = time.Now()
}

type HTTPClient struct {
	client      *http.Client
	throttler   *Throttler
	userAgent   string
	headerPairs [][2]string
}

func NewHTTPClient(cfg *Config) (*HTTPClient, error) {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   time.Duration(cfg.Timeout) * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
	}
	if cfg.Proxy != "" {
		u, err := url.Parse(cfg.Proxy)
		if err != nil {
			return nil, fmt.Errorf("invalid proxy: %w", err)
		}
		transport.Proxy = http.ProxyURL(u)
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   time.Duration(cfg.Timeout) * time.Second,
	}

	ua := cfg.UserAgent
	if ua == "" {
		ua = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36"
	}

	var headerPairs [][2]string
	for _, h := range cfg.Headers {
		parts := strings.SplitN(h, ":", 2)
		if len(parts) != 2 {
			continue
		}
		name := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		if name != "" {
			headerPairs = append(headerPairs, [2]string{name, val})
		}
	}

	th := NewThrottler(cfg.Rate, time.Duration(cfg.DelayMS)*time.Millisecond, cfg.Jitter)

	return &HTTPClient{
		client:      client,
		throttler:   th,
		userAgent:   ua,
		headerPairs: headerPairs,
	}, nil
}

type ResponseInfo struct {
	Status int
	Length int
	Body   []byte
}

func (hc *HTTPClient) Do(ctx context.Context, req *http.Request) (*ResponseInfo, error) {
	hc.throttler.beforeRequest()

	req = req.Clone(ctx)
	req.Header.Set("User-Agent", hc.userAgent)
	for _, h := range hc.headerPairs {
		req.Header.Set(h[0], h[1])
	}

	resp, err := hc.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024)) // 2MB cap
	if err != nil {
		return nil, err
	}
	return &ResponseInfo{
		Status: resp.StatusCode,
		Length: len(body),
		Body:   body,
	}, nil
}

// ===== BaseRequest (used for template-mode fuzzing) =====

type BaseRequest struct {
	Method      string
	URL         *url.URL
	Headers     http.Header
	Cookies     map[string]string
	Body        []byte
	ContentType string
}

func (br *BaseRequest) clone() *BaseRequest {
	if br == nil {
		return nil
	}
	cp := &BaseRequest{
		Method:      br.Method,
		ContentType: br.ContentType,
	}
	if br.URL != nil {
		u := *br.URL
		cp.URL = &u
	}
	cp.Headers = make(http.Header)
	for k, vs := range br.Headers {
		for _, v := range vs {
			cp.Headers.Add(k, v)
		}
	}
	cp.Cookies = make(map[string]string)
	for k, v := range br.Cookies {
		cp.Cookies[k] = v
	}
	if br.Body != nil {
		cp.Body = make([]byte, len(br.Body))
		copy(cp.Body, br.Body)
	}
	return cp
}

func (hc *HTTPClient) DoBase(ctx context.Context, br *BaseRequest) (*ResponseInfo, error) {
	if br == nil || br.URL == nil {
		return nil, fmt.Errorf("invalid base request")
	}
	hc.throttler.beforeRequest()

	var bodyReader io.Reader
	if br.Body != nil {
		bodyReader = bytes.NewReader(br.Body)
	}

	req, err := http.NewRequestWithContext(ctx, br.Method, br.URL.String(), bodyReader)
	if err != nil {
		return nil, err
	}

	for k, vs := range br.Headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}

	// Set/override User-Agent & custom headers
	req.Header.Set("User-Agent", hc.userAgent)
	for _, h := range hc.headerPairs {
		req.Header.Set(h[0], h[1])
	}

	if br.ContentType != "" && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", br.ContentType)
	}

	// Cookies
	if len(br.Cookies) > 0 {
		var parts []string
		for k, v := range br.Cookies {
			parts = append(parts, fmt.Sprintf("%s=%s", k, v))
		}
		req.Header.Set("Cookie", strings.Join(parts, "; "))
	}

	resp, err := hc.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return nil, err
	}
	return &ResponseInfo{
		Status: resp.StatusCode,
		Length: len(body),
		Body:   body,
	}, nil
}

func newBaseRequestFromURL(rawURL string) (*BaseRequest, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL %s: %w", rawURL, err)
	}
	if u.Scheme == "" {
		u.Scheme = "https"
	}
	return &BaseRequest{
		Method:      http.MethodGet,
		URL:         u,
		Headers:     make(http.Header),
		Cookies:     make(map[string]string),
		Body:        nil,
		ContentType: "",
	}, nil
}

func parseCookiesFromHeader(h string) map[string]string {
	out := make(map[string]string)
	if h == "" {
		return out
	}
	parts := strings.Split(h, ";")
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 {
			continue
		}
		name := strings.TrimSpace(kv[0])
		val := strings.TrimSpace(kv[1])
		if name != "" {
			out[name] = val
		}
	}
	return out
}

func newBaseRequestFromTemplate(path string) (*BaseRequest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read template: %w", err)
	}
	raw := string(data)

	// Split head/body
	var head, body string
	if parts := strings.SplitN(raw, "\r\n\r\n", 2); len(parts) == 2 {
		head, body = parts[0], parts[1]
	} else if parts := strings.SplitN(raw, "\n\n", 2); len(parts) == 2 {
		head, body = parts[0], parts[1]
	} else {
		return nil, fmt.Errorf("invalid HTTP request template")
	}

	reader := bufio.NewReader(strings.NewReader(head + "\r\n\r\n"))
	tp := textproto.NewReader(reader)

	// Request line
	line, err := tp.ReadLine()
	if err != nil {
		return nil, fmt.Errorf("parse request line: %w", err)
	}
	parts := strings.SplitN(line, " ", 3)
	if len(parts) < 2 {
		return nil, fmt.Errorf("invalid request line")
	}
	method := strings.ToUpper(parts[0])
	targetPath := parts[1]

	// Headers
	mimeHeader, err := tp.ReadMIMEHeader()
	if err != nil {
		return nil, fmt.Errorf("parse headers: %w", err)
	}
	headers := http.Header(mimeHeader)

	host := headers.Get("Host")
	if host == "" {
		return nil, fmt.Errorf("Host header missing in template")
	}

	var fullURL *url.URL
	if strings.HasPrefix(targetPath, "http://") || strings.HasPrefix(targetPath, "https://") {
		u, err := url.Parse(targetPath)
		if err != nil {
			return nil, fmt.Errorf("invalid request URL in template: %w", err)
		}
		fullURL = u
	} else {
		u := &url.URL{
			Scheme: "https",
			Host:   host,
			Path:   targetPath,
		}
		fullURL = u
	}

	ct := headers.Get("Content-Type")
	cookies := parseCookiesFromHeader(headers.Get("Cookie"))

	return &BaseRequest{
		Method:      method,
		URL:         fullURL,
		Headers:     headers,
		Cookies:     cookies,
		Body:        []byte(body),
		ContentType: ct,
	}, nil
}

// ===== Discovery / Mutation types =====

type Reaction struct {
	StatusBaseline int `json:"status_baseline"`
	Status         int `json:"status"`
	LengthBaseline int `json:"length_baseline"`
	Length         int `json:"length"`
}

type DiscoveredParam struct {
	Target   string   `json:"target"`
	Location string   `json:"parameter_location"`
	Name     string   `json:"original_param_name"`
	Reaction Reaction `json:"reaction"`
}

type MutationResult struct {
	Target       string   `json:"target"`
	Location     string   `json:"parameter_location"`
	OriginalName string   `json:"original_param_name"`
	MutatedName  string   `json:"mutated_param_name"`
	MutatedValue string   `json:"mutated_value"`
	Reaction     Reaction `json:"reaction"`
}

type ParamLocation string

const (
	LocQuery    ParamLocation = "query"
	LocBodyForm ParamLocation = "body_form"
	LocBodyJSON ParamLocation = "body_json"
	LocHeader   ParamLocation = "header"
	LocCookie   ParamLocation = "cookie"
)

// ===== Helpers =====

func isInteresting(baseline, current *ResponseInfo) bool {
	if baseline == nil || current == nil {
		return false
	}
	if current.Status != baseline.Status {
		return true
	}
	delta := math.Abs(float64(current.Length - baseline.Length))
	if baseline.Length == 0 {
		return delta > 0
	}
	ratio := delta / float64(baseline.Length)
	return delta >= 30 && ratio >= 0.05
}

// ===== URL mode discovery (query only) =====

func discoverParamsForURL(ctx context.Context, cfg *Config, hc *HTTPClient, rawURL string, paramNames []string, verbose bool) ([]DiscoveredParam, error) {
	var discovered []DiscoveredParam

	if verbose {
		fmt.Printf("[*] Baseline request (URL mode): %s\n", rawURL)
	}
	br, err := newBaseRequestFromURL(rawURL)
	if err != nil {
		return nil, err
	}

	baseResp, err := hc.DoBase(ctx, br)
	if err != nil {
		return nil, fmt.Errorf("baseline error for %s: %w", rawURL, err)
	}
	if verbose {
		fmt.Printf("    Baseline status=%d len=%d\n", baseResp.Status, baseResp.Length)
	}

	for _, p := range paramNames {
		select {
		case <-ctx.Done():
			return discovered, ctx.Err()
		default:
		}

		nb := br.clone()
		q := nb.URL.Query()
		q.Set(p, "1")
		nb.URL.RawQuery = q.Encode()

		respInfo, err := hc.DoBase(ctx, nb)
		if err != nil {
			if verbose {
				fmt.Printf("[!] Request error for param %s: %v\n", p, err)
			}
			continue
		}

		if isInteresting(baseResp, respInfo) {
			if !cfg.Silent {
				fmt.Printf("[+] %s -> param '%s' (query) interesting (status %d -> %d, len %d -> %d)\n",
					rawURL, p, baseResp.Status, respInfo.Status, baseResp.Length, respInfo.Length)
			}
			reac := Reaction{
				StatusBaseline: baseResp.Status,
				Status:         respInfo.Status,
				LengthBaseline: baseResp.Length,
				Length:         respInfo.Length,
			}
			discovered = append(discovered, DiscoveredParam{
				Target:   rawURL,
				Location: string(LocQuery),
				Name:     p,
				Reaction: reac,
			})
		} else if verbose {
			fmt.Printf("[-] %s -> param '%s' (query) not interesting (status %d, len %d)\n",
				rawURL, p, respInfo.Status, respInfo.Length)
		}
	}

	return discovered, nil
}

// ===== Template mode discovery (query + body + headers + cookies) =====

func mutateBaseForParam(br *BaseRequest, loc ParamLocation, name, value string) {
	switch loc {
	case LocQuery:
		q := br.URL.Query()
		q.Set(name, value)
		br.URL.RawQuery = q.Encode()
	case LocBodyForm:
		if br.ContentType == "" {
			br.ContentType = "application/x-www-form-urlencoded"
		}
		vals, _ := url.ParseQuery(string(br.Body))
		if vals == nil {
			vals = make(url.Values)
		}
		vals.Set(name, value)
		br.Body = []byte(vals.Encode())
	case LocBodyJSON:
		if br.ContentType == "" {
			br.ContentType = "application/json"
		}
		var data map[string]interface{}
		if len(br.Body) > 0 {
			_ = json.Unmarshal(br.Body, &data)
		}
		if data == nil {
			data = make(map[string]interface{})
		}
		data[name] = value
		newBody, err := json.Marshal(data)
		if err == nil {
			br.Body = newBody
		}
	case LocHeader:
		if br.Headers == nil {
			br.Headers = make(http.Header)
		}
		br.Headers.Set(name, value)
	case LocCookie:
		if br.Cookies == nil {
			br.Cookies = make(map[string]string)
		}
		br.Cookies[name] = value
	}
}

func discoverParamsForTemplate(ctx context.Context, cfg *Config, hc *HTTPClient, tmplPath string, paramNames []string, verbose bool) ([]DiscoveredParam, error) {
	var discovered []DiscoveredParam

	br, err := newBaseRequestFromTemplate(tmplPath)
	if err != nil {
		return nil, err
	}
	target := br.URL.String()

	if verbose {
		fmt.Printf("[*] Baseline request (template mode): %s\n", target)
	}
	baseResp, err := hc.DoBase(ctx, br)
	if err != nil {
		return nil, fmt.Errorf("baseline error for template %s: %w", tmplPath, err)
	}
	if verbose {
		fmt.Printf("    Baseline status=%d len=%d\n", baseResp.Status, baseResp.Length)
	}

	var locations []ParamLocation
	locations = append(locations, LocQuery)
	ct := strings.ToLower(br.ContentType)
	if strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
		locations = append(locations, LocBodyForm)
	}
	if strings.Contains(ct, "application/json") || strings.Contains(ct, "application/graphql") {
		locations = append(locations, LocBodyJSON)
	}
	locations = append(locations, LocHeader)
	if len(br.Cookies) > 0 {
		locations = append(locations, LocCookie)
	}

	for _, p := range paramNames {
		for _, loc := range locations {
			select {
			case <-ctx.Done():
				return discovered, ctx.Err()
			default:
			}

			nb := br.clone()
			mutateBaseForParam(nb, loc, p, "1")

			respInfo, err := hc.DoBase(ctx, nb)
			if err != nil {
				if verbose {
					fmt.Printf("[!] Request error for param %s (%s): %v\n", p, loc, err)
				}
				continue
			}

			if isInteresting(baseResp, respInfo) {
				if !cfg.Silent {
					fmt.Printf("[+] %s -> param '%s' (%s) interesting (status %d -> %d, len %d -> %d)\n",
						target, p, loc, baseResp.Status, respInfo.Status, baseResp.Length, respInfo.Length)
				}
				reac := Reaction{
					StatusBaseline: baseResp.Status,
					Status:         respInfo.Status,
					LengthBaseline: baseResp.Length,
					Length:         respInfo.Length,
				}
				discovered = append(discovered, DiscoveredParam{
					Target:   target,
					Location: string(loc),
					Name:     p,
					Reaction: reac,
				})
			} else if verbose {
				fmt.Printf("[-] %s -> param '%s' (%s) not interesting (status %d, len %d)\n",
					target, p, loc, respInfo.Status, respInfo.Length)
			}
		}
	}

	return discovered, nil
}

// ===== Mutation engine =====

func mutateParamName(name string) []string {
	var out []string
	seen := make(map[string]struct{})

	add := func(s string) {
		if s == "" {
			return
		}
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}

	add(name)
	add(strings.ToLower(name))
	add(strings.ToUpper(name))
	if len(name) > 0 {
		add(strings.Title(strings.ToLower(name)))
	}

	add("_" + name)
	add(name + "_")
	add("x_" + name)
	add("__" + name)

	add(name + "[]")
	add(name + "[0]")
	add(name + "[id]")

	add("user[" + name + "]")
	add("config[" + name + "]")

	add(strings.ReplaceAll(name, "_", "."))
	add(strings.ReplaceAll(name, ".", "_"))

	if strings.HasSuffix(name, "[]") {
		encoded := strings.TrimSuffix(name, "[]") + "%5B%5D"
		add(encoded)
	}
	return out
}

func mutateParamValues() []string {
	nums := []string{
		"0", "1", "-1", "2", "10", "99", "100", "255", "256", "1024", "9999", "2147483647", "-2147483648",
	}
	bools := []string{
		"true", "false", "True", "False", "on", "off", "yes", "no", "1", "0",
	}
	paths := []string{
		"../", "../../", "../../../", "../../../../",
		"../etc/passwd", "../../etc/passwd", "../../../../etc/passwd",
		"/etc/passwd",
		"..%2F", "..%2F..%2F", "%2e%2e%2f", "..\\", "..\\..\\",
	}
	sqlish := []string{
		"'", "\"", "1'--", "1\" --", "' OR '1'='1", "\" OR \"1\"=\"1",
	}
	xss := []string{
		"<script>1</script>",
		"\"/><svg onload=1>",
		"<img src=x onerror=1>",
	}
	all := append(append(append(append(nums, bools...), paths...), sqlish...), xss...)
	return all
}

func generateMutationsForParams(params []DiscoveredParam) []MutationResult {
	var results []MutationResult
	values := mutateParamValues()

	for _, p := range params {
		names := mutateParamName(p.Name)
		for _, n := range names {
			for _, v := range values {
				results = append(results, MutationResult{
					Target:       p.Target,
					Location:     p.Location,
					OriginalName: p.Name,
					MutatedName:  n,
					MutatedValue: v,
					Reaction:     p.Reaction,
				})
			}
		}
	}
	return results
}

// ===== Export =====

func exportText(path string, mutations []MutationResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	for _, m := range mutations {
		if _, err := fmt.Fprintln(w, m.MutatedName); err != nil {
			return err
		}
	}
	return w.Flush()
}

func exportJSON(path string, mutations []MutationResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(mutations)
}

func exportCSV(path string, mutations []MutationResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	header := []string{"target", "location", "param_original", "param_mutated", "value", "status_baseline", "status", "len_baseline", "len"}
	if err := w.Write(header); err != nil {
		return err
	}
	for _, m := range mutations {
		row := []string{
			m.Target,
			m.Location,
			m.OriginalName,
			m.MutatedName,
			m.MutatedValue,
			fmt.Sprintf("%d", m.Reaction.StatusBaseline),
			fmt.Sprintf("%d", m.Reaction.Status),
			fmt.Sprintf("%d", m.Reaction.LengthBaseline),
			fmt.Sprintf("%d", m.Reaction.Length),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	return nil
}

func exportResults(cfg *Config, mutations []MutationResult) error {
	if cfg.ExportFile == "" {
		return nil
	}
	if len(mutations) == 0 {
		return fmt.Errorf("no mutations to export (nothing discovered / generated)")
	}

	dir := filepath.Dir(cfg.ExportFile)
	if dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}

	switch strings.ToLower(cfg.ExportFormat) {
	case "text":
		return exportText(cfg.ExportFile, mutations)
	case "json":
		return exportJSON(cfg.ExportFile, mutations)
	case "csv":
		return exportCSV(cfg.ExportFile, mutations)
	default:
		return fmt.Errorf("unsupported export format: %s", cfg.ExportFormat)
	}
}

// ===== Utilities =====

func loadLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var lines []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		lines = append(lines, line)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return lines, nil
}

func buildParamList(cfg *Config) ([]string, error) {
	params := make([]string, 0, len(defaultParamNames))
	params = append(params, defaultParamNames...)
	if cfg.ParamListFile != "" {
		custom, err := loadLines(cfg.ParamListFile)
		if err != nil {
			return nil, fmt.Errorf("param list: %w", err)
		}
		params = append(params, custom...)
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, len(params))
	for _, p := range params {
		if p == "" {
			continue
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return out, nil
}

func loadTargets(cfg *Config, positional []string) ([]string, error) {
	var targets []string
	if len(positional) > 0 && positional[0] != "" {
		targets = append(targets, strings.TrimSpace(positional[0]))
	}
	if cfg.TargetsFile != "" {
		lines, err := loadLines(cfg.TargetsFile)
		if err != nil {
			return nil, fmt.Errorf("targets file: %w", err)
		}
		targets = append(targets, lines...)
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, len(targets))
	for _, t := range targets {
		if t == "" {
			continue
		}
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			out = append(out, t)
		}
	}
	return out, nil
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `kongsight - HTTP parameter discovery + mutation

Usage:
  kongsight <url>
  kongsight --targets urls.txt [options]
  kongsight --request-template request.txt [options]

Examples:
  # Simple param discovery on a single URL (query)
  kongsight https://example.com/profile?id=10

  # Discover and mutate parameters, export JSON
  kongsight https://example.com/profile?id=10 --mutate --export results.json --export-format json

  # Use custom parameter wordlist
  kongsight https://example.com/login --param-list params.txt --mutate

  # Process multiple targets from file (URL mode)
  kongsight --targets urls.txt --mutate --export ffuf_params.txt --export-format text

  # Use proxy and custom rate
  kongsight https://example.com --proxy http://127.0.0.1:8080 --rate 3 --jitter --threads 2

  # Template mode (query + body + headers + cookies)
  kongsight --request-template request.txt --mutate --export results.json --export-format json

Flags:
`)
	flag.PrintDefaults()
}

// ===== main =====

func main() {
	rand.Seed(time.Now().UnixNano())

	var cfg Config
	flag.StringVar(&cfg.TargetsFile, "targets", "", "File with target URLs (one per line)")
	flag.StringVar(&cfg.ParamListFile, "param-list", "", "Custom parameter names wordlist (one per line)")
	flag.StringVar(&cfg.RequestTmpl, "request-template", "", "Raw HTTP request template file (Burp-style)")
	flag.BoolVar(&cfg.Mutate, "mutate", false, "Generate parameter mutations for discovered/user parameters")
	flag.StringVar(&cfg.ExportFile, "export", "", "Export file path")
	flag.StringVar(&cfg.ExportFormat, "export-format", "json", "Export format: text|json|csv")
	flag.StringVar(&cfg.Proxy, "proxy", "", "HTTP proxy URL (e.g., http://127.0.0.1:8080)")
	flag.StringVar(&cfg.UserAgent, "user-agent", "", "Custom User-Agent")
	flag.Var(&cfg.Headers, "header", "Custom header, e.g. --header \"X-Test: 1\" (repeatable)")
	flag.Float64Var(&cfg.Rate, "rate", 3.0, "Max requests per second (approximate)")
	flag.IntVar(&cfg.DelayMS, "delay", 0, "Fixed delay between requests in ms (overrides if > rate interval)")
	flag.BoolVar(&cfg.Jitter, "jitter", false, "Enable random jitter in delay")
	flag.IntVar(&cfg.Threads, "threads", 1, "Number of concurrent targets (URL mode)")
	flag.IntVar(&cfg.Timeout, "timeout", 10, "Request timeout in seconds")
	flag.BoolVar(&cfg.Verbose, "verbose", false, "Verbose output")
	flag.BoolVar(&cfg.Silent, "silent", false, "Silent mode (only minimal summary / errors)")
	flag.BoolVar(&cfg.NoBanner, "no-banner", false, "Disable ASCII banner")

	flag.Usage = printUsage
	flag.Parse()

	if !cfg.NoBanner && !cfg.Silent {
		fmt.Println(banner)
	}

	if cfg.Threads <= 0 {
		cfg.Threads = 1
	}

	posArgs := flag.Args()

	if cfg.RequestTmpl != "" && (len(posArgs) > 0 || cfg.TargetsFile != "") {
		fmt.Fprintf(os.Stderr, "[!] Use either URL/--targets OR --request-template, not both\n")
		os.Exit(1)
	}

	paramNames, err := buildParamList(&cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[!] %v\n", err)
		os.Exit(1)
	}

	hc, err := NewHTTPClient(&cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[!] HTTP client error: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		if !cfg.Silent {
			fmt.Fprintln(os.Stderr, "\n[!] Interrupt received, finishing current work and exporting results...")
		}
		cancel()
	}()

	var allDiscovered []DiscoveredParam
	var allMutations []MutationResult

	// ==== Template mode ====
	if cfg.RequestTmpl != "" {
		if !cfg.Silent {
			fmt.Printf("=== Template mode: %s ===\n", cfg.RequestTmpl)
		}
		discovered, err := discoverParamsForTemplate(ctx, &cfg, hc, cfg.RequestTmpl, paramNames, cfg.Verbose)
		if err != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "[!] %v\n", err)
		}
		allDiscovered = append(allDiscovered, discovered...)
		if cfg.Mutate {
			allMutations = generateMutationsForParams(allDiscovered)
		}
	} else {
		// ==== URL mode ====
		targets, err := loadTargets(&cfg, posArgs)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[!] %v\n", err)
			os.Exit(1)
		}
		if len(targets) == 0 {
			fmt.Fprintf(os.Stderr, "[!] No targets provided\n\n")
			printUsage()
			os.Exit(1)
		}

		var mu sync.Mutex
		var wg sync.WaitGroup
		sem := make(chan struct{}, cfg.Threads)

		for _, t := range targets {
			t := t
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				if !cfg.Silent {
					fmt.Printf("\n=== Target: %s ===\n", t)
				}
				discovered, err := discoverParamsForURL(ctx, &cfg, hc, t, paramNames, cfg.Verbose)
				if err != nil && ctx.Err() == nil {
					fmt.Fprintf(os.Stderr, "[!] Error on target %s: %v\n", t, err)
					return
				}
				mu.Lock()
				allDiscovered = append(allDiscovered, discovered...)
				mu.Unlock()
			}()
		}
		wg.Wait()

		if cfg.Mutate {
			if len(allDiscovered) == 0 && cfg.ParamListFile != "" {
				if !cfg.Silent {
					fmt.Println("[*] No discovered parameters, but param-list provided. Generating mutations from wordlist only (URL mode).")
				}
				for _, t := range targets {
					for _, p := range paramNames {
						dp := DiscoveredParam{
							Target:   t,
							Location: string(LocQuery),
							Name:     p,
							Reaction: Reaction{},
						}
						allDiscovered = append(allDiscovered, dp)
					}
				}
			}
			allMutations = generateMutationsForParams(allDiscovered)
		}
	}

	if cfg.ExportFile != "" {
		if cfg.Mutate {
			if len(allMutations) == 0 {
				fmt.Fprintf(os.Stderr, "[!] Nothing to export: no mutations generated\n")
			} else {
				if !cfg.Silent {
					fmt.Printf("[*] Exporting %d mutation entries to %s (%s)\n",
						len(allMutations), cfg.ExportFile, cfg.ExportFormat)
				}
				if err := exportResults(&cfg, allMutations); err != nil {
					fmt.Fprintf(os.Stderr, "[!] Export error: %v\n", err)
				}
			}
		} else {
			fmt.Fprintf(os.Stderr, "[!] --export specified but --mutate disabled: nothing to export\n")
		}
	}

	if !cfg.Silent {
		fmt.Printf("\n=== Summary ===\n")
		if cfg.RequestTmpl != "" {
			fmt.Printf("Mode: template\n")
			fmt.Printf("Targets processed: 1 (%s)\n", cfg.RequestTmpl)
		} else {
			fmt.Printf("Mode: URL\n")
		}
		fmt.Printf("Parameters discovered: %d\n", len(allDiscovered))
		if cfg.Mutate {
			fmt.Printf("Mutations generated: %d\n", len(allMutations))
		}
	}
}
