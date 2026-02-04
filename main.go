package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var httpClient = &http.Client{
	Timeout: httpTimeout,
	Transport: &http.Transport{
		DisableKeepAlives:   true,
		MaxIdleConns:        0,
		IdleConnTimeout:     0,
		TLSHandshakeTimeout: 10 * time.Second,
	},
}

const (
	baseURL        = "https://stablecoins.llama.fi"
	httpTimeout    = 5 * time.Second
	maxConcurrency = 2  // safer for public API
	daysBack       = 10 // generation window (last N days of points)
	retryAttempts  = 3
)

var outCSV = fmt.Sprintf("stablecoin_issuance_%v.csv", daysBack)

// ---- API response shapes ----

type StablecoinListResponse struct {
	PeggedAssets []Stablecoin `json:"peggedAssets"`
}

type Stablecoin struct {
	ID               string         `json:"id"`
	Name             string         `json:"name"`
	Symbol           string         `json:"symbol"`
	PegType          string         `json:"pegType"`
	Chains           []string       `json:"chains"`
	ChainCirculating map[string]any `json:"chainCirculating,omitempty"`
}

type ChartPoint struct {
	Date             string             `json:"date"`
	TotalCirculating map[string]float64 `json:"totalCirculating"`
}

// ---- Output rows ----
// NOTE: StartSupplyUSD and EndSupplyUSD are repeated for each (day, stablecoin, chain) row.
// Aggregation must DEDUPE by chain to avoid overcounting.

type ResultRow struct {
	DayUTC       string
	Chain        string
	StablecoinID string
	Symbol       string
	Name         string

	NetChangeUSD float64
	NetMintUSD   float64
	NetBurnUSD   float64

	StartSupplyUSD float64
	EndSupplyUSD   float64
}

func main() {
	ctx := context.Background()

	stables, err := fetchStablecoins(ctx)
	if err != nil {
		fatal(err)
	}

	sem := make(chan struct{}, maxConcurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	rows := make([]ResultRow, 0, 20000)

	for _, sc := range stables {
		// only USD-pegged
		if sc.PegType != "" && sc.PegType != "peggedUSD" {
			continue
		}

		chains := sc.Chains
		if len(chains) == 0 {
			chains = chainsFromChainCirculating(sc.ChainCirculating)
		}
		if len(chains) == 0 {
			continue
		}

		sc := sc
		for _, chain := range chains {
			chain := chain

			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				chainSlug := chainToSlug(chain)

				chart, err := fetchStablecoinChart(ctx, chainSlug, sc.ID)
				if err != nil {
					// silently skip chain/stablecoin pairs without enough history
					if errors.Is(err, errNotEnoughData) {
						return
					}
					// keep warning for real failures
					fmt.Fprintf(os.Stderr, "warn: chart fetch failed chain=%s (slug=%s) stablecoin=%s (%s): %v\n",
						chain, chainSlug, sc.ID, sc.Symbol, err)
					return
				}

				r := computeDailyNetIssuance(chainSlug, sc, chart, daysBack)

				mu.Lock()
				rows = append(rows, r...)
				mu.Unlock()
			}()
		}
	}

	wg.Wait()

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].DayUTC != rows[j].DayUTC {
			return rows[i].DayUTC < rows[j].DayUTC
		}
		if rows[i].Chain != rows[j].Chain {
			return rows[i].Chain < rows[j].Chain
		}
		return rows[i].Symbol < rows[j].Symbol
	})

	if err := writeCSV(outCSV, rows); err != nil {
		fatal(err)
	}
	fmt.Printf("wrote %d rows to %s\n", len(rows), outCSV)

	if err := analyzeGeneratedCSV(outCSV); err != nil {
		fmt.Fprintln(os.Stderr, "analysis error:", err)
	}
}

// ---- Fetchers ----

func fetchStablecoins(ctx context.Context) ([]Stablecoin, error) {
	url := baseURL + "/stablecoins"

	var resp StablecoinListResponse
	if err := getJSON(ctx, url, &resp); err != nil {
		return nil, err
	}

	out := resp.PeggedAssets
	for i := range out {
		out[i].Symbol = strings.TrimSpace(out[i].Symbol)
		out[i].Name = strings.TrimSpace(out[i].Name)
	}
	return out, nil
}

var errNotEnoughData = errors.New("not enough datapoints")

func fetchStablecoinChart(ctx context.Context, chainSlug string, stablecoinID string) ([]ChartPoint, error) {
	chainEsc := strings.ReplaceAll(chainSlug, " ", "%20")
	url := fmt.Sprintf("%s/stablecoincharts/%s?stablecoin=%s", baseURL, chainEsc, stablecoinID)

	var lastErr error
	for attempt := 1; attempt <= retryAttempts; attempt++ {
		var out []ChartPoint
		err := getJSON(ctx, url, &out)
		if err == nil {
			// if fewer than 2 points, we can't compute deltas -> treat as "skip"
			if len(out) < 2 {
				return nil, errNotEnoughData
			}
			return out, nil
		}

		lastErr = err

		// Retry common transient network errors
		if isRetryableErr(err) {
			time.Sleep(time.Duration(attempt) * 300 * time.Millisecond)
			continue
		}

		// Non-retryable error -> return immediately
		return nil, err
	}

	return nil, lastErr
}

func isRetryableErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "EOF") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "TLS handshake timeout") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "http 429") ||
		strings.Contains(msg, "http 502") ||
		strings.Contains(msg, "http 503") ||
		strings.Contains(msg, "http 504") {
		return true
	}
	return false
}

// ---- Computation ----

func computeDailyNetIssuance(chain string, sc Stablecoin, chart []ChartPoint, lastNDays int) []ResultRow {
	sort.Slice(chart, func(i, j int) bool {
		return mustParseUnix(chart[i].Date) < mustParseUnix(chart[j].Date)
	})

	need := lastNDays + 1
	if len(chart) > need {
		chart = chart[len(chart)-need:]
	}
	if len(chart) < 2 {
		return nil
	}

	startSupply := peggedUSD(chart[0].TotalCirculating)
	endSupply := peggedUSD(chart[len(chart)-1].TotalCirculating)

	rows := make([]ResultRow, 0, len(chart)-1)
	for i := 1; i < len(chart); i++ {
		prev := peggedUSD(chart[i-1].TotalCirculating)
		cur := peggedUSD(chart[i].TotalCirculating)
		net := cur - prev

		ts, err := strconv.ParseInt(chart[i].Date, 10, 64)
		if err != nil {
			continue
		}
		day := time.Unix(ts, 0).UTC().Format("2006-01-02")

		mint := 0.0
		burn := 0.0
		if net > 0 {
			mint = net
		} else if net < 0 {
			burn = -net
		}

		rows = append(rows, ResultRow{
			DayUTC:       day,
			Chain:        chain,
			StablecoinID: sc.ID,
			Symbol:       sc.Symbol,
			Name:         sc.Name,

			NetChangeUSD: net,
			NetMintUSD:   mint,
			NetBurnUSD:   burn,

			StartSupplyUSD: startSupply,
			EndSupplyUSD:   endSupply,
		})
	}

	return rows
}

func peggedUSD(m map[string]float64) float64 {
	if m == nil {
		return 0
	}
	if v, ok := m["peggedUSD"]; ok {
		return v
	}
	if len(m) == 1 {
		for _, v := range m {
			return v
		}
	}
	return 0
}

func mustParseUnix(s string) int64 {
	ts, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return ts
}

// ---- CSV write ----

func writeCSV(path string, rows []ResultRow) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	header := []string{
		"day_utc", "chain", "stablecoin_id", "symbol", "name",
		"net_change_usd", "net_mint_usd", "net_burn_usd",
		"start_supply_usd", "end_supply_usd",
	}
	if err := w.Write(header); err != nil {
		return err
	}

	for _, r := range rows {
		rec := []string{
			r.DayUTC, r.Chain, r.StablecoinID, r.Symbol, r.Name,
			fmtFloat(r.NetChangeUSD), fmtFloat(r.NetMintUSD), fmtFloat(r.NetBurnUSD),
			fmtFloat(r.StartSupplyUSD), fmtFloat(r.EndSupplyUSD),
		}
		if err := w.Write(rec); err != nil {
			return err
		}
	}

	return w.Error()
}

func fmtFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', 2, 64)
}

// ---- HTTP / JSON ----

func getJSON(ctx context.Context, url string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}

	return json.NewDecoder(resp.Body).Decode(out)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// ---- Helpers ----

func chainsFromChainCirculating(m map[string]any) []string {
	if m == nil {
		return nil
	}
	chains := make([]string, 0, len(m))
	for ch := range m {
		chains = append(chains, ch)
	}
	sort.Strings(chains)
	return chains
}

func chainToSlug(chain string) string {
	c := strings.TrimSpace(chain)
	switch strings.ToLower(c) {
	case "ethereum":
		return "ethereum"
	case "tron":
		return "tron"
	case "solana":
		return "solana"
	case "arbitrum":
		return "arbitrum"
	case "optimism":
		return "optimism"
	case "polygon", "polygon pos":
		return "polygon"
	case "avalanche", "avax":
		return "avalanche"
	case "bnb chain", "binance smart chain", "bsc":
		return "bsc"
	case "base":
		return "base"
	case "sui":
		return "sui"
	case "aptos":
		return "aptos"
	case "starknet":
		return "starknet"
	}
	c = strings.ToLower(c)
	c = strings.ReplaceAll(c, " ", "")
	return c
}

// ---- Analysis (CSV read + totals) ----

type StablecoinTotals struct {
	StablecoinID string
	Symbol       string
	Name         string

	NetChangeUSD float64
	NetMintUSD   float64
	NetBurnUSD   float64

	StartSupplyUSD float64
	EndSupplyUSD   float64

	Rows   int
	Chains []string // unique chains observed in CSV for this stablecoin
}

func analyzeGeneratedCSV(csvPath string) error {
	totals, totalNetAll, scannedChains, err := aggregateStablecoinTotals(csvPath)
	if err != nil {
		return err
	}

	// sort by net_usd DESC
	sort.Slice(totals, func(i, j int) bool {
		if totals[i].NetChangeUSD != totals[j].NetChangeUSD {
			return totals[i].NetChangeUSD > totals[j].NetChangeUSD
		}
		return totals[i].Symbol < totals[j].Symbol
	})

	fmt.Printf("\n=== Stablecoin totals across ALL networks (%s) ===\n", filepath.Base(csvPath))
	fmt.Printf("%-8s %-6s %-28s %14s %14s %14s %14s %14s %6s %s\n",
		"id", "sym", "name", "net_usd", "mint_usd", "burn_usd", "start_usd", "end_usd", "rows", "chains")

	for _, t := range totals {
		ch := strings.Join(t.Chains, ",")
		if len(ch) > 80 {
			ch = ch[:80] + "…"
		}

		fmt.Printf("%-8s %-6s %-28.28s %14.2f %14.2f %14.2f %14.2f %14.2f %6d %s\n",
			t.StablecoinID, t.Symbol, t.Name,
			t.NetChangeUSD, t.NetMintUSD, t.NetBurnUSD,
			t.StartSupplyUSD, t.EndSupplyUSD,
			t.Rows, ch)
	}

	// grand total at the end
	sign := "+"
	if totalNetAll < 0 {
		sign = "-"
	}
	fmt.Printf("\nTOTAL NET (all stablecoins, all networks): %s%.2f USD\n", sign, abs(totalNetAll))

	// networks scanned (means: charts succeeded and produced at least 1 row)
	fmt.Printf("\nNETWORKS SCANNED (%d): %s\n\n", len(scannedChains), strings.Join(scannedChains, ", "))

	return nil
}

func aggregateStablecoinTotals(csvPath string) ([]StablecoinTotals, float64, []string, error) {
	f, err := os.Open(csvPath)
	if err != nil {
		return nil, 0, nil, err
	}
	defer f.Close()

	r := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
	r.FieldsPerRecord = -1

	header, err := r.Read()
	if err != nil {
		return nil, 0, nil, fmt.Errorf("read header: %w", err)
	}
	col := make(map[string]int, len(header))
	for i, h := range header {
		col[strings.TrimSpace(h)] = i
	}

	needCols := []string{
		"stablecoin_id", "symbol", "name", "chain",
		"net_change_usd", "net_mint_usd", "net_burn_usd",
		"start_supply_usd", "end_supply_usd",
	}
	for _, c := range needCols {
		if _, ok := col[c]; !ok {
			return nil, 0, nil, fmt.Errorf("missing required column %q in %s", c, csvPath)
		}
	}

	type agg struct {
		id, sym, name   string
		net, mint, burn float64
		rows            int

		chainsSet map[string]struct{}

		// DEDUPE supplies by chain to avoid overcounting (supplies repeat on each day row)
		startByChain map[string]float64
		endByChain   map[string]float64
	}

	m := map[string]*agg{}
	totalNetAll := 0.0

	// all scanned chains (across all stables)
	scannedChainsSet := map[string]struct{}{}

	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, 0, nil, fmt.Errorf("read row: %w", err)
		}
		if len(rec) <= col["end_supply_usd"] {
			continue
		}

		id := strings.TrimSpace(rec[col["stablecoin_id"]])
		sym := strings.TrimSpace(rec[col["symbol"]])
		name := strings.TrimSpace(rec[col["name"]])
		chain := strings.TrimSpace(rec[col["chain"]])

		net, err1 := parseFloat(rec[col["net_change_usd"]])
		mint, err2 := parseFloat(rec[col["net_mint_usd"]])
		burn, err3 := parseFloat(rec[col["net_burn_usd"]])
		startS, err4 := parseFloat(rec[col["start_supply_usd"]])
		endS, err5 := parseFloat(rec[col["end_supply_usd"]])
		if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil {
			continue
		}

		a, ok := m[id]
		if !ok {
			a = &agg{
				id: id, sym: sym, name: name,
				chainsSet:    map[string]struct{}{},
				startByChain: map[string]float64{},
				endByChain:   map[string]float64{},
			}
			m[id] = a
		}

		if a.sym == "" && sym != "" {
			a.sym = sym
		}
		if a.name == "" && name != "" {
			a.name = name
		}

		a.net += net
		a.mint += mint
		a.burn += burn
		a.rows++
		totalNetAll += net

		if chain != "" {
			a.chainsSet[chain] = struct{}{}
			scannedChainsSet[chain] = struct{}{}
			a.startByChain[chain] = startS
			a.endByChain[chain] = endS
		}
	}

	out := make([]StablecoinTotals, 0, len(m))
	for _, a := range m {
		chains := make([]string, 0, len(a.chainsSet))
		for ch := range a.chainsSet {
			chains = append(chains, ch)
		}
		sort.Strings(chains)

		startTotal := 0.0
		endTotal := 0.0
		for _, v := range a.startByChain {
			startTotal += v
		}
		for _, v := range a.endByChain {
			endTotal += v
		}

		out = append(out, StablecoinTotals{
			StablecoinID: a.id,
			Symbol:       a.sym,
			Name:         a.name,

			NetChangeUSD: a.net,
			NetMintUSD:   a.mint,
			NetBurnUSD:   a.burn,

			StartSupplyUSD: startTotal,
			EndSupplyUSD:   endTotal,

			Rows:   a.rows,
			Chains: chains,
		})
	}

	// finalize scanned chains list
	scannedChains := make([]string, 0, len(scannedChainsSet))
	for ch := range scannedChainsSet {
		scannedChains = append(scannedChains, ch)
	}
	sort.Strings(scannedChains)

	return out, totalNetAll, scannedChains, nil
}

func parseFloat(s string) (float64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty")
	}
	return strconv.ParseFloat(s, 64)
}

func abs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}
